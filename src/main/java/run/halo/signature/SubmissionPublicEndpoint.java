package run.halo.signature;

import static org.springdoc.webflux.core.fn.SpringdocRouteBuilder.route;
import static run.halo.app.extension.index.query.Queries.equal;

import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.ratelimiter.RateLimiterRegistry;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import io.github.resilience4j.reactor.ratelimiter.operator.RateLimiterOperator;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

import org.apache.commons.lang3.StringUtils;
import org.springframework.core.codec.DecodingException;
import org.springframework.data.domain.Sort;
import org.springframework.data.domain.Sort;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import run.halo.app.core.extension.endpoint.CustomEndpoint;
import run.halo.app.extension.GroupVersion;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.plugin.ApiVersion;

/**
 * 投稿公开 API：无需登录。
 *
 * <ul>
 *   <li>{@code GET /plugins/PluginPostSignature/submit-channels} 查询投稿方式开关。</li>
 *   <li>{@code POST /plugins/PluginPostSignature/submissions} 提交一篇投稿。</li>
 * </ul>
 *
 * <p>只暴露提交这一个动作。查询走 CRD 域（后台 UI），驳回走
 * {@link SubmissionAdminEndpoint}——公开端点不开读取口，避免待审稿件
 * （含投稿人联系方式）被匿名拉取。</p>
 *
 * <p>提交成功后通过 {@link SubmissionMailNotifier} 把邮件通知投递到后台配置的收稿邮箱；
 * 未配置则不外发。邮件投递失败不影响投稿入库——只记录日志，避免因为
 * SMTP 抖动丢掉访客稿件。</p>
 *
 * @since 0.0.3
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ApiVersion("api.plugin.halo.run/v1alpha1")
public class SubmissionPublicEndpoint implements CustomEndpoint {

    /** 同一 IP 每分钟最多提交 3 篇，防刷稿。 */
    static final int SUBMIT_LIMIT_PER_MINUTE = 3;
    static final RateLimiterConfig SUBMIT_RATE_LIMITER_CONFIG = RateLimiterConfig.custom()
        .limitForPeriod(SUBMIT_LIMIT_PER_MINUTE)
        .limitRefreshPeriod(Duration.ofMinutes(1))
        .timeoutDuration(Duration.ZERO)
        .build();

    /** 全站每分钟最多 60 篇，换 IP 也无法绕过。 */
    static final int GLOBAL_LIMIT_PER_MINUTE = 60;
    static final RateLimiterConfig GLOBAL_RATE_LIMITER_CONFIG = RateLimiterConfig.custom()
        .limitForPeriod(GLOBAL_LIMIT_PER_MINUTE)
        .limitRefreshPeriod(Duration.ofMinutes(1))
        .timeoutDuration(Duration.ZERO)
        .build();

    /** 邮箱验证码：10 分钟有效，同邮箱 60 秒冷却。 */
    private static final long CODE_TTL_MS = Duration.ofMinutes(10).toMillis();
    private static final long CODE_RESEND_COOLDOWN_MS = Duration.ofSeconds(60).toMillis();
    /** 单个验证码允许猜错的次数，超过即作废（HALO-166）。 */
    static final int CODE_MAX_ATTEMPTS = 5;
    /** 发送验证码邮件的超时，避免通知中心卡住请求无限挂起（HALO-165）。 */
    private static final Duration CODE_SEND_TIMEOUT = Duration.ofSeconds(15);
    /** 验证码表超过该规模时清理已过期条目，防止内存无限增长（HALO-165）。 */
    private static final int CODE_PRUNE_THRESHOLD = 1000;
    private static final SecureRandom CODE_RANDOM = new SecureRandom();
    /** 固定数量的邮箱/联系方式分段锁，保证冷却检查与写入、查重与落库原子化（HALO-228/230）。 */
    private static final int LOCK_STRIPES = 64;
    private final Semaphore[] emailLocks = stripedLocks();
    private final Semaphore[] contactLocks = stripedLocks();

    private static Semaphore[] stripedLocks() {
        var locks = new Semaphore[LOCK_STRIPES];
        for (int i = 0; i < locks.length; i++) {
            locks[i] = new Semaphore(1);
        }
        return locks;
    }

    private static Semaphore lockFor(Semaphore[] locks, String key) {
        return locks[Math.floorMod(key == null ? 0 : key.hashCode(), locks.length)];
    }

    /**
     * 同一邮箱可同时存在多个未过期验证码：重发只追加新码，不作废别人刚拿到的旧码（HALO-167/171）。
     * lastIssuedAt 用于 60 秒冷却，避免邮件轰炸。
     */
    private final Map<String, CodeBucket> emailCodes = new ConcurrentHashMap<>();

    private static final class CodeBucket {
        private final Map<String, CodeEntry> codes = new ConcurrentHashMap<>();
        private volatile long lastIssuedAt = 0;
    }

    private record CodeEntry(String code, long expiresAt, long issuedAt, int attempts) {
    }

    /** 按 IP 维度登记限流器名，空闲后清理，防注册表随公网访问无限增长。 */
    private final java.util.Set<String> limiterNames =
        java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final java.util.Map<String, Long> limiterLastUsed = new java.util.concurrent.ConcurrentHashMap<>();
    private static final int LIMITER_PRUNE_THRESHOLD = 64;
    private static final long LIMITER_IDLE_MS = Duration.ofMinutes(30).toMillis();

    static final int TITLE_MAX = 120;
    static final int CONTENT_MAX = 20000;
    static final int CONTACT_MAX = 200;
    static final int AUTHOR_MAX = 80;
    static final int URL_MAX = 500;

    /** 投稿类型白名单；link / resource 必须带合法 URL。 */
    static final java.util.Set<String> SUBMISSION_TYPES =
        java.util.Set.of("article", "idea", "link", "resource");

    private final ReactiveExtensionClient client;
    private final SubmissionMailNotifier mailNotifier;
    private final RateLimiterRegistry rateLimiterRegistry;

    @Override
    public RouterFunction<ServerResponse> endpoint() {
        final var tag = "api.plugin.halo.run/v1alpha1/SubmissionPublic";
        return route()
            .GET("/plugins/PluginPostSignature/submit-channels", this::getSubmitChannels,
                builder -> builder.operationId("GetSubmitChannels")
                    .description("Which submission channels are enabled (public, no auth)")
                    .tag(tag))
            .POST("/plugins/PluginPostSignature/submissions/send-code", this::sendVerifyCode,
                builder -> builder.operationId("SendSubmissionVerifyCode")
                    .description("Send a 6-digit email verification code before web submission")
                    .tag(tag))
            .POST("/plugins/PluginPostSignature/submissions", this::createSubmission,
                builder -> builder.operationId("CreateSubmission")
                    .description("Submit an article (public, email code required)")
                    .tag(tag))
            .build();
    }

    /**
     * 投稿方式开关：{@code {"email":true,"web":true}}。
     *
     * <p>投稿页据此显隐「邮箱投稿」卡片与在线表单。设置读取失败时两个渠道一律按关闭返回
     * （fail-closed，HALO-107/175）：配置异常时不展示任何投稿入口，避免误导投稿人。</p>
     */
    private Mono<ServerResponse> getSubmitChannels(ServerRequest request) {
        return mailNotifier.submissionConfig()
            .map(cfg -> new SubmitChannels(cfg.isSubmitByEmail(), cfg.isSubmitByWeb()))
            // 配置不可读时所有渠道关闭（fail-closed）
            .defaultIfEmpty(new SubmitChannels(false, false))
            .flatMap(channels -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(channels));
    }

    @Override
    public GroupVersion groupVersion() {
        return GroupVersion.parseAPIVersion("api.plugin.halo.run/v1alpha1");
    }

    /** 发送 6 位邮箱验证码；未验证邮箱不能提交在线投稿，避免冒充他人刷稿与邮件轰炸。 */
    private Mono<ServerResponse> sendVerifyCode(ServerRequest request) {
        var clientIp = clientIp(request);
        var ipLimiter = limiterFor("submission-code-ip-" + clientIp, SUBMIT_RATE_LIMITER_CONFIG);
        var globalLimiter = rateLimiterRegistry.rateLimiter("submission-code-global",
            GLOBAL_RATE_LIMITER_CONFIG);
        pruneEmailCodesIfNeeded();
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> ensureWebSubmissionOpenForCode()
                .then(Mono.defer(() -> {
                    var raw = body.get("email");
                    var email = raw == null ? ""
                        : raw.toString().trim().toLowerCase(Locale.ROOT);
                    if (!SubmissionMailNotifier.isEmail(email) || email.length() > CONTACT_MAX) {
                        return Mono.<ServerResponse>error(
                            new IllegalArgumentException("请填写正确的邮箱地址"));
                    }
                    return withEmailLock(email, () -> {
                        long now = System.currentTimeMillis();
                        var bucket = emailCodes.computeIfAbsent(email, key -> new CodeBucket());
                        if (now - bucket.lastIssuedAt < CODE_RESEND_COOLDOWN_MS) {
                            // 冷却期内不重发也返回同样的「已发送」响应：不让响应差异泄露
                            // 「这个邮箱刚被请求过」，也不作废已发出的有效验证码（HALO-171/165）。
                            return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                                .bodyValue(Map.of("sent", true));
                        }
                        var code = String.format(Locale.ROOT, "%06d",
                            CODE_RANDOM.nextInt(1_000_000));
                        var fresh = new CodeEntry(code, now + CODE_TTL_MS, now, 0);
                        // 冷却检查与写入在分段锁内原子完成，杜绝并发双发/覆盖（HALO-230）
                        bucket.codes.put(code, fresh);
                        bucket.lastIssuedAt = now;
                        var cleanup = mailNotifier.cleanupStaleSubscriptions();
                        if (cleanup != null) {
                            cleanup.subscribe();
                        }
                        return mailNotifier.sendVerifyCode(email, code)
                            .timeout(CODE_SEND_TIMEOUT)
                            .flatMap(ignored -> ServerResponse.ok()
                                .contentType(MediaType.APPLICATION_JSON)
                                .bodyValue(Map.of("sent", true)))
                            .onErrorResume(error -> {
                                // 只回滚本次写入的新条目：并发请求写入的其它码不受影响（HALO-230）
                                bucket.codes.remove(code, fresh);
                                log.warn("发送投稿验证码失败: {}", error.toString());
                                return Mono.<ServerResponse>error(new IllegalStateException(
                                    "验证码发送超时或失败，之前已收到的验证码仍然有效，请稍后重试"));
                            });
                    });
                })))
            .transformDeferred(RateLimiterOperator.of(globalLimiter))
            /* 顺序与 createSubmission 一致：IP 限流必须比全站限流更外层先执行。 */
            .transformDeferred(RateLimiterOperator.of(ipLimiter))
            .onErrorResume(RequestNotPermitted.class, e -> ServerResponse.status(429)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse("验证码请求过于频繁，请稍后再试")))
            .onErrorResume(WebSubmissionClosedException.class, e -> ServerResponse.status(403)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(DecodingException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse("请求体不是合法的 JSON")))
            .onErrorResume(org.springframework.web.server.ServerWebInputException.class,
                e -> ServerResponse.badRequest()
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("请求体不是合法的 JSON")))
            .onErrorResume(IllegalArgumentException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(IllegalStateException.class, e -> ServerResponse.status(502)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(error -> {
                log.error("发送投稿验证码失败", error);
                return ServerResponse.status(500)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("验证码发送失败，请稍后重试"));
            });
    }

    /**
     * 校验并一次性消费邮箱验证码（HALO-166/171）：
     * 一个邮箱下允许多个有效码共存，重发不作废旧码；同码并发只有一个请求能带走条目；
     * 输错累计 {@value #CODE_MAX_ATTEMPTS} 次即作废；过期/错误统一同一句错误文案。
     *
     * @return 被消费的条目，供后续落库失败时原样恢复（HALO-093）
     */
    private CodeEntry verifyEmailCode(String email, String presented) {
        if (StringUtils.isBlank(presented)) {
            throw new IllegalArgumentException("请先获取并填写邮箱验证码");
        }
        String normalized = email.trim().toLowerCase(Locale.ROOT);
        var bucket = emailCodes.get(normalized);
        if (bucket == null) {
            throw new IllegalArgumentException("验证码无效或已过期，请重新获取");
        }
        var presentedBytes = presented.trim().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        var consumed = new java.util.concurrent.atomic.AtomicReference<CodeEntry>();
        long now = System.currentTimeMillis();
        bucket.codes.forEach((code, entry) -> {
            if (now > entry.expiresAt()) {
                bucket.codes.remove(code, entry);
                return;
            }
            if (MessageDigest.isEqual(
                entry.code().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                presentedBytes)) {
                if (bucket.codes.remove(code, entry)) {
                    consumed.set(entry);
                }
            } else {
                int attempts = entry.attempts() + 1;
                var updated = attempts >= CODE_MAX_ATTEMPTS ? null
                    : new CodeEntry(entry.code(), entry.expiresAt(), entry.issuedAt(), attempts);
                if (updated == null) {
                    bucket.codes.remove(code, entry);
                } else {
                    bucket.codes.replace(code, entry, updated);
                }
            }
        });
        if (bucket.codes.isEmpty()) {
            emailCodes.remove(normalized, bucket);
        }
        var entry = consumed.get();
        if (entry == null) {
            throw new IllegalArgumentException("验证码无效或已过期，请重新获取");
        }
        return entry;
    }

    /** 落库/查重失败后把刚消费的验证码放回（仅当没有更新的码占位），避免用户被迫重取码。 */
    private void restoreEmailCode(String email, CodeEntry entry) {
        if (entry == null || System.currentTimeMillis() > entry.expiresAt()) {
            return;
        }
        var normalized = email.trim().toLowerCase(Locale.ROOT);
        var bucket = emailCodes.computeIfAbsent(normalized, key -> new CodeBucket());
        bucket.codes.putIfAbsent(entry.code(), entry);
    }

    /** 在邮箱分段锁内执行验证码发送，保证冷却检查 + 写入原子化。 */
    private <T> Mono<T> withEmailLock(String email, java.util.function.Supplier<Mono<T>> action) {
        var lock = lockFor(emailLocks, email);
        return Mono.usingWhen(
            Mono.fromCallable(() -> {
                lock.acquire();
                return true;
            }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic()),
            ignored -> Mono.defer(action),
            ignored -> Mono.fromRunnable(lock::release),
            (ignored, err) -> Mono.fromRunnable(lock::release),
            ignored -> Mono.fromRunnable(lock::release));
    }

    /** 在联系方式分段锁内执行「查重 → 落库 → 落库后查重」，保证同邮箱并发只留一篇。 */
    private <T> Mono<T> withContactLock(String contact, java.util.function.Supplier<Mono<T>> action) {
        var lock = lockFor(contactLocks, contact);
        return Mono.usingWhen(
            Mono.fromCallable(() -> {
                lock.acquire();
                return true;
            }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic()),
            ignored -> Mono.defer(action),
            ignored -> Mono.fromRunnable(lock::release),
            (ignored, err) -> Mono.fromRunnable(lock::release),
            ignored -> Mono.fromRunnable(lock::release));
    }

    /** 验证码表定期清理过期项，避免大量未验证邮箱把内存撑大（HALO-165）。 */
    private void pruneEmailCodesIfNeeded() {
        long now = System.currentTimeMillis();
        int size = emailCodes.values().stream().mapToInt(b -> b.codes.size()).sum();
        if (size <= CODE_PRUNE_THRESHOLD) {
            return;
        }
        emailCodes.forEach((email, bucket) -> {
            bucket.codes.entrySet().removeIf(e -> now > e.getValue().expiresAt());
            if (bucket.codes.isEmpty()) {
                emailCodes.remove(email, bucket);
            }
        });
    }

    /** 验证码发送前的投稿开关检查：关站/配置不可读时拒绝发码（HALO-165，fail-closed）。 */
    private Mono<Void> ensureWebSubmissionOpenForCode() {
        return mailNotifier.submissionConfig()
            .map(SubmissionMailNotifier.SubmissionConfig::isSubmitByWeb)
            .defaultIfEmpty(false)
            .flatMap(open -> Boolean.TRUE.equals(open)
                ? Mono.<Void>empty()
                : Mono.error(new WebSubmissionClosedException()));
    }

    // 包级可见：仅供同包单测调用，公开路由与契约不变
    Mono<ServerResponse> createSubmission(ServerRequest request) {
        var clientIp = clientIp(request);
        var limiter = limiterFor("submission-ip-" + clientIp, SUBMIT_RATE_LIMITER_CONFIG);
        var globalLimiter = rateLimiterRegistry.rateLimiter("submission-global",
            GLOBAL_RATE_LIMITER_CONFIG);
        pruneEmailCodesIfNeeded();
        return request.bodyToMono(SubmissionRequest.class)
            // 空 body 不落空响应（否则路由层给 404/空），统一按参数错误回 400（HALO-113）
            .switchIfEmpty(Mono.error(new IllegalArgumentException("请求内容不能为空")))
            .flatMap(this::ensureWebSubmissionOpen)
            .flatMap(this::validate)
            .flatMap(body -> withContactLock(body.contact(), () ->
                submitLocked(body, clientIp)))
            .map(SubmissionPublicEndpoint::toView)
            .flatMap(view -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(view))
            .transformDeferred(RateLimiterOperator.of(globalLimiter))
            /* 顺序不能反：外层先执行，IP 限流必须先于全站限流扣配额——
               否则单个 IP 每次被 IP 限流拒绝前也会先消耗一个全站配额，60 次请求就能把全站打满。 */
            .transformDeferred(RateLimiterOperator.of(limiter))
            .onErrorResume(DecodingException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse("请求体不是合法的 JSON")))
            .onErrorResume(org.springframework.web.server.ServerWebInputException.class,
                e -> ServerResponse.badRequest()
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("请求体不是合法的 JSON")))
            .onErrorResume(WebSubmissionClosedException.class, e -> ServerResponse.status(403)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(RequestNotPermitted.class, e -> ServerResponse.status(429)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse("投稿过于频繁，请稍后再试")))
            .onErrorResume(IllegalArgumentException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(error -> {
                log.error("提交投稿失败", error);
                return ServerResponse.status(500)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("提交失败，请稍后重试"));
            });
    }

    /** 取（或创建）指定作用域的限流器，并登记用于空闲清理。 */
    private RateLimiter limiterFor(String name, RateLimiterConfig config) {
        limiterNames.add(name);
        limiterLastUsed.put(name, System.currentTimeMillis());
        pruneLimitersIfNeeded();
        return rateLimiterRegistry.rateLimiter(name, config);
    }

    /** 超过阈值后清理 30 分钟未用的 IP 限流器，防注册表无限增长（同划线端点口径）。 */
    private void pruneLimitersIfNeeded() {
        if (limiterNames.size() <= LIMITER_PRUNE_THRESHOLD) {
            return;
        }
        long now = System.currentTimeMillis();
        limiterLastUsed.forEach((name, lastUsed) -> {
            if (now - lastUsed > LIMITER_IDLE_MS) {
                limiterLastUsed.remove(name);
                if (limiterNames.remove(name)) {
                    rateLimiterRegistry.remove(name);
                }
            }
        });
    }

    /**
     * 取客户端 IP（限流 key 与入库追溯共用）：可信代理才读 XFF 右值，直连用 socket 地址。
     * 详见 {@link ClientIpUtils}。
     */
    private static String clientIp(ServerRequest request) {
        return ClientIpUtils.of(request);
    }

    /**
     * 同一邮箱已有他人待处理（PENDING）投稿时拒绝，防止抢先占用他人邮箱；
     * 同一 IP 对自己邮箱的重复提交仍受邮箱验证码与限流约束。
     */
    private Mono<Void> ensureNotDuplicate(SubmissionRequest body, String clientIp) {
        return pendingByContact(body.contact())
            // 未知 IP（取不到真实来源）不参与「同 IP 不算重复」的豁免，避免所有无 IP 请求互相误伤（HALO-172）
            .filter(existing -> {
                var ip = existing.getSpec() == null ? null : existing.getSpec().getIp();
                return !(clientIp != null && !clientIp.isBlank() && clientIp.equals(ip));
            })
            .next()
            .flatMap(other -> Mono.<Void>error(
                new IllegalArgumentException("该邮箱已提交过投稿，请等待处理或更换邮箱")));
    }

    private reactor.core.publisher.Flux<Submission> pendingByContact(String contact) {
        var listOptions = ListOptions.builder()
            .andQuery(equal("spec.contact", contact))
            .andQuery(equal("spec.status", "PENDING"))
            .build();
        return client.listAll(Submission.class, listOptions, Sort.unsorted());
    }

    /** 联系方式分段锁内的一次提交：验证码消费 → 查重 → 落库 → 落库后查重 → 通知。 */
    private Mono<Submission> submitLocked(SubmissionRequest body, String clientIp) {
        var consumed = new java.util.concurrent.atomic.AtomicReference<CodeEntry>();
        return Mono.defer(() -> {
            consumed.set(verifyEmailCode(body.contact(), body.emailCode()));
            return Mono.just(body);
        })
            .flatMap(validated -> ensureNotDuplicate(validated, clientIp).thenReturn(validated))
            .flatMap(validated -> client.create(toEntity(validated, clientIp)))
            // 查后建竞态兜底：落库后再查一次，按最早创建时间定唯一胜者（HALO-112/172/228）
            .flatMap(this::resolveConcurrentDuplicate)
            /* 邮件通知不能挡住访客提交：subscribe+emit 走 boundedElastic，这里只发起不等结果。
               失败已在 notifier 内部吞掉记日志，投稿照常入库。 */
            .flatMap(created -> {
                mailNotifier.notifyAsync(created).subscribe();
                return Mono.just(created);
            })
            .onErrorResume(error -> {
                // 验证码在本请求里刚被消费，但查重/落库失败：放回原码，用户可直接重试（HALO-093）
                restoreEmailCode(body.contact(), consumed.get());
                return Mono.error(error);
            });
    }

    /**
     * 并发同邮箱投稿的落库后兜底：查后建不是原子的，跨实例并发可能双投。
     * 这里重查同 contact 的 PENDING，按 creationTimestamp（同刻按 name）取最早者为唯一胜者，
     * 其余由本次调用删除并报重复错误（同一邮箱最终只留一篇 PENDING）。
     */
    private Mono<Submission> resolveConcurrentDuplicate(Submission created) {
        var name = created.getMetadata().getName();
        return pendingByContact(created.getSpec().getContact())
            .collectList()
            .flatMap(all -> {
                var winner = all.stream()
                    .min(Comparator.comparing(
                        (Submission s) -> s.getMetadata().getCreationTimestamp(),
                        Comparator.nullsLast(Comparator.naturalOrder()))
                        .thenComparing(s -> s.getMetadata().getName()))
                    .map(s -> s.getMetadata().getName())
                    .orElse(name);
                if (winner.equals(name)) {
                    return Mono.just(created);
                }
                return client.delete(created)
                    .then(Mono.<Submission>error(new IllegalArgumentException(
                        "该邮箱已提交过投稿，请等待处理或更换邮箱")));
            });
    }

    // 驳回已迁至 SubmissionAdminEndpoint（带 RBAC 校验），公开端点只保留提交动作。

    /**
     * 网站投稿关闭时直接拦住：在参数校验之前判断，避免访客填完一整页才被告知入口已关。
     */
    private Mono<SubmissionRequest> ensureWebSubmissionOpen(SubmissionRequest body) {
        return mailNotifier.submissionConfig()
            .map(SubmissionMailNotifier.SubmissionConfig::isSubmitByWeb)
            // 配置不可读时默认关闭（fail-closed），不按全开放行
            .defaultIfEmpty(false)
            .flatMap(open -> Boolean.TRUE.equals(open)
                ? Mono.just(body)
                : Mono.error(new WebSubmissionClosedException()));
    }

    private Mono<SubmissionRequest> validate(SubmissionRequest body) {
        var title = StringUtils.trimToNull(body.title());
        var content = StringUtils.trimToNull(body.content());
        if (title == null || content == null) {
            return Mono.error(new IllegalArgumentException("标题与内容不能为空"));
        }
        if (title.length() > TITLE_MAX) {
            return Mono.error(new IllegalArgumentException("标题不能超过 " + TITLE_MAX + " 字"));
        }
        if (content.length() > CONTENT_MAX) {
            return Mono.error(
                new IllegalArgumentException("内容不能超过 " + CONTENT_MAX + " 字"));
        }
        // 联系方式（邮箱）统一小写归一入参：查重与入库同口径，避免大小写绕过去重（HALO-112/172）
        var contact = StringUtils.trimToNull(body.contact());
        if (contact != null) {
            contact = contact.toLowerCase(Locale.ROOT);
        }
        if (contact != null && contact.length() > CONTACT_MAX) {
            return Mono.error(new IllegalArgumentException("联系方式过长"));
        }
        // 邮箱口径与通知器统一（SubmissionMailNotifier.isEmail），避免端点接受、通知器拒收（HALO-167）
        if (contact == null || !SubmissionMailNotifier.isEmail(contact)) {
            return Mono.error(new IllegalArgumentException("请填写正确的邮箱地址"));
        }
        var author = StringUtils.trimToNull(body.author());
        if (author != null && author.length() > AUTHOR_MAX) {
            return Mono.error(new IllegalArgumentException("署名过长"));
        }
        // 类型：缺省 article（兼容旧客户端）；白名单外一律拒绝。
        var type = StringUtils.defaultIfBlank(StringUtils.trimToNull(body.type()), "article");
        if (!SUBMISSION_TYPES.contains(type)) {
            return Mono.error(new IllegalArgumentException("不支持的投稿类型"));
        }
        // 链接：link / resource 需要填推荐地址；article / idea 选填。
        var url = StringUtils.trimToNull(body.url());
        if (url != null) {
            if (url.length() > URL_MAX) {
                return Mono.error(new IllegalArgumentException("链接过长"));
            }
            if (!isValidHttpUrl(url)) {
                return Mono.error(new IllegalArgumentException("链接必须是以 http(s):// 开头的合法网址"));
            }
        }
        if (url == null && ("link".equals(type) || "resource".equals(type))) {
            return Mono.error(new IllegalArgumentException("该类型投稿需要填写推荐链接"));
        }
        return Mono.just(new SubmissionRequest(title, content, contact, author, type, url,
            body.emailCode()));
    }

    /**
     * 校验 http(s) 链接：先判前缀长度避免短串 substring 越界，再要求无空白/控制字符、
     * 能解析为 URI 且带主机名，防止「http:// 后随便跟什么都过」。
     */
    static boolean isValidHttpUrl(String url) {
        if (url == null || url.length() < 8 || url.length() > URL_MAX) {
            return false;
        }
        if (!(url.regionMatches(true, 0, "http://", 0, 7)
            || url.regionMatches(true, 0, "https://", 0, 8))) {
            return false;
        }
        for (int i = 0; i < url.length(); i++) {
            char ch = url.charAt(i);
            if (ch <= 0x20 || ch == 0x7f) {
                return false;
            }
        }
        try {
            var uri = new java.net.URI(url);
            var host = uri.getHost();
            if (host == null || host.isBlank()) {
                return false;
            }
            return uri.getScheme() != null
                && ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()));
        } catch (java.net.URISyntaxException e) {
            return false;
        }
    }

    private static Submission toEntity(SubmissionRequest body, String ip) {
        var submission = new Submission();
        var metadata = new Metadata();
        metadata.setName(UUID.randomUUID().toString());
        metadata.setCreationTimestamp(Instant.now());
        submission.setMetadata(metadata);
        var spec = new Submission.SubmissionSpec();
        spec.setTitle(body.title());
        spec.setContent(body.content());
        spec.setContact(body.contact());
        spec.setAuthor(body.author());
        spec.setType(body.type());
        spec.setUrl(body.url());
        spec.setSource("website");
        spec.setStatus("PENDING");
        spec.setIp(ip);
        submission.setSpec(spec);
        return submission;
    }

    private static SubmissionView toView(Submission s) {
        var spec = s.getSpec();
        return new SubmissionView(
            s.getMetadata().getName(),
            spec == null ? null : spec.getTitle(),
            spec == null ? null : spec.getContent(),
            spec == null ? null : spec.getContact(),
            spec == null ? null : spec.getAuthor(),
            spec == null ? null : spec.getSource(),
            spec == null ? null : spec.getStatus(),
            spec == null ? null : spec.getType(),
            s.getMetadata().getCreationTimestamp() == null
                ? null : s.getMetadata().getCreationTimestamp().toString()
        );
    }

    /** 提交请求体。 */
    public record SubmissionRequest(String title, String content, String contact,
        String author, String type, String url, String emailCode) {}

    /** 公开视图：不回显 IP，避免泄露访客信息。 */
    public record SubmissionView(String name, String title, String content, String contact,
        String author, String source, String status, String type, String creationTime) {}

    /** 错误响应。 */
    public record ErrorResponse(String message) {}

    /** 投稿方式开关：{@code email}=邮件投稿卡片，{@code web}=在线表单。 */
    public record SubmitChannels(boolean email, boolean web) {}

    /** 网站投稿已关闭时的哨兵异常，由 {@link #createSubmission} 映射为 403。 */
    static class WebSubmissionClosedException extends RuntimeException {
        WebSubmissionClosedException() {
            super("网站投稿已关闭，请改用邮件投稿");
        }
    }
}
