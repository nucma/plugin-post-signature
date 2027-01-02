package run.halo.signature;

import static org.springdoc.webflux.core.fn.SpringdocRouteBuilder.route;
import static run.halo.app.extension.index.query.Queries.equal;

import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.ratelimiter.RateLimiterRegistry;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import io.github.resilience4j.reactor.ratelimiter.operator.RateLimiterOperator;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.commons.lang3.StringUtils;
import org.springframework.core.codec.DecodingException;
import org.springframework.data.domain.Sort;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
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
    /** 验证码表超过该规模时清理已过期条目，防止内存无限增长（HALO-165/267）。 */
    private static final int CODE_PRUNE_THRESHOLD = 1000;
    /** 桶总数上限，超过后按最近活动时间淘汰闲置桶（HALO-267）。 */
    private static final int MAX_CODE_BUCKETS = 2000;
    /** 非阻塞分段锁最大等待轮次（每轮 20ms，总上界 1 秒），绝不阻塞 boundedElastic（HALO-262）。 */
    private static final int LOCK_ACQUIRE_RETRIES = 50;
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
        /** 桶级原子错猜总次数：不逐码连坐，成功校验后清零（HALO-166/260）。 */
        private final AtomicInteger failedAttempts = new AtomicInteger(0);
        private volatile long lastIssuedAt = 0;
        private volatile long lastActivityAt = 0;
        /** 错猜作废截止时间戳：冷却期内即使没有有效码也拒绝重发，杜绝「错猜+重发」绕冷却（HALO-165/309/171）。 */
        private volatile long exhaustedUntil = 0;
    }

    private record CodeEntry(String code, long expiresAt, long issuedAt) {}

    /** 签发结果，供发信移出锁外后回滚本次条目并恢复冷却戳（HALO-164/230/262）。 */
    private record IssuedCode(String email, CodeEntry entry, long previousIssuedAt) {}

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
                    // 锁内只做「冷却检查 + 写入」，发信移出锁外，慢发信不再阻塞无关邮箱（HALO-262/230）
                    return withEmailLock(email, () -> {
                        long now = System.currentTimeMillis();
                        var bucket = emailCodes.computeIfAbsent(email, key -> {
                            var created = new CodeBucket();
                            created.lastActivityAt = now;
                            return created;
                        });
                        if (now < bucket.exhaustedUntil) {
                            // 错猜作废后冷却内一律拒绝重发，5 次错猜加立即重发不能突破每邮箱冷却（HALO-309/165）
                            throw new BusyException("验证码错误次数过多，请稍后重试");
                        }
                        boolean hasValidCode = bucket.codes.values().stream()
                            .anyMatch(entry -> now <= entry.expiresAt());
                        if (now - bucket.lastIssuedAt < CODE_RESEND_COOLDOWN_MS && hasValidCode) {
                            // 冷却期内已有有效验证码时静默不重发且返回同样的「已发送」响应，
                            // 既不作废旧码也不泄露该邮箱近期是否请求过（HALO-171/165）。
                            return Mono.just(new IssuedCode(email, null, 0));
                        }
                        // 冷却期已过或从未发过码时真发新码，不假报 sent（HALO-165/171）
                        bucket.codes.entrySet().removeIf(e -> now > e.getValue().expiresAt());
                        var code = String.format(Locale.ROOT, "%06d",
                            CODE_RANDOM.nextInt(1_000_000));
                        var previousIssuedAt = bucket.lastIssuedAt;
                        var fresh = new CodeEntry(code, now + CODE_TTL_MS, now);
                        // 冷却检查与写入在分段锁内原子完成，杜绝并发双发/覆盖（HALO-230）
                        bucket.codes.put(code, fresh);
                        bucket.lastIssuedAt = now;
                        bucket.lastActivityAt = now;
                        // 签发新码绝不重置桶级错猜计次，防止「4 错 + 重发」无限循环（HALO-167）
                        return Mono.just(new IssuedCode(email, fresh, previousIssuedAt));
                    }).flatMap(issued -> {
                        if (issued.entry() == null) {
                            return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                                .bodyValue(Map.of("sent", true));
                        }
                        var cleanup = mailNotifier.cleanupStaleSubscriptions();
                        if (cleanup != null) {
                            cleanup.subscribe(null, error -> log.warn(
                                "触发订阅清理失败（不影响验证码发送）: {}", error.toString()));
                        }
                        return mailNotifier.sendVerifyCode(issued.email(), issued.entry().code())
                            .timeout(CODE_SEND_TIMEOUT)
                            .flatMap(ignored -> ServerResponse.ok()
                                .contentType(MediaType.APPLICATION_JSON)
                                .bodyValue(Map.of("sent", true)))
                            .onErrorResume(TimeoutException.class, error -> {
                                // 超时不等于未送达：保留已签发验证码，避免通知晚到后用户拿到作废码（HALO-230）
                                log.warn("发送投稿验证码超时，已签发的验证码仍然有效: {}",
                                    error.toString());
                                return Mono.<ServerResponse>error(new IllegalStateException(
                                    "验证码发送超时；若稍后收到邮件，请直接填写其中的验证码"));
                            })
                            .onErrorResume(error -> {
                                log.warn("发送投稿验证码失败: {}", error.toString());
                                // 非超时失败也可能邮件已送达：保留已签发码避免误作废，只释放冷却戳供立即重发（HALO-318）
                                return releaseFailedSendCooldown(issued)
                                    .then(Mono.<ServerResponse>error(new IllegalStateException(
                                        "验证码发送失败，请稍后重试；若稍后收到邮件，请直接填写其中的验证码")));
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
            .onErrorResume(BusyException.class, e -> ServerResponse.status(429)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(IllegalArgumentException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(IllegalStateException.class, e -> ServerResponse.status(
                    e.getMessage() != null && e.getMessage().contains("请求繁忙") ? 429 : 502)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(error -> {
                log.error("发送投稿验证码失败", error);
                return ServerResponse.status(500)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("验证码发送失败，请稍后重试"));
            });
    }

    /** 发信失败时只释放本次冷却戳，保留已签发码（可能已送达），全程在邮箱锁内原子完成（HALO-164/230/310）。 */
    private Mono<Void> releaseFailedSendCooldown(IssuedCode issued) {
        return withEmailLock(issued.email(), () -> Mono.fromRunnable(() -> {
            var bucket = emailCodes.get(issued.email());
            if (bucket == null) {
                return;
            }
            if (bucket.lastIssuedAt == issued.entry().issuedAt()) {
                bucket.lastIssuedAt = issued.previousIssuedAt();
            }
            bucket.lastActivityAt = System.currentTimeMillis();
        })).onErrorResume(error -> Mono.empty()).then();
    }

    /**
     * 校验并一次性消费邮箱验证码（HALO-166/171/260）：
     * 多码共存、重发不作废旧码；同码并发只有一个请求能带走条目；
     * 错猜按桶级原子总次数计数，绝不逐码连坐、成功校验也绝不给其它码计次。
     *
     * @return 被消费的条目，供后续落库失败时原样恢复（HALO-093）
     */
    private Mono<CodeEntry> verifyEmailCode(String email, String presented) {
        return withEmailLock(email, () -> Mono.fromCallable(
            () -> verifyEmailCodeLocked(email, presented)));
    }

    /** 桶删除与校验同邮箱分段锁，杜绝并发删桶使验证码凭空消失（HALO-310/267）。 */
    private CodeEntry verifyEmailCodeLocked(String email, String presented) {
        if (StringUtils.isBlank(presented)) {
            throw new IllegalArgumentException("请先获取并填写邮箱验证码");
        }
        String normalized = email.trim().toLowerCase(Locale.ROOT);
        var bucket = emailCodes.get(normalized);
        if (bucket == null) {
            throw new IllegalArgumentException("验证码无效或已过期，请重新获取");
        }
        var presentedBytes = presented.trim().getBytes(StandardCharsets.UTF_8);
        var consumed = new java.util.concurrent.atomic.AtomicReference<CodeEntry>();
        long now = System.currentTimeMillis();
        bucket.codes.forEach((code, entry) -> {
            if (now > entry.expiresAt()) {
                bucket.codes.remove(code, entry);
                return;
            }
            if (consumed.get() == null && MessageDigest.isEqual(
                entry.code().getBytes(StandardCharsets.UTF_8), presentedBytes)) {
                if (bucket.codes.remove(code, entry)) {
                    consumed.set(entry);
                }
            }
        });
        var entry = consumed.get();
        if (entry != null) {
            // 成功不波及其它码，并重置桶级错猜计数（HALO-260）
            bucket.failedAttempts.set(0);
            bucket.lastActivityAt = now;
            return entry;
        }
        // 只累加本次错猜 1 次；桶内其它验证码的 attempts 完全不受影响
        int failed = bucket.failedAttempts.incrementAndGet();
        bucket.lastActivityAt = now;
        if (failed >= CODE_MAX_ATTEMPTS) {
            // 达上限只清 codes，保留桶与 lastIssuedAt 冷却戳，并记作废截止期：
            // 冷却内即使「无有效码」也拒绝重发，杜绝 5 错猜+重发循环绕冷却（HALO-309/165/171/267）
            bucket.codes.clear();
            bucket.failedAttempts.set(0);
            bucket.exhaustedUntil = now + CODE_RESEND_COOLDOWN_MS;
            bucket.lastActivityAt = now;
        }
        throw new IllegalArgumentException("验证码无效或已过期，请重新获取");
    }

    /** 落库/查重失败后把刚消费的验证码放回（仅当原桶仍在），避免用户被迫重取码或绕冷却。 */
    private Mono<Void> restoreEmailCode(String email, CodeEntry entry) {
        if (entry == null || System.currentTimeMillis() > entry.expiresAt()) {
            return Mono.empty();
        }
        var normalized = email.trim().toLowerCase(Locale.ROOT);
        return withEmailLock(normalized, () -> Mono.fromRunnable(() -> {
            var bucket = emailCodes.get(normalized);
            if (bucket != null) {
                bucket.codes.putIfAbsent(entry.code(), entry);
                bucket.lastActivityAt = System.currentTimeMillis();
            }
        })).onErrorResume(error -> Mono.empty()).then();
    }

    /** 非阻塞有界等待获取分段锁：不占用 boundedElastic 线程，取消也不会泄漏许可（HALO-262）。 */
    private Mono<Boolean> acquireLock(Semaphore lock, int retries) {
        if (lock.tryAcquire()) {
            return Mono.just(true);
        }
        if (retries <= 0) {
            return Mono.error(new BusyException("请求繁忙，请稍后重试"));
        }
        return Mono.delay(Duration.ofMillis(20))
            .then(Mono.defer(() -> acquireLock(lock, retries - 1)));
    }

    private <T> Mono<T> withLock(Semaphore lock, java.util.function.Supplier<Mono<T>> action) {
        return Mono.usingWhen(
            acquireLock(lock, LOCK_ACQUIRE_RETRIES),
            ignored -> Mono.defer(action),
            ignored -> Mono.fromRunnable(lock::release),
            (ignored, err) -> Mono.fromRunnable(lock::release),
            ignored -> Mono.fromRunnable(lock::release));
    }

    /** 在邮箱分段锁内执行验证码发送前的冷却检查 + 写入。 */
    private <T> Mono<T> withEmailLock(String email, java.util.function.Supplier<Mono<T>> action) {
        return withLock(lockFor(emailLocks, email), action);
    }

    /** 在联系方式分段锁内执行「查重 → 落库 → 落库后查重」，保证同邮箱并发只留一篇。 */
    private <T> Mono<T> withContactLock(String contact, java.util.function.Supplier<Mono<T>> action) {
        return withLock(lockFor(contactLocks, contact), action);
    }

    /**
     * 基于 ConfigMap 乐观锁的跨实例原子查重声明（HALO-112/228）：
     * 单 JVM 分段锁挡不住多实例并发，这里用扩展存储版本号 CAS 抢占按邮箱派生的 claim，
     * 抢占成功才执行查重+落库，结束后释放；无 claim 租约泄漏（30 秒自动过期）。
     */
    private static final String CLAIM_CONFIG_MAP_PREFIX = "plugin-post-signature-claims-";
    private static final int CLAIM_SHARDS = 8;
    private static final Duration CLAIM_LEASE = Duration.ofSeconds(30);
    private static final int CLAIM_MAX_RETRIES = 8;
    private static final int CLAIM_RELEASE_RETRIES = 3;

    private record ContactClaim(String owner, long expiresAt) {}

    private static String claimConfigMapName(String key) {
        return CLAIM_CONFIG_MAP_PREFIX + Math.floorMod(key.hashCode(), CLAIM_SHARDS);
    }

    private <T> Mono<T> withContactClaim(String contact, java.util.function.Supplier<Mono<T>> action) {
        var key = claimKey(contact);
        var owner = UUID.randomUUID().toString();
        return acquireContactClaim(key, owner, CLAIM_MAX_RETRIES)
            .flatMap(acquired -> {
                // 长动作期间续租，避免 30 秒租约到期后被另一路抢占生成两篇草稿（HALO-112/229）
                var renew = Flux.interval(Duration.ofSeconds(10))
                    .concatMap(tick -> renewContactClaim(key, owner))
                    .onErrorResume(error -> Mono.empty())
                    .subscribe();
                return Mono.defer(action)
                    .doFinally(signal -> {
                        renew.dispose();
                        releaseContactClaim(key, owner, CLAIM_RELEASE_RETRIES)
                            .subscribe(null, error -> log.warn("释放投稿查重锁失败: {}", error.toString()));
                    });
            });
    }

    private Mono<Void> renewContactClaim(String key, String owner) {
        return claimConfigMap(key).flatMap(cm -> Mono.defer(() -> {
            Map<String, ContactClaim> claims;
            try {
                claims = parseClaims(cm);
            } catch (IllegalArgumentException error) {
                return Mono.empty();
            }
            var held = claims.get(key);
            if (held == null || !owner.equals(held.owner())) {
                return Mono.empty();
            }
            claims.put(key, new ContactClaim(owner, System.currentTimeMillis()
                + CLAIM_LEASE.toMillis()));
            putClaimsPreservingOtherKeys(cm, claims);
            return client.update(cm).then();
        })).onErrorResume(error -> Mono.empty()).then();
    }

    private Mono<String> acquireContactClaim(String key, String owner, int remaining) {
        return claimConfigMap(key).flatMap(cm -> {
            Map<String, ContactClaim> claims;
            try {
                claims = parseClaims(cm);
            } catch (IllegalArgumentException error) {
                // 解析失败 fail-closed：绝不把空锁写回覆盖在途 claim（HALO-312）
                log.warn("解析投稿查重锁失败，拒绝写回: {}", error.toString());
                return Mono.error(new BusyException("请求繁忙，请稍后重试"));
            }
            long now = System.currentTimeMillis();
            claims.entrySet().removeIf(e -> e.getValue().expiresAt() <= now);
            if (claims.containsKey(key)) {
                // claim 被占与真重复分开映射：被占返回 429，真重复仍返回 400（HALO-228/351）
                return remaining <= 0
                    ? Mono.<String>error(new BusyException("该邮箱的投稿正在处理中，请稍后重试"))
                    : Mono.delay(Duration.ofMillis(50))
                        .then(Mono.defer(() -> acquireContactClaim(key, owner, remaining - 1)));
            }
            claims.put(key, new ContactClaim(owner, now + CLAIM_LEASE.toMillis()));
            putClaimsPreservingOtherKeys(cm, claims);
            return client.update(cm).thenReturn(owner)
                .onErrorResume(HighlightsEndpoint::isOptimisticLockFailure, error ->
                    remaining <= 0
                        ? Mono.<String>error(new BusyException("请求繁忙，请稍后重试"))
                        : Mono.delay(Duration.ofMillis(30)).then(Mono.defer(() ->
                            acquireContactClaim(key, owner, remaining - 1))));
        });
    }

    private Mono<Void> releaseContactClaim(String key, String owner, int remaining) {
        return claimConfigMap(key)
            .flatMap(cm -> Mono.defer(() -> {
                Map<String, ContactClaim> claims;
                try {
                    claims = parseClaims(cm);
                } catch (IllegalArgumentException error) {
                    log.warn("释放投稿查重锁时解析失败: {}", error.toString());
                    return Mono.<Void>empty();
                }
                var held = claims.get(key);
                if (held == null || !owner.equals(held.owner())) {
                    return Mono.empty();
                }
                claims.remove(key);
                putClaimsPreservingOtherKeys(cm, claims);
                return client.update(cm).then();
            }))
            .onErrorResume(HighlightsEndpoint::isOptimisticLockFailure, error ->
                remaining <= 0 ? Mono.empty()
                    : Mono.delay(Duration.ofMillis(30))
                        .then(Mono.defer(() -> releaseContactClaim(key, owner, remaining - 1))))
            .onErrorResume(error -> Mono.empty())
            .then();
    }

    /** 写回 claims 时保留该 ConfigMap 的其它键，避免抹掉其它用途数据（HALO-312）。 */
    private static void putClaimsPreservingOtherKeys(run.halo.app.extension.ConfigMap cm,
        Map<String, ContactClaim> claims) {
        var data = cm.getData() == null
            ? new java.util.HashMap<String, String>() : new java.util.HashMap<>(cm.getData());
        data.put("claims", writeClaims(claims));
        cm.setData(data);
    }

    private Mono<run.halo.app.extension.ConfigMap> claimConfigMap(String key) {
        var name = claimConfigMapName(key);
        return client.fetch(run.halo.app.extension.ConfigMap.class, name)
            .switchIfEmpty(Mono.defer(() -> {
                var cm = new run.halo.app.extension.ConfigMap();
                var metadata = new Metadata();
                metadata.setName(name);
                cm.setMetadata(metadata);
                cm.setData(new java.util.HashMap<>());
                return client.create(cm)
                    .onErrorResume(HighlightsEndpoint::isCreateConflict, error ->
                        client.fetch(run.halo.app.extension.ConfigMap.class, name));
            }))
            // create 冲突后 fetch 仍空：映射繁忙而非返回空响应（HALO-312/351）
            .switchIfEmpty(Mono.error(new BusyException("请求繁忙，请稍后重试")));
    }

    private static String claimKey(String contact) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            digest.update(StringUtils.defaultString(contact)
                .toLowerCase(Locale.ROOT).trim().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest.digest());
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static Map<String, ContactClaim> parseClaims(run.halo.app.extension.ConfigMap cm) {
        var result = new java.util.LinkedHashMap<String, ContactClaim>();
        if (cm == null || cm.getData() == null) {
            return result;
        }
        var raw = cm.getData().get("claims");
        if (StringUtils.isBlank(raw)) {
            return result;
        }
        try {
            var tree = new com.fasterxml.jackson.databind.ObjectMapper().readTree(raw);
            if (tree == null || !tree.isObject()) {
                // 合法 JSON 但非对象也 fail-closed，绝不静默丢弃后写回覆盖（HALO-312/351）
                throw new IllegalArgumentException("claims 根节点不是对象");
            }
            var fields = tree.fields();
            while (fields.hasNext()) {
                var entry = fields.next();
                var node = entry.getValue();
                if (node == null || !node.isObject()
                    || node.get("owner") == null || !node.get("owner").isTextual()
                    || StringUtils.isBlank(node.get("owner").asText())
                    || node.get("expiresAt") == null || !node.get("expiresAt").isIntegralNumber()) {
                    // 全有或全无：任一坏条目都 fail-closed（HALO-312/351）
                    throw new IllegalArgumentException("claims 条目字段缺失或类型非法");
                }
                result.put(entry.getKey(), new ContactClaim(
                    node.get("owner").asText(), node.get("expiresAt").asLong()));
            }
        } catch (IllegalArgumentException error) {
            throw error;
        } catch (Exception error) {
            throw new IllegalArgumentException("claims 解析失败: " + error.getMessage(), error);
        }
        return result;
    }

    private static String writeClaims(Map<String, ContactClaim> claims) {
        var root = new com.fasterxml.jackson.databind.node.ObjectNode(
            com.fasterxml.jackson.databind.node.JsonNodeFactory.instance);
        claims.forEach((key, claim) -> {
            var node = root.putObject(key);
            node.put("owner", claim.owner());
            node.put("expiresAt", claim.expiresAt());
        });
        return root.toString();
    }

    /**
     * 清理过期验证码与闲置空桶（HALO-165/267）：
     * 空桶在冷却期内保留 lastIssuedAt 防止绕过冷却，超过冷却期才回收；
     * 桶总数超过上限时按最近活动时间淘汰最旧桶，发信失败空桶同样受控。
     */
    private volatile long lastCodePruneAt = 0;
    private static final long CODE_PRUNE_INTERVAL_MS = Duration.ofSeconds(30).toMillis();

    private void pruneEmailCodesIfNeeded() {
        long now = System.currentTimeMillis();
        // 规模门槛 + 时间节流：不再每次 send-code/create 无条件全桶扫描抢锁（HALO-267）
        int size = emailCodes.values().stream().mapToInt(b -> b.codes.size()).sum();
        boolean overLimit = size > CODE_PRUNE_THRESHOLD || emailCodes.size() > MAX_CODE_BUCKETS;
        if (!overLimit && now - lastCodePruneAt < CODE_PRUNE_INTERVAL_MS) {
            return;
        }
        if (!overLimit) {
            // 仅低频清理过期条目，不逐桶抢分段锁
            emailCodes.values().forEach(bucket ->
                bucket.codes.entrySet().removeIf(e -> now > e.getValue().expiresAt()));
            lastCodePruneAt = now;
            return;
        }
        lastCodePruneAt = now;
        emailCodes.forEach((email, bucket) -> {
            var lock = lockFor(emailLocks, email);
            if (!lock.tryAcquire()) {
                return;
            }
            try {
                bucket.codes.entrySet().removeIf(e -> now > e.getValue().expiresAt());
                if (bucket.codes.isEmpty()
                    && now >= bucket.exhaustedUntil
                    && now - bucket.lastIssuedAt >= CODE_RESEND_COOLDOWN_MS) {
                    emailCodes.remove(email, bucket);
                }
            } finally {
                lock.release();
            }
        });
        // 淘汰本身只回收无有效码且已出冷却/作废期的闲置桶，
        // 绝不为凑阈值删除有效验证码或冷却期桶（HALO-267/310/318）。
        var excess = Math.max(emailCodes.size() - MAX_CODE_BUCKETS, 0);
        emailCodes.entrySet().stream()
            .sorted(Comparator.comparingLong((Map.Entry<String, CodeBucket> e) ->
                e.getValue().lastActivityAt))
            .limit(Math.max(excess, emailCodes.size() / 2))
            .forEach(entry -> {
                var bucket = entry.getValue();
                // 淘汰只在邮箱锁内执行，且不删冷却期/有效码桶（HALO-267/310）
                if (!bucket.codes.isEmpty()
                    || now < bucket.exhaustedUntil
                    || now - bucket.lastIssuedAt < CODE_RESEND_COOLDOWN_MS) {
                    return;
                }
                var lock = lockFor(emailLocks, entry.getKey());
                if (lock.tryAcquire()) {
                    try {
                        if (bucket.codes.isEmpty()
                            && now >= bucket.exhaustedUntil
                            && now - bucket.lastIssuedAt >= CODE_RESEND_COOLDOWN_MS) {
                            emailCodes.remove(entry.getKey(), bucket);
                        }
                    } finally {
                        lock.release();
                    }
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
        final String submissionName = UUID.randomUUID().toString();
        final var consumed = new java.util.concurrent.atomic.AtomicReference<CodeEntry>();
        return request.bodyToMono(SubmissionRequest.class)
            // 空 body 不落空响应（否则路由层给 404/空），统一按参数错误回 400（HALO-113）
            .switchIfEmpty(Mono.error(new IllegalArgumentException("请求内容不能为空")))
            .flatMap(this::ensureWebSubmissionOpen)
            .flatMap(this::validate)
            .flatMap(body -> withContactLock(body.contact(), () ->
                // 锁内 claim+查重+落库加总超时，慢 DB 不会把同分段无关联系人长期拖死（HALO-262）
                submitLocked(body, clientIp, submissionName, consumed)
                    .timeout(Duration.ofSeconds(15))
                    .onErrorResume(java.util.concurrent.TimeoutException.class,
                        error -> recoverTimedOutSubmission(submissionName, body.contact(),
                            consumed.get()))))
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
            .onErrorResume(BusyException.class, e -> ServerResponse.status(429)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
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
            .filter(existing -> !sameKnownIp(clientIp, existing))
            .next()
            .flatMap(other -> Mono.<Void>error(
                new IllegalArgumentException("该邮箱已提交过投稿，请等待处理或更换邮箱")));
    }

    private static boolean isKnownIp(String ip) {
        return ip != null && !ip.isBlank() && !"unknown".equalsIgnoreCase(ip);
    }

    private static boolean sameKnownIp(String clientIp, Submission existing) {
        return isKnownIp(clientIp) && existing.getSpec() != null
            && clientIp.equals(existing.getSpec().getIp());
    }

    private reactor.core.publisher.Flux<Submission> pendingByContact(String contact) {
        var listOptions = ListOptions.builder()
            .andQuery(equal("spec.contact", contact))
            .andQuery(equal("spec.status", "PENDING"))
            .build();
        return client.listAll(Submission.class, listOptions, Sort.unsorted());
    }

    /**
     * 15 秒超时恢复（HALO-262）：先按本次确定性 name 查库，已落库则返回成功而不误报 429；
     * 未落库则放回本次消费的验证码并明确提示可能已提交，避免重试报重复或码无效。
     */
    private Mono<Submission> recoverTimedOutSubmission(String submissionName, String contact,
        CodeEntry consumedEntry) {
        return client.fetch(Submission.class, submissionName)
            .flatMap(created -> {
                mailNotifier.notifyAsync(created).subscribe();
                return Mono.just(created);
            })
            .switchIfEmpty(Mono.defer(() -> restoreEmailCode(contact, consumedEntry)
                .then(Mono.error(new BusyException(
                    "请求繁忙，请稍后重试；若已收到投稿回执则无需重复提交")))));
    }

    /** 联系方式分段锁内的一次提交：验证码消费 → 查重 → 落库 → 落库后查重 → 通知。 */
    private Mono<Submission> submitLocked(SubmissionRequest body, String clientIp,
        String submissionName, java.util.concurrent.atomic.AtomicReference<CodeEntry> consumed) {
        return verifyEmailCode(body.contact(), body.emailCode())
            .doOnNext(consumed::set)
            .thenReturn(body)
            .flatMap(validated -> withContactClaim(validated.contact(), () ->
                ensureNotDuplicate(validated, clientIp).thenReturn(validated)
                    .flatMap(ignored -> client.create(toEntity(validated, clientIp, submissionName)))
                    // 查后建竞态兜底：落库后再查一次，按最早创建时间定唯一胜者（HALO-112/172/228）
                    .flatMap(created -> resolveConcurrentDuplicate(created, clientIp))))
            /* 邮件通知不能挡住访客提交：subscribe+emit 走 boundedElastic，这里只发起不等结果。
               失败已在 notifier 内部吞掉记日志，投稿照常入库。 */
            .flatMap(created -> {
                mailNotifier.notifyAsync(created).subscribe();
                return Mono.just(created);
            })
            .onErrorResume(error -> {
                // 验证码在本请求里刚被消费，但查重/落库失败：放回原码，用户可直接重试（HALO-093/310）
                return restoreEmailCode(body.contact(), consumed.get()).then(Mono.error(error));
            });
    }

    /**
     * 并发同邮箱投稿的落库后兜底：查后建不是原子的，跨实例并发可能双投。
     * 这里重查同 contact 的 PENDING，遵守同已知 IP 豁免口径后按 creationTimestamp（同刻按 name）
     * 取最早者为唯一胜者，其余由本次调用删除并报重复错误（HALO-112/172/228）。
     */
    private Mono<Submission> resolveConcurrentDuplicate(Submission created, String clientIp) {
        var name = created.getMetadata().getName();
        return pendingByContact(created.getSpec().getContact())
            .filter(existing -> !sameKnownIp(clientIp, existing))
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

    private static Submission toEntity(SubmissionRequest body, String ip, String name) {
        var submission = new Submission();
        var metadata = new Metadata();
        metadata.setName(name);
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

    /** 分段锁/claim 繁忙：统一映射 429，绝不掩盖成 500（HALO-228/262/312）。 */
    static class BusyException extends RuntimeException {
        BusyException(String message) {
            super(message);
        }
    }
}
