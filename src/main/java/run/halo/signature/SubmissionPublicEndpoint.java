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
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.commons.lang3.StringUtils;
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
    private static final SecureRandom CODE_RANDOM = new SecureRandom();
    private final Map<String, CodeEntry> emailCodes = new ConcurrentHashMap<>();

    private record CodeEntry(String code, long expiresAt, long issuedAt) {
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
     * <p>投稿页据此显隐「邮箱投稿」卡片与在线表单。设置读不到时按两者都开启返回——
     * 宁可多显示一张卡，也不能让投稿页因为配置异常变成空白页。</p>
     */
    private Mono<ServerResponse> getSubmitChannels(ServerRequest request) {
        return mailNotifier.submissionConfig()
            .map(cfg -> new SubmitChannels(cfg.isSubmitByEmail(), cfg.isSubmitByWeb()))
            // 配置不可读时 web 按关闭返回（fail-closed）
            .defaultIfEmpty(new SubmitChannels(true, false))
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
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                var raw = body.get("email");
                var email = raw == null ? "" : raw.toString().trim().toLowerCase(java.util.Locale.ROOT);
                if (email.length() > CONTACT_MAX || !EMAIL_PATTERN.matcher(email).matches()) {
                    return Mono.error(new IllegalArgumentException("请填写正确的邮箱地址"));
                }
                long now = System.currentTimeMillis();
                var existing = emailCodes.get(email);
                if (existing != null && now - existing.issuedAt() < CODE_RESEND_COOLDOWN_MS) {
                    return ServerResponse.status(429)
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(new ErrorResponse("验证码已发送，请稍后再试"));
                }
                var code = String.format(java.util.Locale.ROOT, "%06d", CODE_RANDOM.nextInt(1_000_000));
                emailCodes.put(email, new CodeEntry(code, now + CODE_TTL_MS, now));
                return mailNotifier.sendVerifyCode(email, code)
                    .flatMap(ignored -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(Map.of("sent", true)))
                    .onErrorResume(error -> {
                        emailCodes.remove(email, existing);
                        return Mono.error(error);
                    });
            })
            .transformDeferred(RateLimiterOperator.of(ipLimiter))
            .onErrorResume(RequestNotPermitted.class, e -> ServerResponse.status(429)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse("验证码请求过于频繁，请稍后再试")))
            .onErrorResume(IllegalArgumentException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(error -> {
                log.error("发送投稿验证码失败", error);
                return ServerResponse.status(500)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("验证码发送失败，请稍后重试"));
            });
    }

    /** 校验并一次性消费邮箱验证码。 */
    private void verifyEmailCode(String email, String presented) {
        if (StringUtils.isBlank(presented)) {
            throw new IllegalArgumentException("请先获取并填写邮箱验证码");
        }
        String normalized = email.trim().toLowerCase(java.util.Locale.ROOT);
        var entry = emailCodes.get(normalized);
        if (entry == null || System.currentTimeMillis() > entry.expiresAt()) {
            emailCodes.remove(normalized);
            throw new IllegalArgumentException("验证码已过期，请重新获取");
        }
        if (!MessageDigest.isEqual(entry.code().getBytes(java.nio.charset.StandardCharsets.UTF_8),
            presented.trim().getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
            throw new IllegalArgumentException("邮箱验证码不正确");
        }
        emailCodes.remove(normalized, entry);
    }

    private Mono<ServerResponse> createSubmission(ServerRequest request) {
        var clientIp = clientIp(request);
        var limiter = limiterFor("submission-ip-" + clientIp, SUBMIT_RATE_LIMITER_CONFIG);
        var globalLimiter = rateLimiterRegistry.rateLimiter("submission-global",
            GLOBAL_RATE_LIMITER_CONFIG);
        return request.bodyToMono(SubmissionRequest.class)
            .flatMap(this::ensureWebSubmissionOpen)
            .flatMap(this::validate)
            .flatMap(body -> {
                verifyEmailCode(body.contact(), body.emailCode());
                return Mono.just(body);
            })
            .flatMap(body -> ensureNotDuplicate(body, clientIp).thenReturn(body))
            .flatMap(body -> client.create(toEntity(body, clientIp)))
            /* 邮件通知不能挡住访客提交：subscribe+emit 走 boundedElastic，这里只发起不等结果。
               失败已在 notifier 内部吞掉记日志，投稿照常入库。 */
            .flatMap(created -> {
                mailNotifier.notifyAsync(created).subscribe();
                return Mono.just(created);
            })
            .map(SubmissionPublicEndpoint::toView)
            .flatMap(view -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(view))
            .transformDeferred(RateLimiterOperator.of(globalLimiter))
            /* 顺序不能反：外层先执行，IP 限流必须先于全站限流扣配额——
               否则单个 IP 每次被 IP 限流拒绝前也会先消耗一个全站配额，60 次请求就能把全站打满。 */
            .transformDeferred(RateLimiterOperator.of(limiter))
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
        var listOptions = ListOptions.builder()
            .andQuery(equal("spec.contact", body.contact()))
            .andQuery(equal("spec.status", "PENDING"))
            .build();
        return client.listAll(Submission.class, listOptions, Sort.unsorted())
            .filter(existing -> !clientIp.equals(existing.getSpec() == null ? "" : existing.getSpec().getIp()))
            .next()
            .flatMap(other -> Mono.<Void>error(
                new IllegalArgumentException("该邮箱已提交过投稿，请等待处理或更换邮箱")));
    }

    private static final java.util.regex.Pattern EMAIL_PATTERN =
        java.util.regex.Pattern.compile("^[^\\s@]+@[^\\s@]+\\.[^\\s@]+$");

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
        var contact = StringUtils.trimToNull(body.contact());
        if (contact != null && contact.length() > CONTACT_MAX) {
            return Mono.error(new IllegalArgumentException("联系方式过长"));
        }
        // 联系方式已改为邮箱：必填且须符合邮箱格式（后台驳回、联系都依赖它）。
        if (contact == null || !EMAIL_PATTERN.matcher(contact).matches()) {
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
