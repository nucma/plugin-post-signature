package run.halo.signature;

import static org.springdoc.webflux.core.fn.SpringdocRouteBuilder.route;
import static run.halo.app.extension.index.query.Queries.equal;

import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.ratelimiter.RateLimiterRegistry;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import io.github.resilience4j.reactor.ratelimiter.operator.RateLimiterOperator;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.commons.lang3.StringUtils;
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
 *   <li>{@code POST /plugins/PluginPostSignature/submissions} 提交一篇投稿；</li>
 *   <li>{@code GET /plugins/PluginPostSignature/submissions} 查询投稿列表（后台管理用）。</li>
 * </ul>
 *
 * <p>提交成功后通过 {@link SubmissionMailNotifier} 把邮件通知投递到站点收稿邮箱
 * {@code support@nucma.cn}。邮件投递失败不影响投稿入库——只记录日志，避免因为
 * SMTP 抖动丢掉访客稿件。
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

    static final int TITLE_MAX = 120;
    static final int CONTENT_MAX = 20000;
    static final int CONTACT_MAX = 200;
    static final int AUTHOR_MAX = 80;

    private final ReactiveExtensionClient client;
    private final SubmissionMailNotifier mailNotifier;
    private final RateLimiterRegistry rateLimiterRegistry;

    @Override
    public RouterFunction<ServerResponse> endpoint() {
        final var tag = "api.plugin.halo.run/v1alpha1/SubmissionPublic";
        return route()
            .POST("/plugins/PluginPostSignature/submissions", this::createSubmission,
                builder -> builder.operationId("CreateSubmission")
                    .description("Submit an article (public, no auth)")
                    .tag(tag))
            .GET("/plugins/PluginPostSignature/submissions", this::listSubmissions,
                builder -> builder.operationId("ListSubmissions")
                    .description("List submitted articles (admin)")
                    .tag(tag))
            .POST("/plugins/PluginPostSignature/submissions/{name}/reject", this::rejectSubmission,
                builder -> builder.operationId("RejectSubmission")
                    .description("Reject a submission and notify the author by email (admin)")
                    .tag(tag))
            .build();
    }

    @Override
    public GroupVersion groupVersion() {
        return GroupVersion.parseAPIVersion("api.plugin.halo.run/v1alpha1");
    }

    private Mono<ServerResponse> createSubmission(ServerRequest request) {
        var limiter = rateLimiterRegistry.rateLimiter(
            "submission-" + ipOf(request), SUBMIT_RATE_LIMITER_CONFIG);
        return request.bodyToMono(SubmissionRequest.class)
            .flatMap(this::validate)
            .flatMap(body -> ensureNotDuplicate(body).thenReturn(body))
            .flatMap(body -> client.create(toEntity(body, ipOf(request))))
            /* 邮件通知不能挡住访客提交：subscribe+emit 走 boundedElastic，这里只发起不等结果。
               失败已在 notifier 内部吞掉记日志，投稿照常入库。 */
            .flatMap(created -> {
                mailNotifier.notifyAsync(created).subscribe();
                return Mono.just(created);
            })
            .map(SubmissionPublicEndpoint::toView)
            .flatMap(view -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(view))
            .transformDeferred(RateLimiterOperator.of(limiter))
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

    /**
     * 同一邮箱已有待处理（PENDING）投稿时拒绝，防止用同一邮箱反复刷稿。
     */
    private Mono<Void> ensureNotDuplicate(SubmissionRequest body) {
        var listOptions = ListOptions.builder()
            .andQuery(equal("spec.contact", body.contact()))
            .andQuery(equal("spec.status", "PENDING"))
            .build();
        return client.listAll(Submission.class, listOptions, null)
            .collectList()
            .flatMap(existing -> existing.isEmpty()
                ? Mono.empty()
                : Mono.error(new IllegalArgumentException("该邮箱已提交过投稿，请等待处理或更换邮箱")));
    }

    private Mono<ServerResponse> listSubmissions(ServerRequest request) {
        var listOptions = ListOptions.builder()
            .andQuery(equal("spec.status", "PENDING"))
            .build();
        return client.listAll(Submission.class, listOptions, null)
            .collectList()
            .map(list -> list.stream()
                .sorted(Comparator.comparing(
                    (Submission s) -> s.getMetadata().getCreationTimestamp() == null
                        ? Instant.EPOCH : s.getMetadata().getCreationTimestamp())
                    .reversed())
                .map(SubmissionPublicEndpoint::toView)
                .toList())
            .flatMap(items -> ServerResponse.ok().bodyValue(items))
            .onErrorResume(error -> {
                log.error("查询投稿失败", error);
                return ServerResponse.status(500)
                    .bodyValue(new ErrorResponse("查询投稿失败，请稍后重试"));
            });
    }

    private static final java.util.regex.Pattern EMAIL_PATTERN =
        java.util.regex.Pattern.compile("^[^\\s@]+@[^\\s@]+\\.[^\\s@]+$");

    /**
     * 驳回投稿：状态置 REJECTED，并给投稿人填写的邮箱发驳回通知。
     */
    private Mono<ServerResponse> rejectSubmission(ServerRequest request) {
        var name = request.pathVariable("name");
        return request.bodyToMono(RejectRequest.class)
            .defaultIfEmpty(new RejectRequest(null))
            .flatMap(body -> client.fetch(Submission.class, name)
                .switchIfEmpty(Mono.error(new IllegalArgumentException("投稿不存在或已被删除")))
                .flatMap(submission -> {
                    var spec = submission.getSpec();
                    if (spec == null) {
                        return Mono.error(new IllegalArgumentException("投稿数据异常"));
                    }
                    spec.setStatus("REJECTED");
                    return client.update(submission)
                        .flatMap(updated -> {
                            // 同上：通知后台发，后台点「驳回」不用等 SMTP
                            mailNotifier.notifyRejectedAsync(updated,
                                body == null ? null : body.reason()).subscribe();
                            return Mono.just(updated);
                        });
                }))
            .map(SubmissionPublicEndpoint::toView)
            .flatMap(view -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(view))
            .onErrorResume(IllegalArgumentException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(error -> {
                log.error("驳回投稿失败", error);
                return ServerResponse.status(500)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("驳回失败，请稍后重试"));
            });
    }

    /** 驳回请求体。 */
    public record RejectRequest(String reason) {}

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
        return Mono.just(new SubmissionRequest(title, content, contact, author));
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
        spec.setSource("website");
        spec.setStatus("PENDING");
        spec.setIp(ip);
        submission.setSpec(spec);
        return submission;
    }

    private static String ipOf(ServerRequest request) {
        var ip = request.remoteAddress()
            .map(addr -> addr.getAddress() == null ? null : addr.getAddress().getHostAddress())
            .orElse("");
        return StringUtils.defaultIfBlank(ip, "unknown");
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
            s.getMetadata().getCreationTimestamp() == null
                ? null : s.getMetadata().getCreationTimestamp().toString()
        );
    }

    /** 提交请求体。 */
    public record SubmissionRequest(String title, String content, String contact,
        String author) {}

    /** 公开视图：不回显 IP，避免泄露访客信息。 */
    public record SubmissionView(String name, String title, String content, String contact,
        String author, String source, String status, String creationTime) {}

    /** 错误响应。 */
    public record ErrorResponse(String message) {}
}
