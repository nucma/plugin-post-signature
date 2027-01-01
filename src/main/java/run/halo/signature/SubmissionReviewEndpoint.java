package run.halo.signature;

import static org.springdoc.webflux.core.fn.SpringdocRouteBuilder.route;

import java.time.Instant;

import org.apache.commons.lang3.StringUtils;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import run.halo.app.core.extension.endpoint.CustomEndpoint;
import run.halo.app.extension.GroupVersion;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.infra.ExternalLinkProcessor;
import run.halo.app.plugin.ApiVersion;

/**
 * 邮件免登录审核：新投稿通知邮件里的「采纳 / 驳回」按钮落在这里。
 *
 * <p><strong>GET 只出确认页，POST 才执行</strong>。这不是洁癖：Outlook、企业邮件网关、
 * Defender 之类会把邮件里的每个链接都预取一遍。如果 GET 有副作用，一封新投稿通知发出去后
 * 稿件会被安全扫描器批量「审核」掉，事后只能看到一堆来源是机房 IP 的采纳记录。
 * 所以邮件按钮永远指向确认页，真正的写操作只在人点了页面按钮之后发生。</p>
 *
 * <p>鉴权完全靠令牌（见 {@link ReviewTokens}）：令牌在 URL 里、绑定单篇稿件、带有效期、
 * 用后即焚。没有登录态要求，因此这个端点由 anonymous 角色放行——见
 * {@code roleTemplate.yaml} 里 {@code plugins/review} 的 {@code get} + {@code create}。</p>
 *
 * <p>所有响应都带 {@code Referrer-Policy: no-referrer}：令牌在查询串里，跳去后台时
 * 一旦被 Referer 带出去，令牌就随浏览器历史散到第三方日志里了。</p>
 *
 * @since 0.0.9
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ApiVersion("api.plugin.halo.run/v1alpha1")
public class SubmissionReviewEndpoint implements CustomEndpoint {

    static final String BASE_PATH = "/plugins/PluginPostSignature/review";

    /** HTML 必须显式声明 UTF-8，否则部分邮件内置浏览器按 latin-1 渲染成乱码。 */
    static final MediaType HTML = MediaType.parseMediaType("text/html;charset=UTF-8");

    /** 驳回理由上限，与后台、MCP 保持一致。 */
    static final int REASON_MAX = 500;

    /** 驳回理由留空时的默认话术，避免通知邮件里「驳回理由」是空白。 */
    static final String DEFAULT_REJECT_REASON = "稿件暂不采用，感谢投稿。";

    private final ReactiveExtensionClient client;
    private final SubmissionAcceptService acceptService;
    private final SubmissionMailNotifier mailNotifier;
    private final ExternalLinkProcessor externalLinkProcessor;

    @Override
    public RouterFunction<ServerResponse> endpoint() {
        final var tag = "api.plugin.halo.run/v1alpha1/SubmissionReview";
        return route()
            .GET(BASE_PATH, this::confirmPage,
                builder -> builder.operationId("ReviewSubmissionPage")
                    .description("Render the no-login review page for a submission "
                        + "(public, token required). GET never changes state.")
                    .tag(tag))
            .POST(BASE_PATH, this::submitReview,
                builder -> builder.operationId("ReviewSubmission")
                    .description("Accept or reject a submission from the review page "
                        + "(public, token required). One-shot, GET-safe by design.")
                    .tag(tag))
            .build();
    }

    @Override
    public GroupVersion groupVersion() {
        return GroupVersion.parseAPIVersion("api.plugin.halo.run/v1alpha1");
    }

    // ---------- GET：只读确认页 ----------

    private Mono<ServerResponse> confirmPage(ServerRequest request) {
        return requireQuickReview(() -> doConfirmPage(request));
    }

    /** 上次批量作废旧审核令牌的时间，防止匿名请求反复触发全量扫描。 */
    private volatile long lastTokenPurgeAt = 0;

    /** 邮件快捷审核开关：关闭后已发出的审核链接一律拒绝并批量作废，重开也不复活旧链接（HALO-095）。 */
    private Mono<ServerResponse> requireQuickReview(java.util.function.Supplier<Mono<ServerResponse>> next) {
        Mono<SubmissionMailNotifier.SubmissionConfig> cfgMono = mailNotifier.submissionConfig();
        if (cfgMono == null) {
            return next.get();
        }
        return cfgMono
            .defaultIfEmpty(quickReviewClosedConfig())
            .flatMap(cfg -> cfg != null && cfg.isMailQuickReview()
                ? next.get()
                : purgeQuickReviewTokens()
                    .then(render(403, ReviewPages.result(false, "快捷审核已关闭",
                        "管理员已关闭邮件快捷审核，请到后台处理投稿。", consoleLink()))));
    }

    /** 关闭开关时把所有残留的审核令牌抹掉：之后即使重新打开开关，旧链接也不能再审核。 */
    private Mono<Void> purgeQuickReviewTokens() {
        long now = System.currentTimeMillis();
        if (now - lastTokenPurgeAt < java.time.Duration.ofMinutes(1).toMillis()) {
            return Mono.empty();
        }
        lastTokenPurgeAt = now;
        return client.listAll(Submission.class, new run.halo.app.extension.ListOptions(),
                org.springframework.data.domain.Sort.unsorted())
            .filter(ReviewTokens::hasToken)
            .flatMap(submission -> {
                ReviewTokens.clear(submission);
                return client.update(submission).onErrorResume(error -> Mono.empty());
            })
            .then()
            .onErrorResume(error -> {
                log.warn("批量作废快捷审核令牌失败: {}", error.toString());
                return Mono.empty();
            });
    }

    private static SubmissionMailNotifier.SubmissionConfig quickReviewClosedConfig() {
        var cfg = new SubmissionMailNotifier.SubmissionConfig();
        cfg.setMailQuickReview(false);
        return cfg;
    }

    private Mono<ServerResponse> doConfirmPage(ServerRequest request) {
        var name = request.queryParam("name").orElse("");
        var token = request.queryParam("token").orElse("");
        var hint = ReviewPages.Action.of(request.queryParam("action").orElse(null));
        return load(name)
            .flatMap(submission -> {
                var status = statusOf(submission);
                var verdict = ReviewTokens.verify(submission, token, Instant.now());
                if (verdict != ReviewTokens.Verdict.OK) {
                    if (!"PENDING".equals(status)) {
                        // 令牌已随处理被消费掉，但这篇确实处理过了：管理员点旧邮件里的
                        // 按钮时，要看到「已经处理过了」而不是「链接不可用」。
                        // 这条分支不渲染任何稿件内容——没有有效令牌的人只能知道状态。
                        return render(200, ReviewPages.result(true, "这篇投稿已经处理过了",
                            "当前状态是「" + ReviewPages.statusText(status)
                                + "」，不需要再审核。", consoleLink()));
                    }
                    return render(410, ReviewPages.result(false, "链接不可用",
                        verdictText(verdict), consoleLink()));
                }
                var pending = "PENDING".equals(status);
                var html = ReviewPages.confirm(submission, pending, hint, consoleLink(),
                    pending ? null : "这篇稿件已经处理过了，下面的信息仅供核对。", token.trim());
                return render(200, html);
            })
            .onErrorResume(SubmissionMissingException.class,
                error -> render(404, ReviewPages.result(false, "投稿不存在",
                    "这篇投稿可能已被删除。", consoleLink())));
    }

    // ---------- POST：执行 ----------

    private Mono<ServerResponse> submitReview(ServerRequest request) {
        return requireQuickReview(() -> doSubmitReview(request));
    }

    private Mono<ServerResponse> doSubmitReview(ServerRequest request) {
        var ip = ClientIpUtils.of(request);
        return request.formData()
            .defaultIfEmpty(new LinkedMultiValueMap<>())
            .flatMap(form -> {
                var action = ReviewPages.Action.of(firstValue(form, "action"));
                var reason = StringUtils.trimToNull(firstValue(form, "reason"));
                if (action == null) {
                    return render(400, ReviewPages.result(false, "请求无效",
                        "没有指定要执行的动作。", consoleLink()));
                }
                if (reason != null && reason.length() > REASON_MAX) {
                    return render(400, ReviewPages.result(false, "请求无效",
                        "驳回理由不能超过 " + REASON_MAX + " 字。", consoleLink()));
                }
                var name = firstValue(form, "name");
                var token = firstValue(form, "token");
                return load(name)
                    .flatMap(submission -> {
                        var status = statusOf(submission);
                        var verdict = ReviewTokens.verify(submission, token, Instant.now());
                        if (verdict != ReviewTokens.Verdict.OK) {
                            if (!"PENDING".equals(status)) {
                                return alreadyProcessed(status);
                            }
                            return render(410, ReviewPages.result(false, "链接不可用",
                                verdictText(verdict), consoleLink()));
                        }
                        if (!"PENDING".equals(status)) {
                            // 状态才是真正的一次性闸门：即便令牌没被清掉（清注解那一步失败），
                            // 已处理的稿件也不会被重复采纳或驳回。
                            return alreadyProcessed(status);
                        }
                        return action == ReviewPages.Action.ACCEPT
                            ? doAccept(submission, ip)
                            : doReject(submission, reason, ip);
                    })
                    .onErrorResume(SubmissionMissingException.class,
                        error -> render(404, ReviewPages.result(false, "投稿不存在",
                            "这篇投稿可能已被删除。", consoleLink())));
            });
    }

    private Mono<ServerResponse> doAccept(Submission submission, String ip) {
        var name = submission.getMetadata().getName();
        return acceptService.accept(name, ReviewTokens.OPERATOR)
            .flatMap(result -> client.fetch(Submission.class, name)
                .flatMap(latest -> {
                    ReviewTokens.clear(latest);
                    ReviewTokens.markReviewed(latest, "accept", ip, Instant.now());
                    return client.update(latest).thenReturn(result);
                })
                // 与后台按钮同一套行为：采纳后给投稿人发结果通知。少了这一步，
                // 「邮件审核」就成了唯一一条不给投稿人任何回音的审核路径。
                .flatMap(accepted -> mailNotifier
                    .notifyAcceptedAsync(submission, accepted.postName())
                    .thenReturn(accepted)))
            .flatMap(result -> render(200, ReviewPages.result(true, "已采纳",
                "已生成文章草稿，还需要到后台补封面、分类并发布。",
                externalLinkProcessor.processLink(
                    "/console/posts/editor?name=" + result.postName()))))
            .onErrorResume(IllegalArgumentException.class, error -> {
                log.warn("邮件快捷采纳失败: name={} reason={}", name, error.getMessage());
                return render(400, ReviewPages.result(false, "采纳失败",
                    StringUtils.defaultIfBlank(error.getMessage(), "稿件状态不允许采纳。"),
                    consoleLink()));
            })
            .onErrorResume(error -> {
                log.error("邮件快捷采纳异常: name={}", name, error);
                return render(500, ReviewPages.result(false, "采纳失败",
                    "服务端处理出错，请到后台重试。", consoleLink()));
            });
    }

    private Mono<ServerResponse> doReject(Submission submission, String reason, String ip) {
        var name = submission.getMetadata().getName();
        return Mono.just(submission)
            .flatMap(current -> {
                current.getSpec().setStatus("REJECTED");
                ReviewTokens.clear(current);
                ReviewTokens.markReviewed(current, "reject", ip, Instant.now());
                return client.update(current);
            })
            .flatMap(updated -> mailNotifier
                .notifyRejectedAsync(updated, StringUtils.defaultIfBlank(reason,
                    DEFAULT_REJECT_REASON))
                .thenReturn(updated))
            .flatMap(updated -> render(200, ReviewPages.result(true, "已驳回",
                "已把驳回理由邮件通知投稿人。", consoleLink())))
            .onErrorResume(error -> {
                log.error("邮件快捷驳回异常: name={}", name, error);
                return render(500, ReviewPages.result(false, "驳回失败",
                    "服务端处理出错，请到后台重试。", consoleLink()));
            });
    }

    // ---------- 公共 ----------

    /**
     * 按名称取稿件。取不到抛 {@link SubmissionMissingException}，由调用方转成 404 页面。
     *
     * <p>名称留空时同样落到 404：审核链接被截断时不该看到 500。</p>
     */
    private Mono<Submission> load(String name) {
        if (StringUtils.isBlank(name)) {
            return Mono.error(new SubmissionMissingException());
        }
        return client.fetch(Submission.class, name.trim())
            .switchIfEmpty(Mono.error(new SubmissionMissingException()));
    }

    private static String firstValue(MultiValueMap<String, String> form, String key) {
        var value = form.getFirst(key);
        return value == null ? null : value.trim();
    }

    private static String statusOf(Submission submission) {
        return submission.getSpec() == null ? null : submission.getSpec().getStatus();
    }

    /** 已处理过的稿件统一走这里：告诉操作人「不用再审了」，不重复执行任何动作。 */
    private Mono<ServerResponse> alreadyProcessed(String status) {
        return render(409, ReviewPages.result(false, "已经处理过了",
            "这篇稿件当前状态是「" + ReviewPages.statusText(status) + "」，不需要再审核。",
            consoleLink()));
    }

    private static String verdictText(ReviewTokens.Verdict verdict) {
        return switch (verdict) {
            case MISSING -> "这个审核链接已经失效——它可能已经被使用过，"
                + "或者稿件重新发信后换了新链接。请到后台处理。";
            case MISMATCH -> "审核链接无效，请确认完整复制了邮件里的地址。";
            case EXPIRED -> "审核链接已过期。请到后台处理，或重新触发一次通知邮件。";
            case LEGACY -> "这是升级前的旧版审核链接，已随令牌哈希迁移失效。"
                + "请到后台「投稿管理」重新发送新投稿通知，使用新链接审核，或直接在后台处理。";
            case OK -> "";
        };
    }

    private String consoleLink() {
        return externalLinkProcessor.processLink("/console/plugins/PluginPostSignature");
    }

    /**
     * 输出 HTML。安全头固定四件套：禁缓存、禁 Referer、禁索引、禁嗅探。
     *
     * <p>禁索引尤其重要：审核链接里带令牌，一旦被搜索引擎收录，等于把审核权公开。</p>
     */
    private static Mono<ServerResponse> render(int status, String html) {
        return ServerResponse.status(status)
            .contentType(HTML)
            .header("Cache-Control", "no-store, max-age=0")
            .header("Referrer-Policy", "no-referrer")
            .header("X-Robots-Tag", "noindex, nofollow, noarchive")
            .header("X-Content-Type-Options", "nosniff")
            .bodyValue(html);
    }

    /** 稿件不存在时用它中断到 404 页面，而不是抛 500。 */
    static class SubmissionMissingException extends RuntimeException {
        SubmissionMissingException() {
            super("submission missing");
        }
    }
}
