package run.halo.signature;

import static org.springdoc.webflux.core.fn.SpringdocRouteBuilder.route;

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
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.plugin.ApiVersion;

/**
 * 投稿管理 API：CRD 域（{@code signature.plugin.halo.run/v1alpha1}），
 * 供后台「投稿管理」UI 调用，需登录。
 *
 * <ul>
 *   <li>{@code POST /submissions/{name}/reject} 驳回一篇投稿并邮件通知投稿人。</li>
 *   <li>{@code POST /submissions/{name}/accept} 采纳投稿：生成文章草稿并回填关联。</li>
 * </ul>
 *
 * <p>列表与详情走 CRD 标准 CRUD（{@code GET /submissions}），状态更新走
 * {@code PUT /submissions/{name}}——都由 Halo 按扩展自动暴露，这里只补
 * 「驳回 / 采纳」这类带副作用的动作。拒绝匿名：CRD 域不在 anonymous 聚合内，
 * 只有绑定了投稿管理角色的用户可调。</p>
 *
 * <p>不放在 {@link SubmissionPublicEndpoint}（api.plugin.halo.run 公开端点）——
 * 公开端点是匿名可达的，管理动作混进去只能靠 RBAC 挡，多一分暴露面就多一分风险。</p>
 *
 * @since 0.0.3
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ApiVersion("signature.plugin.halo.run/v1alpha1")
public class SubmissionAdminEndpoint implements CustomEndpoint {

    private final ReactiveExtensionClient client;
    private final SubmissionMailNotifier mailNotifier;
    private final SubmissionAcceptService acceptService;

    @Override
    public RouterFunction<ServerResponse> endpoint() {
        final var tag = "signature.plugin.halo.run/v1alpha1/SubmissionAdmin";
        return route()
            .POST("/submissions/{name}/reject", this::rejectSubmission,
                builder -> builder.operationId("RejectSubmission")
                    .description("Reject a submission and notify the author by email (admin)")
                    .tag(tag))
            .POST("/submissions/{name}/accept", this::acceptSubmission,
                builder -> builder.operationId("AcceptSubmission")
                    .description("Accept a submission and create a draft post (admin)")
                    .tag(tag))
            .build();
    }

    @Override
    public GroupVersion groupVersion() {
        return GroupVersion.parseAPIVersion("signature.plugin.halo.run/v1alpha1");
    }

    /** 驳回理由长度上限（会进邮件正文，防超长滥用）。 */
    static final int REJECT_REASON_MAX = 500;

    /**
     * 驳回投稿：状态置 REJECTED，并给投稿人填写的邮箱发驳回通知。
     *
     * <p>仅允许驳回 PENDING 状态的投稿——对已采纳/已驳回的稿件重复驳回会
     * 翻掉既有状态并重复发信，一律拒绝。</p>
     */
    private Mono<ServerResponse> rejectSubmission(ServerRequest request) {
        var name = request.pathVariable("name");
        return request.bodyToMono(RejectRequest.class)
            .defaultIfEmpty(new RejectRequest(null))
            .flatMap(body -> {
                var reason = StringUtils.trimToNull(body == null ? null : body.reason());
                if (reason != null && reason.length() > REJECT_REASON_MAX) {
                    return Mono.error(new IllegalArgumentException(
                        "驳回理由不能超过 " + REJECT_REASON_MAX + " 字"));
                }
                return client.fetch(Submission.class, name)
                    .switchIfEmpty(Mono.error(new IllegalArgumentException("投稿不存在或已被删除")))
                    .flatMap(submission -> {
                        var spec = submission.getSpec();
                        if (spec == null) {
                            return Mono.error(new IllegalArgumentException("投稿数据异常"));
                        }
                        if (!"PENDING".equals(spec.getStatus())) {
                            return Mono.error(new IllegalArgumentException(
                                "仅待处理（PENDING）的投稿可以驳回，当前状态："
                                    + (spec.getStatus() == null ? "未知" : spec.getStatus())));
                        }
                        spec.setStatus("REJECTED");
                        return client.update(submission)
                            .flatMap(updated -> mailNotifier
                                .notifyRejectedAsync(updated, reason)
                                .thenReturn(updated));
                    });
            })
            .flatMap(updated -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new RejectResponse(name, "REJECTED")))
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

    /**
     * 采纳投稿：生成文章草稿，回填 spec.postName，并给投稿人发采纳通知。
     */
    private Mono<ServerResponse> acceptSubmission(ServerRequest request) {
        var name = request.pathVariable("name");
        var operator = request.principal()
            .map(java.security.Principal::getName)
            .map(principalName -> principalName.isBlank() ? "admin" : principalName)
            .defaultIfEmpty("admin");
        return operator.flatMap(op -> acceptService.accept(name, op))
            .flatMap(result -> {
                // acceptService.accept 返回后 submission 状态已更新，需要重取以拿最新联系方式。
                return client.fetch(Submission.class, name)
                    .flatMap(latest -> mailNotifier.notifyAcceptedAsync(latest, result.postName()))
                    .thenReturn(result);
            })
            .flatMap(result -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new AcceptResponse(result.submissionName(), result.postName(),
                    "APPROVED")))
            .onErrorResume(IllegalArgumentException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(error -> {
                log.error("采纳投稿失败", error);
                return ServerResponse.status(500)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("采纳失败，请稍后重试"));
            });
    }

    /** 驳回请求体。 */
    public record RejectRequest(String reason) {}

    public record RejectResponse(String name, String status) {}

    public record AcceptResponse(String name, String postName, String status) {}

    /** 错误响应。 */
    public record ErrorResponse(String message) {}
}
