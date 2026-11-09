package run.halo.signature;

import static org.springdoc.webflux.core.fn.SpringdocRouteBuilder.route;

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
 * </ul>
 *
 * <p>列表与详情走 CRD 标准 CRUD（{@code GET /submissions}），状态更新走
 * {@code PUT /submissions/{name}}——都由 Halo 按扩展自动暴露，这里只补
 * 「驳回」这种带副作用的动作。拒绝匿名：CRD 域不在 anonymous 聚合内，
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

    @Override
    public RouterFunction<ServerResponse> endpoint() {
        final var tag = "signature.plugin.halo.run/v1alpha1/SubmissionAdmin";
        return route()
            .POST("/submissions/{name}/reject", this::rejectSubmission,
                builder -> builder.operationId("RejectSubmission")
                    .description("Reject a submission and notify the author by email (admin)")
                    .tag(tag))
            .build();
    }

    @Override
    public GroupVersion groupVersion() {
        return GroupVersion.parseAPIVersion("signature.plugin.halo.run/v1alpha1");
    }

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
                        .flatMap(updated -> mailNotifier
                            .notifyRejectedAsync(updated, body == null ? null : body.reason())
                            .thenReturn(updated));
                }))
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

    /** 驳回请求体。 */
    public record RejectRequest(String reason) {}

    public record RejectResponse(String name, String status) {}

    /** 错误响应。 */
    public record ErrorResponse(String message) {}
}
