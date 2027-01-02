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
 *   <li>{@code POST /submissions/{name}/done} 标记已处理并邮件通知投稿人。</li>
 *   <li>{@code POST /submissions/{name}/pending} 恢复为待处理，不发通知。</li>
 * </ul>
 *
 * <p>列表与详情走 CRD 标准 CRUD（{@code GET /submissions}）；状态变更一律走上面四个
 * 动作端点——直接 PUT 扩展资源不会触发任何服务端副作用（邮件发不出去）。
 * 拒绝匿名：CRD 域不在 anonymous 聚合内，只有绑定了投稿管理角色的用户可调。</p>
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
            .POST("/submissions/{name}/done", this::doneSubmission,
                builder -> builder.operationId("DoneSubmission")
                    .description("Mark a submission as handled and notify the author (admin)")
                    .tag(tag))
            .POST("/submissions/{name}/pending", this::pendingSubmission,
                builder -> builder.operationId("ReopenSubmission")
                    .description("Move a submission back to pending without notifying (admin)")
                    .tag(tag))
            .POST("/submissions/{name}/resend-review", this::resendReview,
                builder -> builder.operationId("ResendReviewMail")
                    .description("Resend the new-submission notification so a fresh review link "
                        + "is issued (admin, HALO-168)")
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
                        // reject 口径（HALO-163）：租约内的 APPROVING 一律拒绝，防止绕过采纳锁；
                        // 租约过期的 APPROVING 允许驳回并清除残留租约注解。
                        if ("APPROVING".equals(spec.getStatus())) {
                            if (!SubmissionAcceptService.isApprovingLeaseExpired(submission)) {
                                return Mono.error(new IllegalArgumentException(
                                    "该投稿正在被采纳处理中，请稍后再试"));
                            }
                            SubmissionAcceptService.clearApprovingLease(submission);
                        } else if (!"PENDING".equals(spec.getStatus())) {
                            return Mono.error(new IllegalArgumentException(
                                "仅待处理（PENDING）的投稿可以驳回，当前状态："
                                    + (spec.getStatus() == null ? "未知" : spec.getStatus())));
                        }
                        spec.setStatus("REJECTED");
                        // 状态变更统一作废邮件快捷审核令牌
                        ReviewTokens.clear(submission);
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

    /**
     * 收纳投稿：状态置 DONE，并给投稿人发「已收纳」通知。
     *
     * <p>已驳回的稿件不允许再收纳（状态翻转会重复发信）；已经是 DONE 的幂等返回，不重复发信。</p>
     */
    private Mono<ServerResponse> doneSubmission(ServerRequest request) {
        var name = request.pathVariable("name");
        return client.fetch(Submission.class, name)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("投稿不存在或已被删除")))
            .flatMap(submission -> {
                var spec = submission.getSpec();
                if (spec == null) {
                    return Mono.error(new IllegalArgumentException("投稿数据异常"));
                }
                if ("APPROVING".equals(spec.getStatus())) {
                    if (!SubmissionAcceptService.isApprovingLeaseExpired(submission)) {
                        return Mono.error(new IllegalArgumentException(
                            "该投稿正在被采纳处理中，请稍后再试"));
                    }
                    // 过期放行后清除租约注解，避免残留 claim 影响后续操作（HALO-163）
                    SubmissionAcceptService.clearApprovingLease(submission);
                }
                if ("REJECTED".equals(spec.getStatus())) {
                    return Mono.error(new IllegalArgumentException(
                        "已驳回的投稿不能标记为已处理，请先恢复为待处理"));
                }
                if ("DONE".equals(spec.getStatus())) {
                    return Mono.just(submission);
                }
                spec.setStatus("DONE");
                ReviewTokens.clear(submission);
                return client.update(submission)
                    .flatMap(updated -> mailNotifier.notifyDoneAsync(updated)
                        .thenReturn(updated));
            })
            .flatMap(updated -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new RejectResponse(name, "DONE")))
            .onErrorResume(IllegalArgumentException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(error -> {
                log.error("标记投稿已处理失败", error);
                return ServerResponse.status(500)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("操作失败，请稍后重试"));
            });
    }

    /**
     * 恢复为待处理：状态置回 PENDING，不发通知（管理员误点的撤销动作）。
     */
    private Mono<ServerResponse> pendingSubmission(ServerRequest request) {
        var name = request.pathVariable("name");
        return client.fetch(Submission.class, name)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("投稿不存在或已被删除")))
            .flatMap(submission -> {
                var spec = submission.getSpec();
                if (spec == null) {
                    return Mono.error(new IllegalArgumentException("投稿数据异常"));
                }
                if ("APPROVING".equals(spec.getStatus())) {
                    if (!SubmissionAcceptService.isApprovingLeaseExpired(submission)) {
                        return Mono.error(new IllegalArgumentException(
                            "该投稿正在被采纳处理中，请稍后再试"));
                    }
                    SubmissionAcceptService.clearApprovingLease(submission);
                }
                spec.setStatus("PENDING");
                // 恢复待处理时旧审核令牌作废：必须重新发信签发新令牌才能再用邮件审核
                ReviewTokens.clear(submission);
                return client.update(submission);
            })
            .flatMap(updated -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new RejectResponse(name, "PENDING")))
            .onErrorResume(IllegalArgumentException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(error -> {
                log.error("恢复投稿为待处理失败", error);
                return ServerResponse.status(500)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("操作失败，请稍后重试"));
            });
    }

    /**
     * 重发新投稿通知邮件（HALO-168）：给升级前旧明文链接失效、或原通知邮件丢失的投稿
     * 重新签发一次快捷审核链接，使「后台重新发送」指引有真实入口。
     */
    private Mono<ServerResponse> resendReview(ServerRequest request) {
        var name = request.pathVariable("name");
        return client.fetch(Submission.class, name)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("投稿不存在或已被删除")))
            .flatMap(submission -> {
                if (!"PENDING".equals(submission.getSpec() == null
                    ? null : submission.getSpec().getStatus())) {
                    return Mono.error(new IllegalArgumentException(
                        "仅待处理（PENDING）的投稿可以重发审核邮件"));
                }
                // 失败原因分开返回：开关关闭 / 未配置邮箱 / 派发失败不混为一谈（HALO-168/307）
                return mailNotifier.submissionConfig()
                    .flatMap(cfg -> cfg != null && cfg.isMailQuickReview()
                        ? Mono.<Void>empty()
                        : Mono.error(new IllegalArgumentException(
                            "邮件快捷审核开关已关闭，本次未签发新的审核链接，请到后台直接处理")))
                    .then(mailNotifier.currentQuickReviewEpoch())
                    .flatMap(epoch -> epoch <= 0
                        ? Mono.<Integer>error(new IllegalArgumentException(
                            "审核令牌纪元不可用，暂不能签发新审核链接，请检查插件设置与配置存储"))
                        : Mono.just(epoch))
                    .then(mailNotifier.staffEmails())
                    .flatMap(emails -> emails.isEmpty()
                        ? Mono.<String>error(new IllegalArgumentException(
                            "未配置收稿邮箱 / 管理员抄送邮箱，无法发送审核邮件"))
                        : mailNotifier.resendNewNotification(submission)
                            .flatMap(dispatched -> dispatched
                                ? Mono.just(name)
                                : Mono.<String>error(new IllegalArgumentException(
                                    "审核邮件派发或审核令牌落库失败，请检查通知器配置并查看插件日志"))));
            })
            .flatMap(ignored -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new java.util.LinkedHashMap<String, Object>(
                    java.util.Map.of("name", name, "resent", true))))
            .onErrorResume(IllegalArgumentException.class, e -> ServerResponse.badRequest()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ErrorResponse(e.getMessage())))
            .onErrorResume(error -> {
                log.error("重发审核邮件失败", error);
                return ServerResponse.status(500)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(new ErrorResponse("重发失败，请稍后重试"));
            });
    }

    /** 驳回请求体。 */
    public record RejectRequest(String reason) {}

    public record RejectResponse(String name, String status) {}

    public record AcceptResponse(String name, String postName, String status) {}

    /** 错误响应。 */
    public record ErrorResponse(String message) {}
}
