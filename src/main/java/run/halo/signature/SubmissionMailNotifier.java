package run.halo.signature;

import java.util.Map;

import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import run.halo.app.core.extension.notification.Reason;
import run.halo.app.infra.ExternalLinkProcessor;
import run.halo.app.notification.NotificationReasonEmitter;
import run.halo.app.notification.ReasonPayload;
import run.halo.app.notification.UserIdentity;

/**
 * 投稿邮件通知：把新投稿以邮件投递到站点收稿邮箱 {@code support@nucma.cn}。
 *
 * <p>邮件走 Halo 通知中心（与成员插件同一套机制），发信依赖站点已配置的邮件通知器。
 * 投递失败只记日志、不影响投稿入库——避免 SMTP 抖动丢稿。</p>
 *
 * @since 0.0.3
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SubmissionMailNotifier {

    /** 收稿邮箱；投稿通知统一发到这里。 */
    static final String RECEIVE_EMAIL = "support@nucma.cn";

    /** ReasonType 名称，与 extensions/notification.yaml 里声明的保持一致。 */
    static final String SUBMISSION_REASON = "submission-new";

    /** 驳回通知 ReasonType 名称。 */
    static final String SUBMISSION_REJECTED_REASON = "submission-rejected";

    private final NotificationReasonEmitter notificationReasonEmitter;
    private final ExternalLinkProcessor externalLinkProcessor;

    /**
     * 异步投递投稿通知，永不抛错（失败仅记日志）。
     */
    public Mono<Void> notifyAsync(Submission submission) {
        return Mono.fromRunnable(() -> publish(submission))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .then()
            .onErrorResume(error -> {
                log.warn("投稿邮件通知投递失败（不影响投稿入库）: {}", error.getMessage());
                return Mono.empty();
            });
    }

    /**
     * 异步投递驳回通知给投稿人（发到其填写的邮箱），永不抛错。
     */
    public Mono<Void> notifyRejectedAsync(Submission submission, String reason) {
        return Mono.fromRunnable(() -> publishRejected(submission, reason))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .then()
            .onErrorResume(error -> {
                log.warn("投稿驳回邮件通知投递失败: {}", error.getMessage());
                return Mono.empty();
            });
    }

    private void publish(Submission submission) {
        var spec = submission.getSpec();
        var subject = Reason.Subject.builder()
            .apiVersion(submission.getApiVersion())
            .kind(submission.getKind())
            .name(submission.getMetadata().getName())
            .title(spec == null ? "新投稿" : spec.getTitle())
            .build();

        var attributes = Map.<String, Object>of(
            "title", spec == null ? "" : spec.getTitle(),
            "author", spec == null || spec.getAuthor() == null ? "" : spec.getAuthor(),
            "contact", spec == null || spec.getContact() == null ? "" : spec.getContact(),
            "content", spec == null ? "" : spec.getContent(),
            "manageUrl", externalLinkProcessor.processLink("/console/plugins/PluginPostSignature")
        );

        notificationReasonEmitter.emit(SUBMISSION_REASON, builder -> builder
            .author(UserIdentity.anonymousWithEmail(RECEIVE_EMAIL))
            .subject(subject)
            .attributes(attributes)
        ).block();
    }

    private void publishRejected(Submission submission, String reason) {
        var spec = submission.getSpec();
        var title = spec == null ? "" : spec.getTitle();
        var subject = Reason.Subject.builder()
            .apiVersion(submission.getApiVersion())
            .kind(submission.getKind())
            .name(submission.getMetadata().getName())
            .title("投稿结果通知：" + title)
            .build();

        var attributes = Map.<String, Object>of(
            "title", title,
            "reason", reason == null ? "" : reason
        );

        // 发到投稿人填写的邮箱；若为空则退回收稿邮箱，避免通知丢失。
        var targetEmail = spec == null || spec.getContact() == null || spec.getContact().isBlank()
            ? RECEIVE_EMAIL : spec.getContact();

        notificationReasonEmitter.emit(SUBMISSION_REJECTED_REASON, builder -> builder
            .author(UserIdentity.anonymousWithEmail(targetEmail))
            .subject(subject)
            .attributes(attributes)
        ).block();
    }
}
