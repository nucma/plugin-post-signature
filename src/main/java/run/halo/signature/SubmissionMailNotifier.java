package run.halo.signature;

import java.time.Duration;
import java.util.Map;

import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import run.halo.app.core.extension.notification.Reason;
import run.halo.app.core.extension.notification.Subscription;
import run.halo.app.infra.ExternalLinkProcessor;
import run.halo.app.notification.NotificationCenter;
import run.halo.app.notification.NotificationReasonEmitter;
import run.halo.app.notification.UserIdentity;

/**
 * 投稿邮件通知：把新投稿以邮件投递到站点收稿邮箱 {@code support@nucma.cn}。
 *
 * <p>邮件走 Halo 通知中心（与成员插件同一套机制），发信依赖站点已配置的邮件通知器。
 * 投递失败只记日志、不影响投稿入库——避免 SMTP 抖动丢稿。</p>
 *
 * <p><strong>通知中心是按订阅关系投递的</strong>：只 emit 不订阅，Reason 建出来但没有任何
 * 接收者，邮件永远发不出去（这正是之前「投稿不发邮件」的原因）。所以每次投递前都要先
 * {@code notificationCenter.subscribe(subscriber, interestReason)}，再 emit，顺序反了无效。
 * 订阅以「收件邮箱 + reasonType」为键，重复订阅会先删旧的再建，不会堆垃圾。</p>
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

    /** 收件人属性名：订阅表达式按它匹配，模板按需取用。 */
    static final String RECEIPT_EMAIL_ATTR = "receiptEmail";

    /** 通知中心卡住时不能让线程无限 pending，超时即放弃本次通知。 */
    static final Duration NOTIFY_TIMEOUT = Duration.ofSeconds(10);

    private final NotificationReasonEmitter notificationReasonEmitter;
    private final NotificationCenter notificationCenter;
    private final ExternalLinkProcessor externalLinkProcessor;

    /**
     * 异步投递投稿通知，永不抛错（失败仅记日志）。
     */
    public Mono<Void> notifyAsync(Submission submission) {
        return Mono.defer(() -> publish(submission))
            .subscribeOn(Schedulers.boundedElastic())
            .timeout(NOTIFY_TIMEOUT)
            .onErrorResume(error -> {
                log.warn("投稿邮件通知投递失败（不影响投稿入库）: {}", error.getMessage());
                return Mono.empty();
            });
    }

    /**
     * 异步投递驳回通知给投稿人（发到其填写的邮箱），永不抛错。
     */
    public Mono<Void> notifyRejectedAsync(Submission submission, String reason) {
        return Mono.defer(() -> publishRejected(submission, reason))
            .subscribeOn(Schedulers.boundedElastic())
            .timeout(NOTIFY_TIMEOUT)
            .onErrorResume(error -> {
                log.warn("投稿驳回邮件通知投递失败: {}", error.getMessage());
                return Mono.empty();
            });
    }

    private Mono<Void> publish(Submission submission) {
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
            "manageUrl", externalLinkProcessor.processLink("/console/plugins/PluginPostSignature"),
            RECEIPT_EMAIL_ATTR, RECEIVE_EMAIL
        );

        return subscribe(RECEIVE_EMAIL, SUBMISSION_REASON)
            .then(notificationReasonEmitter.emit(SUBMISSION_REASON, builder -> builder
                .author(UserIdentity.anonymousWithEmail(RECEIVE_EMAIL))
                .subject(subject)
                .attributes(attributes)
            ));
    }

    private Mono<Void> publishRejected(Submission submission, String reason) {
        var spec = submission.getSpec();
        var title = spec == null ? "" : spec.getTitle();
        var subject = Reason.Subject.builder()
            .apiVersion(submission.getApiVersion())
            .kind(submission.getKind())
            .name(submission.getMetadata().getName())
            .title("投稿结果通知：" + title)
            .build();

        // 发到投稿人填写的邮箱；若为空则退回收稿邮箱，避免通知丢失。
        var targetEmail = spec == null || spec.getContact() == null || spec.getContact().isBlank()
            ? RECEIVE_EMAIL : spec.getContact();

        var attributes = Map.<String, Object>of(
            "title", title,
            "reason", reason == null ? "" : reason,
            RECEIPT_EMAIL_ATTR, targetEmail
        );

        return subscribe(targetEmail, SUBMISSION_REJECTED_REASON)
            .then(notificationReasonEmitter.emit(SUBMISSION_REJECTED_REASON, builder -> builder
                .author(UserIdentity.anonymousWithEmail(targetEmail))
                .subject(subject)
                .attributes(attributes)
            ));
    }

    /**
     * 先把「这个邮箱 + 这个 reasonType」注册成订阅者，再 emit 才有收件人。
     *
     * <p>表达式用本插件自己的 {@code receiptEmail} 属性匹配，而不是拿投稿人填的
     * {@code contact} 去凑——收稿邮箱是固定的，不能跟着投稿人变。</p>
     */
    private Mono<Void> subscribe(String email, String reasonType) {
        var interestReason = new Subscription.InterestReason();
        interestReason.setReasonType(reasonType);
        interestReason.setExpression(
            "props.%s == '%s'".formatted(RECEIPT_EMAIL_ATTR, escapeExpressionValue(email)));
        var subscriber = new Subscription.Subscriber();
        subscriber.setName(UserIdentity.anonymousWithEmail(email).name());
        return notificationCenter.subscribe(subscriber, interestReason).then();
    }

    private static String escapeExpressionValue(String value) {
        return String.valueOf(value).replace("'", "''");
    }
}
