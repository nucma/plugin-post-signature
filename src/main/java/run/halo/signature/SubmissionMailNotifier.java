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

    /** 收稿邮箱缺省值；后台「投稿」设置可覆盖。 */
    static final String DEFAULT_RECEIVE_EMAIL = "support@nucma.cn";

    /** ReasonType 名称，与 extensions/notification.yaml 里声明的保持一致。 */
    static final String SUBMISSION_REASON = "submission-new";

    /** 驳回通知 ReasonType 名称。 */
    static final String SUBMISSION_REJECTED_REASON = "submission-rejected";

    /** 采纳通知 ReasonType 名称。 */
    static final String SUBMISSION_ACCEPTED_REASON = "submission-accepted";

    private final NotificationReasonEmitter notificationReasonEmitter;
    private final ExternalLinkProcessor externalLinkProcessor;
    private final run.halo.app.plugin.ReactiveSettingFetcher settingFetcher;

    /** 收稿邮箱：后台设置可覆盖，读不到或非法时回退默认值。 */
    Mono<String> receiveEmail() {
        return settingFetcher.fetch("submission", SubmissionConfig.class)
            .map(config -> {
                var email = config.getReceiveEmail();
                return email != null && email.contains("@") ? email.trim()
                    : DEFAULT_RECEIVE_EMAIL;
            })
            .defaultIfEmpty(DEFAULT_RECEIVE_EMAIL)
            .onErrorReturn(DEFAULT_RECEIVE_EMAIL);
    }

    /** 是否给投稿人发结果通知（后台可关）。 */
    Mono<Boolean> notifySubmitterEnabled() {
        return settingFetcher.fetch("submission", SubmissionConfig.class)
            .map(SubmissionConfig::isNotifySubmitter)
            .defaultIfEmpty(true)
            .onErrorReturn(true);
    }

    /** 后台「投稿」设置组。 */
    @lombok.Data
    public static class SubmissionConfig {
        private String receiveEmail;
        private boolean notifySubmitter = true;
    }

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
        return notifySubmitterEnabled()
            .filter(Boolean::booleanValue)
            .flatMap(enabled -> Mono.fromRunnable(() -> publishRejected(submission, reason))
                .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .then())
            .then()
            .onErrorResume(error -> {
                log.warn("投稿驳回邮件通知投递失败: {}", error.getMessage());
                return Mono.empty();
            });
    }

    /**
     * 异步投递采纳通知给投稿人（发到其填写的邮箱），永不抛错。
     *
     * @param submission 被采纳的投稿（联系方式用于定位收件人）
     * @param postName 采纳生成的文章名，用于拼控制台编辑地址
     */
    public Mono<Void> notifyAcceptedAsync(Submission submission, String postName) {
        return notifySubmitterEnabled()
            .filter(Boolean::booleanValue)
            .flatMap(enabled -> Mono.fromRunnable(() -> publishAccepted(submission, postName))
                .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .then())
            .then()
            .onErrorResume(error -> {
                log.warn("投稿采纳邮件通知投递失败: {}", error.getMessage());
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

        var type = spec == null || spec.getType() == null ? "article" : spec.getType();
        var attributes = Map.<String, Object>of(
            "title", spec == null ? "" : spec.getTitle(),
            "author", spec == null || spec.getAuthor() == null ? "" : spec.getAuthor(),
            "contact", spec == null || spec.getContact() == null ? "" : spec.getContact(),
            "content", spec == null ? "" : spec.getContent(),
            "type", typeText(type),
            "url", spec == null || spec.getUrl() == null ? "" : spec.getUrl(),
            "manageUrl", externalLinkProcessor.processLink("/console/plugins/PluginPostSignature")
        );

        notificationReasonEmitter.emit(SUBMISSION_REASON, builder -> builder
            .author(UserIdentity.anonymousWithEmail(receiveEmail().block()))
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
            ? receiveEmail().block() : spec.getContact();

        notificationReasonEmitter.emit(SUBMISSION_REJECTED_REASON, builder -> builder
            .author(UserIdentity.anonymousWithEmail(targetEmail))
            .subject(subject)
            .attributes(attributes)
        ).block();
    }

    private void publishAccepted(Submission submission, String postName) {
        var spec = submission.getSpec();
        var title = spec == null ? "" : spec.getTitle();
        var subject = Reason.Subject.builder()
            .apiVersion(submission.getApiVersion())
            .kind(submission.getKind())
            .name(submission.getMetadata().getName())
            .title("投稿结果通知：稿件已采纳")
            .build();
        var attributes = Map.<String, Object>of(
            "title", title,
            "postName", postName == null ? "" : postName
        );
        // 发到投稿人填写的邮箱；若为空则退回收稿邮箱，避免通知丢失。
        var targetEmail = spec == null || spec.getContact() == null || spec.getContact().isBlank()
            ? receiveEmail().block() : spec.getContact();
        notificationReasonEmitter.emit(SUBMISSION_ACCEPTED_REASON, builder -> builder
            .author(UserIdentity.anonymousWithEmail(targetEmail))
            .subject(subject)
            .attributes(attributes)
        ).block();
    }

    static String typeText(String type) {
        return switch (type == null ? "" : type) {
            case "idea" -> "想法/选题";
            case "link" -> "链接推荐";
            case "resource" -> "资源推荐";
            default -> "文章";
        };
    }
}
