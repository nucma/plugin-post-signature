package run.halo.signature;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import run.halo.app.core.extension.notification.Reason;
import run.halo.app.core.extension.notification.Subscription;
import run.halo.app.extension.Metadata;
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

    /** 收稿邮箱缺省值；后台「投稿」设置可覆盖。 */
    static final String DEFAULT_RECEIVE_EMAIL = "support@nucma.cn";

    /** ReasonType 名称，与 extensions/notification.yaml 里声明的保持一致。 */
    static final String SUBMISSION_REASON = "submission-new";

    /** 驳回通知 ReasonType 名称。 */
    static final String SUBMISSION_REJECTED_REASON = "submission-rejected";

    /** 采纳通知 ReasonType 名称。 */
    static final String SUBMISSION_ACCEPTED_REASON = "submission-accepted";

    /** 测试邮件标题，方便收件人一眼认出这是配置验证而非真实投稿。 */
    static final String TEST_MAIL_TITLE = "测试邮件";

    /** 收件人属性名：订阅表达式按它匹配，模板按需取用。 */
    static final String RECEIPT_EMAIL_ATTR = "receiptEmail";

    /** 通知中心卡住时不能让线程无限 pending，超时即放弃本次通知。 */
    static final Duration NOTIFY_TIMEOUT = Duration.ofSeconds(10);

    private final NotificationReasonEmitter notificationReasonEmitter;
    private final NotificationCenter notificationCenter;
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
        return notifySubmitterEnabled()
            .filter(Boolean::booleanValue)
            .flatMap(enabled -> Mono.defer(() -> publishRejected(submission, reason))
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(NOTIFY_TIMEOUT))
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
            .flatMap(enabled -> Mono.defer(() -> publishAccepted(submission, postName))
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(NOTIFY_TIMEOUT))
            .onErrorResume(error -> {
                log.warn("投稿采纳邮件通知投递失败: {}", error.getMessage());
                return Mono.empty();
            });
    }

    /**
     * 向后台设置的收稿邮箱发一封测试通知（reasonType 沿用 {@code submission-new}），
     * 用于验证投稿邮件配置是否可用。
     *
     * @return true=已成功派发（订阅 + emit 完成），false=派发失败（已记日志）
     */
    public Mono<Boolean> sendTestMail() {
        return Mono.defer(() -> publish(testSubmission()))
            .subscribeOn(Schedulers.boundedElastic())
            .timeout(NOTIFY_TIMEOUT)
            .thenReturn(true)
            .onErrorResume(error -> {
                log.warn("测试邮件派发失败: {}", error.getMessage());
                return Mono.just(false);
            });
    }

    /** 构造一封只用于配置验证的合成投稿，不落库。 */
    private static Submission testSubmission() {
        var submission = new Submission();
        submission.setApiVersion("signature.plugin.halo.run/v1alpha1");
        submission.setKind("Submission");
        var metadata = new Metadata();
        metadata.setName("test-mail-" + UUID.randomUUID());
        metadata.setCreationTimestamp(Instant.now());
        submission.setMetadata(metadata);

        var spec = new Submission.SubmissionSpec();
        spec.setTitle(TEST_MAIL_TITLE);
        spec.setContent("这是一封来自「文章署名与投稿」插件的测试邮件，"
            + "用于验证投稿通知的邮件配置是否可用。收到即表示配置正常，无需回复。");
        spec.setAuthor("系统测试");
        spec.setContact("");
        spec.setType("article");
        spec.setSource("website");
        spec.setStatus("PENDING");
        submission.setSpec(spec);
        return submission;
    }

    private Mono<Void> publish(Submission submission) {
        var spec = submission.getSpec();
        var subject = Reason.Subject.builder()
            .apiVersion(submission.getApiVersion())
            .kind(submission.getKind())
            .name(submission.getMetadata().getName())
            .title(spec == null ? "新投稿" : spec.getTitle())
            .build();

        var type = spec == null || spec.getType() == null ? "article" : spec.getType();
        // 收稿邮箱走后台设置（默认 support@nucma.cn），不再写死常量。
        return receiveEmail().flatMap(receiveEmail -> {
            var attributes = Map.<String, Object>of(
                "title", spec == null ? "" : spec.getTitle(),
                "author", spec == null || spec.getAuthor() == null ? "" : spec.getAuthor(),
                "contact", spec == null || spec.getContact() == null ? "" : spec.getContact(),
                "content", spec == null ? "" : spec.getContent(),
                "type", typeText(type),
                "url", spec == null || spec.getUrl() == null ? "" : spec.getUrl(),
                "manageUrl",
                externalLinkProcessor.processLink("/console/plugins/PluginPostSignature"),
                RECEIPT_EMAIL_ATTR, receiveEmail
            );
            return subscribe(receiveEmail, SUBMISSION_REASON)
                .then(notificationReasonEmitter.emit(SUBMISSION_REASON, builder -> builder
                    .author(UserIdentity.anonymousWithEmail(receiveEmail))
                    .subject(subject)
                    .attributes(attributes)
                ));
        });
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
        return resolveTargetEmail(spec).flatMap(targetEmail -> {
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
        });
    }

    /** 收件人：投稿人填写的联系邮箱优先，空则用收稿邮箱。 */
    private Mono<String> resolveTargetEmail(Submission.SubmissionSpec spec) {
        var contact = spec == null ? null : spec.getContact();
        return StringUtils.isNotBlank(contact) ? Mono.just(contact) : receiveEmail();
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

    private Mono<Void> publishAccepted(Submission submission, String postName) {
        var spec = submission.getSpec();
        var title = spec == null ? "" : spec.getTitle();
        var subject = Reason.Subject.builder()
            .apiVersion(submission.getApiVersion())
            .kind(submission.getKind())
            .name(submission.getMetadata().getName())
            .title("投稿结果通知：稿件已采纳")
            .build();
        // 发到投稿人填写的邮箱；若为空则退回收稿邮箱，避免通知丢失。
        return resolveTargetEmail(spec).flatMap(targetEmail -> {
            var attributes = Map.<String, Object>of(
                "title", title,
                "postName", postName == null ? "" : postName,
                "editUrl", externalLinkProcessor.processLink(
                    "/console/posts/editor?name=" + (postName == null ? "" : postName)),
                RECEIPT_EMAIL_ATTR, targetEmail
            );
            return subscribe(targetEmail, SUBMISSION_ACCEPTED_REASON)
                .then(notificationReasonEmitter.emit(SUBMISSION_ACCEPTED_REASON, builder -> builder
                    .author(UserIdentity.anonymousWithEmail(targetEmail))
                    .subject(subject)
                    .attributes(attributes)
                ));
        });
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
