package run.halo.signature;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import reactor.core.publisher.Mono;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.infra.ExternalLinkProcessor;
import run.halo.app.notification.NotificationCenter;
import run.halo.app.notification.NotificationReasonEmitter;
import run.halo.app.plugin.ReactiveSettingFetcher;

/**
 * HALO-161：未配置收稿邮箱时，收件人读取不再空列表越界，测试邮件也不谎报已派发。
 */
class SubmissionMailNotifierTest {

    private final NotificationReasonEmitter emitter = mock(NotificationReasonEmitter.class);
    private final NotificationCenter notificationCenter = mock(NotificationCenter.class);
    private final ExternalLinkProcessor linkProcessor = mock(ExternalLinkProcessor.class);
    private final ReactiveSettingFetcher settingFetcher = mock(ReactiveSettingFetcher.class);
    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);

    private final SubmissionMailNotifier notifier = new SubmissionMailNotifier(
        emitter, notificationCenter, linkProcessor, settingFetcher, client);

    @Test
    @DisplayName("未配置收稿/抄送邮箱时 receiveEmail 返回空流而不是越界异常")
    void receiveEmailIsEmptyWhenNotConfigured() {
        when(settingFetcher.fetch("submission", SubmissionMailNotifier.SubmissionConfig.class))
            .thenReturn(Mono.empty());

        assertNull(notifier.receiveEmail().block());
    }

    @Test
    @DisplayName("未配置收件人时测试邮件返回 false，不谎报已派发")
    void sendTestMailIsFalseWithoutRecipients() {
        when(settingFetcher.fetch("submission", SubmissionMailNotifier.SubmissionConfig.class))
            .thenReturn(Mono.empty());

        assertEquals(Boolean.FALSE, notifier.sendTestMail().block());
    }

    @Test
    @DisplayName("HALO-096：区分未配置与读取失败，且部分损坏 JSON 缺失字段按 fail-closed")
    void distinguishesUnconfiguredFromReadFailure() {
        when(settingFetcher.fetch("submission", SubmissionMailNotifier.SubmissionConfig.class))
            .thenReturn(Mono.empty());
        var fresh = notifier.submissionConfig().block();
        assertEquals(true, fresh.isSubmitByWeb());
        assertEquals(true, fresh.isSubmitByEmail());
        assertEquals(true, fresh.isNotifySubmitter());
        assertEquals(false, fresh.isConfigReadFailed());

        when(settingFetcher.fetch("submission", SubmissionMailNotifier.SubmissionConfig.class))
            .thenReturn(Mono.error(new IllegalStateException("ConfigMap corrupted")));
        var broken = notifier.submissionConfig().block();
        assertEquals(false, broken.isSubmitByWeb());
        assertEquals(false, broken.isSubmitByEmail());
        assertEquals(false, broken.isNotifySubmitter());
        assertEquals(false, broken.isMailQuickReview());
        assertEquals(true, broken.isConfigReadFailed());
    }

    @Test
    @DisplayName("HALO-092/175：仅剔除历史写死的两个 nucma 邮箱，合法同名前缀邮箱保留")
    void legacyDefaultEmailsAreFilteredPrecisely() {
        var cfg = new SubmissionMailNotifier.SubmissionConfig();
        cfg.setReceiveEmail("support@nucma.cn,support@example.com");
        cfg.setAdminEmail("admin@nucma.cn,editor@example.com");
        when(settingFetcher.fetch("submission", SubmissionMailNotifier.SubmissionConfig.class))
            .thenReturn(Mono.just(cfg));

        assertEquals(java.util.List.of("support@example.com", "editor@example.com"),
            notifier.staffEmails().block());
    }

    @Test
    @DisplayName("HALO-176：发信失败时恢复签发前的审核令牌，不作废上一封审核链接")
    void failedEmitRestoresPreviousReviewToken() {
        var cfg = new SubmissionMailNotifier.SubmissionConfig();
        cfg.setReceiveEmail("editor@example.com");
        cfg.setMailQuickReview(true);
        when(settingFetcher.fetch("submission", SubmissionMailNotifier.SubmissionConfig.class))
            .thenReturn(Mono.just(cfg));
        when(linkProcessor.processLink(org.mockito.ArgumentMatchers.anyString()))
            .thenAnswer(inv -> "https://example.com" + inv.getArgument(0));
        when(notificationCenter.subscribe(any(), any()))
            .thenReturn(Mono.just(new run.halo.app.core.extension.notification.Subscription()));
        when(emitter.emit(org.mockito.ArgumentMatchers.anyString(), any()))
            .thenReturn(Mono.error(new IllegalStateException("smtp down")));

        var submission = new Submission();
        var metadata = new run.halo.app.extension.Metadata();
        metadata.setName("sub-1");
        metadata.setVersion(1L);
        metadata.setAnnotations(new java.util.HashMap<>(
            java.util.Map.of(ReviewTokens.ANNO_TOKEN, "a".repeat(64),
                ReviewTokens.ANNO_EXPIRES, "9999999999999")));
        submission.setMetadata(metadata);
        var spec = new Submission.SubmissionSpec();
        spec.setTitle("标题");
        spec.setContent("正文");
        submission.setSpec(spec);

        when(client.fetch(Submission.class, "sub-1")).thenReturn(Mono.just(submission));
        when(client.update(any(Submission.class)))
            .thenAnswer(inv -> Mono.just(inv.getArgument(0)));

        notifier.notifyAsync(submission).block();

        assertEquals("a".repeat(64), metadata.getAnnotations().get(ReviewTokens.ANNO_TOKEN));
    }
}
