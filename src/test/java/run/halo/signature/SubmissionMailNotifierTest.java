package run.halo.signature;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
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
}
