package run.halo.signature;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import reactor.core.publisher.Mono;
import run.halo.app.core.user.service.RoleService;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;

/**
 * MCP 工具与后台按钮的行为一致性回归（0.0.8）。
 *
 * <p>管理员用 MCP 驳回 / 采纳投稿时，投稿人必须和点后台按钮一样收到邮件——
 * 同一个业务动作不能因为入口不同而漏发信。</p>
 */
class SubmissionMcpToolProviderTest {

    private final RoleService roleService = mock(RoleService.class);
    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);
    private final SubmissionAcceptService acceptService = mock(SubmissionAcceptService.class);
    private final SubmissionMailNotifier mailNotifier = mock(SubmissionMailNotifier.class);

    private final SubmissionMcpToolProvider provider =
        new SubmissionMcpToolProvider(roleService, client, acceptService, mailNotifier);

    @Test
    @DisplayName("reject_submission：状态落库后给投稿人发一次驳回信")
    void rejectToolNotifiesSubmitter() {
        var submission = submission("sub-1", "PENDING");
        when(client.fetch(Submission.class, "sub-1")).thenReturn(Mono.just(submission));
        when(client.update(any(Submission.class)))
            .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(mailNotifier.notifyRejectedAsync(any(Submission.class), any()))
            .thenReturn(Mono.empty());

        var result = provider.doReject(Map.of("name", "sub-1", "reason", "内容不符合栏目定位"))
            .block();

        assertThat(result).isNotNull();
        assertThat(submission.getSpec().getStatus()).isEqualTo("REJECTED");
        // 杀手断言：驳回必须发信，且理由原样透传（缺了这条就是 MCP 静默驳回）
        verify(mailNotifier, times(1))
            .notifyRejectedAsync(submission, "内容不符合栏目定位");
    }

    @Test
    @DisplayName("reject_submission：非 PENDING 状态被拒时绝不发信")
    void rejectToolDoesNotNotifyWhenStateIsInvalid() {
        when(client.fetch(Submission.class, "sub-2"))
            .thenReturn(Mono.just(submission("sub-2", "APPROVED")));

        var error = provider.doReject(Map.of("name", "sub-2")).onErrorResume(e -> Mono.empty())
            .block();

        assertThat(error).isNull();
        verify(mailNotifier, never()).notifyRejectedAsync(any(), any());
        verify(client, never()).update(any());
    }

    @Test
    @DisplayName("accept_submission：建稿成功后给投稿人发一次采纳信")
    void acceptToolNotifiesSubmitter() {
        var submission = submission("sub-3", "PENDING");
        when(acceptService.accept("sub-3", "admin"))
            .thenReturn(Mono.just(new SubmissionAcceptService.AcceptResult("post-xyz", "sub-3")));
        // 采纳后重取最新稿件（联系方式等以落库值为准）
        when(client.fetch(Submission.class, "sub-3")).thenReturn(Mono.just(submission));
        when(mailNotifier.notifyAcceptedAsync(any(Submission.class), any()))
            .thenReturn(Mono.empty());

        var result = provider.doAccept(Map.of("name", "sub-3")).block();

        assertThat(result).isNotNull();
        verify(mailNotifier, times(1)).notifyAcceptedAsync(eq(submission), eq("post-xyz"));
        verify(acceptService, times(1)).accept("sub-3", "admin");
    }

    private static Submission submission(String name, String status) {
        var metadata = new Metadata();
        metadata.setName(name);
        var spec = new Submission.SubmissionSpec();
        spec.setTitle("测试投稿");
        spec.setContent("正文");
        spec.setContact("visitor@example.com");
        spec.setStatus(status);
        var submission = new Submission();
        submission.setMetadata(metadata);
        submission.setSpec(spec);
        return submission;
    }
}
