package run.halo.signature;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import reactor.core.publisher.Mono;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;

/**
 * HALO-160：采纳回滚只删本次新建的 Post，同名已存在文章绝不触碰。
 */
class SubmissionAcceptServiceTest {

    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);
    private final SubmissionAcceptService service = new SubmissionAcceptService(client);

    private static Submission pendingSubmission() {
        var submission = new Submission();
        var metadata = new Metadata();
        metadata.setName("sub-20270101-001");
        submission.setMetadata(metadata);
        var spec = new Submission.SubmissionSpec();
        spec.setTitle("投稿标题");
        spec.setContent("正文");
        spec.setAuthor("访客");
        spec.setStatus("PENDING");
        submission.setSpec(spec);
        return submission;
    }

    @Test
    @DisplayName("同名文章已存在时不创建、不删除原文章，并把投稿状态回滚为 PENDING")
    void existingPostIsNeverDeleted() {
        var submission = pendingSubmission();
        var existingPost = new run.halo.app.core.extension.content.Post();
        var meta = new Metadata();
        meta.setName(SubmissionAcceptService.deterministicPostName("sub-20270101-001"));
        existingPost.setMetadata(meta);
        existingPost.setSpec(new run.halo.app.core.extension.content.Post.PostSpec());
        existingPost.getSpec().setPublish(true);

        when(client.fetch(Submission.class, "sub-20270101-001"))
            .thenReturn(Mono.just(submission));
        when(client.update(any(Submission.class))).thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.just(existingPost));

        var error = assertThrows(IllegalArgumentException.class,
            () -> service.accept("sub-20270101-001", "admin").block());
        assertEquals(true, error.getMessage().contains("已存在同名文章"));

        // 退货杀手断言：已存在的文章不能被删除、也不能再创建同名 Post
        verify(client, never()).delete(any());
        verify(client, never()).create(any());
        // 投稿状态已回滚为 PENDING，可重试
        assertEquals("PENDING", submission.getSpec().getStatus());
    }

    @Test
    @DisplayName("本次新建 Post 之后失败才回滚删除该新建 Post")
    void newlyCreatedPostIsRolledBack() {
        var submission = pendingSubmission();
        var createdPost = new run.halo.app.core.extension.content.Post();
        var postMeta = new Metadata();
        postMeta.setName(SubmissionAcceptService.deterministicPostName("sub-20270101-001"));
        createdPost.setMetadata(postMeta);
        createdPost.setSpec(new run.halo.app.core.extension.content.Post.PostSpec());

        when(client.fetch(Submission.class, "sub-20270101-001"))
            .thenReturn(Mono.just(submission));
        when(client.update(any(Submission.class))).thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.empty(), Mono.just(createdPost));
        when(client.create(any())).thenAnswer(inv -> {
            Object arg = inv.getArgument(0);
            if (arg instanceof run.halo.app.core.extension.content.Snapshot) {
                return Mono.error(new IllegalStateException("snapshot create failed"));
            }
            return Mono.just(arg);
        });
        when(client.delete(any())).thenReturn(Mono.just(createdPost));

        var error = assertThrows(IllegalArgumentException.class,
            () -> service.accept("sub-20270101-001", "admin").block());
        assertEquals(true, error.getMessage().contains("创建草稿失败"));

        verify(client).delete(createdPost);
        assertEquals("PENDING", submission.getSpec().getStatus());
    }
}
