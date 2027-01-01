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

    @org.junit.jupiter.api.BeforeEach
    void stubFetchDefaults() {
        when(client.fetch(eq(Submission.class), anyString())).thenReturn(Mono.empty());
        when(client.fetch(eq(run.halo.app.core.extension.User.class), anyString()))
            .thenReturn(Mono.empty());
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.empty());
        when(client.fetch(eq(run.halo.app.core.extension.content.Snapshot.class), anyString()))
            .thenReturn(Mono.empty());
        when(client.update(any(run.halo.app.extension.Extension.class)))
            .thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        when(client.delete(any())).thenReturn(Mono.empty());
    }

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

    private void stubAdminUser() {
        var user = new run.halo.app.core.extension.User();
        var meta = new Metadata();
        meta.setName("admin");
        user.setMetadata(meta);
        when(client.fetch(eq(run.halo.app.core.extension.User.class), anyString()))
            .thenReturn(Mono.just(user));
    }

    @Test
    @DisplayName("同名文章已存在时自动换名采纳，绝不删除或覆盖原文章（HALO-205）")
    void existingPostIsNeverDeletedAndAcceptUsesSuffix() {
        stubAdminUser();
        var submission = pendingSubmission();
        var baseName = SubmissionAcceptService.deterministicPostName("sub-20270101-001");
        var existingPost = new run.halo.app.core.extension.content.Post();
        var meta = new Metadata();
        meta.setName(baseName);
        existingPost.setMetadata(meta);
        existingPost.setSpec(new run.halo.app.core.extension.content.Post.PostSpec());
        existingPost.getSpec().setPublish(true);

        when(client.fetch(Submission.class, "sub-20270101-001"))
            .thenReturn(Mono.just(submission));
        when(client.update(any(Submission.class))).thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        // base 名已被占用，带后缀的候选名空闲
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), eq(baseName)))
            .thenReturn(Mono.just(existingPost));
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), eq(baseName + "-2")))
            .thenReturn(Mono.empty());
        when(client.create(any())).thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        when(client.update(any(run.halo.app.core.extension.content.Post.class)))
            .thenAnswer(inv -> Mono.just(inv.getArgument(0)));

        var result = service.accept("sub-20270101-001", "admin").block();

        assertEquals(baseName + "-2", result.postName());
        // 已存在文章绝不能被删除
        verify(client, never()).delete(existingPost);
        assertEquals("APPROVED", submission.getSpec().getStatus());
        assertEquals(baseName + "-2", submission.getSpec().getPostName());
    }

    @Test
    @DisplayName("本次新建 Post 之后失败才回滚删除该新建 Post")
    void newlyCreatedPostIsRolledBack() {
        stubAdminUser();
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

    @Test
    @DisplayName("HALO-163/229：旧 claim 版本不得把新 APPROVING 回滚，且租约恢复会换发新 claim")
    void claimVersionPreventsStaleRelease() throws Exception {
        stubAdminUser();
        var submission = pendingSubmission();
        submission.getSpec().setStatus("APPROVING");
        submission.getMetadata().setAnnotations(new java.util.HashMap<>(java.util.Map.of(
            SubmissionAcceptService.APPROVING_AT_ANNO,
            String.valueOf(java.time.Instant.now().minus(java.time.Duration.ofHours(1)).toEpochMilli()),
            SubmissionAcceptService.APPROVING_CLAIM_ANNO, "old-claim")));
        var baseName = SubmissionAcceptService.deterministicPostName("sub-20270101-001");

        when(client.fetch(Submission.class, "sub-20270101-001"))
            .thenReturn(Mono.just(submission));
        when(client.update(any(Submission.class))).thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.empty());
        when(client.create(any())).thenAnswer(inv -> Mono.just(inv.getArgument(0)));

        var result = service.accept("sub-20270101-001", "admin").block();
        assertEquals(baseName, result.postName());
        org.assertj.core.api.Assertions.assertThat(submission.getMetadata().getAnnotations())
            .doesNotContainKey(SubmissionAcceptService.APPROVING_CLAIM_ANNO)
            .doesNotContainKey(SubmissionAcceptService.APPROVING_AT_ANNO);
        assertEquals("APPROVED", submission.getSpec().getStatus());

        // 旧 claim 的回滚不得干扰新的 APPROVING 抢占
        var fresh = pendingSubmission();
        fresh.getSpec().setStatus("APPROVING");
        fresh.getMetadata().setAnnotations(new java.util.HashMap<>(java.util.Map.of(
            SubmissionAcceptService.APPROVING_CLAIM_ANNO, "new-claim")));
        when(client.fetch(Submission.class, "sub-20270101-001")).thenReturn(Mono.just(fresh));
        var method = SubmissionAcceptService.class.getDeclaredMethod(
            "releaseClaim", String.class, String.class);
        method.setAccessible(true);
        ((Mono<?>) method.invoke(service, "sub-20270101-001", "old-claim")).block();
        assertEquals("APPROVING", fresh.getSpec().getStatus());
    }

    @Test
    @DisplayName("HALO-094/229：租约恢复时清理明确归属本投稿的崩溃孤儿草稿")
    void leaseRecoveryCleansOrphanDraft() {
        stubAdminUser();
        var submission = pendingSubmission();
        submission.getSpec().setStatus("APPROVING");
        submission.getMetadata().setAnnotations(new java.util.HashMap<>(java.util.Map.of(
            SubmissionAcceptService.APPROVING_AT_ANNO,
            String.valueOf(java.time.Instant.now().minus(java.time.Duration.ofHours(1)).toEpochMilli()))));
        var baseName = SubmissionAcceptService.deterministicPostName("sub-20270101-001");
        var orphan = new run.halo.app.core.extension.content.Post();
        var meta = new Metadata();
        meta.setName(baseName);
        meta.setAnnotations(java.util.Map.of(
            SubmissionAcceptService.FROM_SUBMISSION_ANNO, "sub-20270101-001"));
        orphan.setMetadata(meta);
        orphan.setSpec(new run.halo.app.core.extension.content.Post.PostSpec());

        when(client.fetch(Submission.class, "sub-20270101-001"))
            .thenReturn(Mono.just(submission));
        when(client.update(any(Submission.class))).thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        var deleted = new java.util.concurrent.atomic.AtomicBoolean(false);
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), eq(baseName)))
            .thenAnswer(inv -> deleted.get() ? Mono.empty() : Mono.just(orphan));
        when(client.create(any())).thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        when(client.delete(any())).thenAnswer(inv -> {
            deleted.set(true);
            return Mono.just(orphan);
        });

        var result = service.accept("sub-20270101-001", "admin").block();
        assertEquals(baseName, result.postName());
        verify(client).delete(orphan);
    }

    @Test
    @DisplayName("HALO-102：owner 回退时排除禁用用户并按用户名排序")
    void ownerSkipsDisabledUsers() {
        var disabled = new run.halo.app.core.extension.User();
        var disabledMeta = new Metadata();
        disabledMeta.setName("aaa-disabled");
        disabled.setMetadata(disabledMeta);
        var disabledSpec = new run.halo.app.core.extension.User.UserSpec();
        disabledSpec.setDisabled(true);
        disabled.setSpec(disabledSpec);

        var enabled = new run.halo.app.core.extension.User();
        var enabledMeta = new Metadata();
        enabledMeta.setName("zzz-editor");
        enabled.setMetadata(enabledMeta);
        enabled.setSpec(new run.halo.app.core.extension.User.UserSpec());

        when(client.fetch(eq(run.halo.app.core.extension.User.class), anyString()))
            .thenReturn(Mono.empty());
        when(client.listAll(eq(run.halo.app.core.extension.User.class), any(), any()))
            .thenReturn(reactor.core.publisher.Flux.just(disabled, enabled));
        var submission = pendingSubmission();
        var baseName = SubmissionAcceptService.deterministicPostName("sub-20270101-001");
        when(client.fetch(Submission.class, "sub-20270101-001"))
            .thenReturn(Mono.just(submission));
        when(client.update(any(Submission.class))).thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.empty());
        var created = new java.util.concurrent.atomic.AtomicReference<run.halo.app.core.extension.content.Post>();
        when(client.create(any())).thenAnswer(inv -> {
            if (inv.getArgument(0) instanceof run.halo.app.core.extension.content.Post post) {
                created.set(post);
            }
            return Mono.just(inv.getArgument(0));
        });

        service.accept("sub-20270101-001", ReviewTokens.OPERATOR).block();
        assertEquals("zzz-editor", created.get().getSpec().getOwner());
    }
}
