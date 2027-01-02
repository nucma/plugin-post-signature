package run.halo.signature;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunctions;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import run.halo.app.core.user.service.RoleService;
import run.halo.app.extension.ConfigMap;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.infra.ExternalLinkProcessor;
import run.halo.app.notification.NotificationCenter;
import run.halo.app.notification.NotificationReasonEmitter;
import run.halo.app.plugin.ReactiveSettingFetcher;

/**
 * 第六轮复检残留收口回归测试（HALO-091/092/095/098/102/111/255/269/306/308/309/312/341/342/343/348/349/351）。
 */
class ResidualR7Test {

    @Test
    @DisplayName("HALO-342/102/306：三处角色常量统一，不再使用不存在的 role-template-super-admin")
    void roleConstantsAreUnified() {
        assertThat(SubmissionViewEndpoint.VIEW_ROLE).isEqualTo(SubmissionRoles.VIEW_ROLE);
        assertThat(SubmissionMcpToolProvider.VIEW_ROLE).isEqualTo(SubmissionRoles.VIEW_ROLE);
        assertThat(SubmissionRoles.SUPER_ROLE).isEqualTo("super-role");
        assertThat(SubmissionRoles.ADMIN_ROLE).isEqualTo("admin");
        assertThat(SubmissionRoles.MANAGE_ACCESS_ROLES)
            .containsExactlyInAnyOrder("role-template-signature-submission-manage",
                "super-role", "admin")
            .doesNotContain("role-template-super-admin", "role-template-admin");
    }

    @Test
    @DisplayName("HALO-095/308：无 epoch 旧令牌一律失效（含 currentEpoch=-1/1）")
    void legacyTokenWithoutEpochAlwaysExpires() {
        var sub = new Submission();
        var meta = new Metadata();
        meta.setName("sub-1");
        meta.setAnnotations(new HashMap<>());
        sub.setMetadata(meta);
        var token = ReviewTokens.assign(sub, Instant.now(), Duration.ofHours(1));
        assertThat(ReviewTokens.verify(sub, token, Instant.now(), 1))
            .isEqualTo(ReviewTokens.Verdict.OK);
        // 模拟无 epoch 的旧令牌：一律失效，即便 currentEpoch=1 或 -1
        meta.getAnnotations().remove(ReviewTokens.ANNO_EPOCH);
        assertThat(ReviewTokens.verify(sub, token, Instant.now(), 1))
            .isEqualTo(ReviewTokens.Verdict.EXPIRED);
        assertThat(ReviewTokens.verify(sub, token, Instant.now(), -1))
            .isEqualTo(ReviewTokens.Verdict.EXPIRED);
    }

    @Test
    @DisplayName("HALO-095/308/349：纪元损坏或持久化开关与设置不一致时只读返回 -1，绝不签发或写 CM")
    void corruptedOrMismatchedReviewStateFailsClosedWithoutWriting() {
        var client = mock(ReactiveExtensionClient.class);
        var settingFetcher = mock(ReactiveSettingFetcher.class);
        var cfg = new SubmissionMailNotifier.SubmissionConfig();
        cfg.setMailQuickReview(true);
        when(settingFetcher.fetch("submission", SubmissionMailNotifier.SubmissionConfig.class))
            .thenReturn(Mono.just(cfg));
        var cm = new ConfigMap();
        var meta = new Metadata();
        meta.setName(SubmissionMailNotifier.REVIEW_STATE_CONFIG_MAP);
        cm.setMetadata(meta);
        cm.setData(Map.of(SubmissionMailNotifier.REVIEW_STATE_EPOCH_KEY, "broken",
            SubmissionMailNotifier.REVIEW_STATE_ENABLED_KEY, "true"));
        when(client.fetch(eq(ConfigMap.class), eq(SubmissionMailNotifier.REVIEW_STATE_CONFIG_MAP)))
            .thenReturn(Mono.just(cm));

        var notifier = new SubmissionMailNotifier(mock(NotificationReasonEmitter.class),
            mock(NotificationCenter.class), mock(ExternalLinkProcessor.class),
            settingFetcher, client);
        assertThat(notifier.currentQuickReviewEpoch().block()).isEqualTo(-1);
        verify(client, never()).update(any());
        verify(client, never()).create(any());
    }

    @Test
    @DisplayName("HALO-349：匿名 configStatus 不触发审核纪元 ConfigMap 写")
    void anonymousConfigStatusDoesNotWriteReviewState() {
        var client = mock(ReactiveExtensionClient.class);
        var settingFetcher = mock(ReactiveSettingFetcher.class);
        var cfg = new SubmissionMailNotifier.SubmissionConfig();
        cfg.setSubmitByWeb(true);
        cfg.setMailQuickReview(true);
        when(settingFetcher.fetch("submission", SubmissionMailNotifier.SubmissionConfig.class))
            .thenReturn(Mono.just(cfg));
        var cm = new ConfigMap();
        var meta = new Metadata();
        meta.setName(SubmissionMailNotifier.REVIEW_STATE_CONFIG_MAP);
        cm.setMetadata(meta);
        cm.setData(Map.of(SubmissionMailNotifier.REVIEW_STATE_EPOCH_KEY, "2",
            SubmissionMailNotifier.REVIEW_STATE_ENABLED_KEY, "true"));
        when(client.fetch(eq(ConfigMap.class), anyString())).thenReturn(Mono.just(cm));

        var notifier = new SubmissionMailNotifier(mock(NotificationReasonEmitter.class),
            mock(NotificationCenter.class), mock(ExternalLinkProcessor.class),
            settingFetcher, client);
        var auth = mock(Authentication.class);
        when(auth.isAuthenticated()).thenReturn(true);
        when(auth.getName()).thenReturn("anonymousUser");
        var context = mock(SecurityContext.class);
        when(context.getAuthentication()).thenReturn(auth);

        // 匿名上下文调用 configStatus：只读配置快照，不写审核纪元 ConfigMap
        var result = Mono.deferContextual(ctx -> notifier.configStatus())
            .contextWrite(ReactiveSecurityContextHolder.withSecurityContext(Mono.just(context)))
            .block();
        assertThat(result.mailQuickReview()).isTrue();
        verify(client, never()).update(any());
        verify(client, never()).create(any());
    }

    @Test
    @DisplayName("HALO-092/317：迁移标记写入失败不置内存标记，外层乐观锁重试可触发")
    void migrationMarkerFailureDoesNotSetMemoryFlag() throws Exception {
        var client = mock(ReactiveExtensionClient.class);
        var settingFetcher = mock(ReactiveSettingFetcher.class);
        var cm = new ConfigMap();
        var meta = new Metadata();
        meta.setName(SubmissionMailNotifier.CONFIG_MAP_NAME);
        cm.setMetadata(meta);
        cm.setData(Map.of("submission", "{\"receiveEmail\":\"support@nucma.cn\"}"));
        // 每次 fetch 返回新的实例，模拟真实 Halo 存储，不复用上次未落库的就地改写对象
        when(client.fetch(eq(ConfigMap.class), eq(SubmissionMailNotifier.CONFIG_MAP_NAME)))
            .thenAnswer(inv -> {
                var fresh = new ConfigMap();
                var freshMeta = new Metadata();
                freshMeta.setName(SubmissionMailNotifier.CONFIG_MAP_NAME);
                fresh.setMetadata(freshMeta);
                fresh.setData(Map.of("submission",
                    "{\"receiveEmail\":\"support@nucma.cn\"}"));
                return Mono.just(fresh);
            });
        when(client.update(any())).thenReturn(
            Mono.error(new org.springframework.dao.OptimisticLockingFailureException("busy")));

        var notifier = new SubmissionMailNotifier(mock(NotificationReasonEmitter.class),
            mock(NotificationCenter.class), mock(ExternalLinkProcessor.class),
            settingFetcher, client);
        notifier.migrateLegacyDefaultEmails().block();
        var field = SubmissionMailNotifier.class.getDeclaredField("legacyMailMigrated");
        field.setAccessible(true);
        assertThat(field.getBoolean(notifier)).isFalse();
    }

    @Test
    @DisplayName("HALO-098/269/348：renderedTextLength 真解析标签并解全部实体，与主题 textContent 对齐")
    void renderedTextLengthHandlesEntitiesAndAttributeGreaterThan() {
        assertThat(HighlightsEndpoint.renderedTextLength(
            "<p title=\"a > b\">A&nbsp;&amp;&mdash;B</p>"))
            .isEqualTo("A &—B".length());
        assertThat(HighlightsEndpoint.renderedTextLength("<style>.x{color:red}</style><p>正文</p>"))
            .isEqualTo(".x{color:red}正文".length());
        assertThat(HighlightsEndpoint.renderedTextLength("<!-- 注释 --><p>好</p>"))
            .isEqualTo("好".length());
    }

    @Test
    @DisplayName("HALO-111：顺序串/键盘序/子串重复被拒，真随机 hex sign 不误杀")
    void signEntropyRules() {
        assertThat(HighlightsEndpoint.hasSufficientSignEntropy(
            "s0123456789abcdef0123456789abcdef")).isFalse();
        assertThat(HighlightsEndpoint.hasSufficientSignEntropy(
            "sqwertyuiopasdfghjklzxcvbnm1234")).isFalse();
        assertThat(HighlightsEndpoint.hasSufficientSignEntropy(
            "s9f3a9f3a9f3a9f3a9f3a9f3a9f3a9f3a")).isFalse();
        // 主题侧真实 128-bit 随机十六进制 sign（含偶发 4 连重复也不应误杀）
        assertThat(HighlightsEndpoint.hasSufficientSignEntropy(
            "s" + "a1b2c3d4e5f60718293a4b5c6d7e8f90")).isTrue();
        assertThat(HighlightsEndpoint.hasSufficientSignEntropy(
            "s" + "aaaa1234b5c6d7e8f90a1b2c3d4e5f60")).isTrue();
    }

    @Test
    @DisplayName("HALO-312/351：parseClaims 对非对象及缺字段条目一律 fail-closed")
    void parseClaimsIsAllOrNothing() throws Exception {
        var method = SubmissionPublicEndpoint.class.getDeclaredMethod("parseClaims", ConfigMap.class);
        method.setAccessible(true);
        for (var raw : new String[] {"[]", "\"x\"", "{\"a\":{\"owner\":\"x\"}}",
            "{\"a\":{\"owner\":123,\"expiresAt\":1}}", "{\"a\":[1,2]}"}) {
            var cm = new ConfigMap();
            cm.setData(Map.of("claims", raw));
            var thrown = org.junit.jupiter.api.Assertions.assertThrows(
                java.lang.reflect.InvocationTargetException.class,
                () -> method.invoke(null, cm), "应拒绝: " + raw);
            assertThat(thrown.getCause()).isInstanceOf(IllegalArgumentException.class);
        }
        var valid = new ConfigMap();
        valid.setData(Map.of("claims", "{\"a\":{\"owner\":\"x\",\"expiresAt\":999}}"));
        @SuppressWarnings("unchecked")
        var parsed = (Map<String, ?>) method.invoke(null, valid);
        assertThat(parsed).containsKey("a");
    }

    @Test
    @DisplayName("HALO-341：现存非孤儿文章的确定性名快照绝不被对账删除")
    void orphanReconcileNeverDeletesSnapshotOfExistingPost() {
        var client = mock(ReactiveExtensionClient.class);
        var roleService = mock(RoleService.class);
        when(roleService.getRolesByUsername(anyString()))
            .thenReturn(Flux.just("admin"));
        when(roleService.contains(any(), any())).thenReturn(Mono.just(true));
        var adminUser = new run.halo.app.core.extension.User();
        var adminMeta = new Metadata();
        adminMeta.setName("admin");
        adminUser.setMetadata(adminMeta);
        when(client.fetch(eq(run.halo.app.core.extension.User.class), anyString()))
            .thenReturn(Mono.just(adminUser));
        when(client.listAll(eq(run.halo.app.core.extension.User.class), any(), any()))
            .thenReturn(Flux.just(adminUser));

        var submission = new Submission();
        var sm = new Metadata();
        sm.setName("sub-existing-post");
        sm.setVersion(1L);
        submission.setMetadata(sm);
        var spec = new Submission.SubmissionSpec();
        spec.setTitle("标题");
        spec.setContent("正文");
        spec.setStatus("APPROVING");
        submission.setSpec(spec);
        var baseName = SubmissionAcceptService.deterministicPostName("sub-existing-post");
        var snapName = SubmissionAcceptService.deterministicSnapshotName(baseName);

        var existingPost = new run.halo.app.core.extension.content.Post();
        var pm = new Metadata();
        pm.setName(baseName);
        pm.setVersion(1L);
        existingPost.setMetadata(pm);
        var postSpec = new run.halo.app.core.extension.content.Post.PostSpec();
        postSpec.setPublish(true);
        existingPost.setSpec(postSpec);

        var snapshot = new run.halo.app.core.extension.content.Snapshot();
        var snapMeta = new Metadata();
        snapMeta.setName(snapName);
        snapMeta.setVersion(1L);
        snapshot.setMetadata(snapMeta);
        var snapSpec = new run.halo.app.core.extension.content.Snapshot.SnapShotSpec();
        snapSpec.setSubjectRef(run.halo.app.extension.Ref.of(baseName,
            run.halo.app.core.extension.content.Post.GVK));
        snapshot.setSpec(snapSpec);

        when(client.fetch(eq(Submission.class), eq("sub-existing-post")))
            .thenReturn(Mono.just(submission));
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.empty());
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), eq(baseName)))
            .thenReturn(Mono.just(existingPost));
        when(client.fetch(eq(run.halo.app.core.extension.content.Snapshot.class), anyString()))
            .thenReturn(Mono.empty());
        when(client.fetch(eq(run.halo.app.core.extension.content.Snapshot.class), eq(snapName)))
            .thenReturn(Mono.just(snapshot));
        when(client.update(any())).thenAnswer(inv -> Mono.just(inv.getArgument(0)));
        when(client.create(any())).thenAnswer(inv -> Mono.just(inv.getArgument(0)));

        var service = new SubmissionAcceptService(client, roleService);
        // 让采纳因撞名换后缀走新名，同时原确定性快照绝不能被删
        service.accept("sub-existing-post", "admin").block();
        verify(client, never()).delete(snapshot);
    }

    @Test
    @DisplayName("HALO-311/350：subscribe 期在途计数不泄漏，组装但取消不增计数")
    void subscribeCountIsSubscriptionScoped() throws Exception {
        var emitter = mock(NotificationReasonEmitter.class);
        var center = mock(NotificationCenter.class);
        var link = mock(ExternalLinkProcessor.class);
        var fetcher = mock(ReactiveSettingFetcher.class);
        var client = mock(ReactiveExtensionClient.class);
        when(center.subscribe(any(), any())).thenReturn(Mono.never());
        var notifier = new SubmissionMailNotifier(emitter, center, link, fetcher, client);
        var field = SubmissionMailNotifier.class.getDeclaredField("inFlightDelivery");
        field.setAccessible(true);
        var counter = (java.util.concurrent.atomic.AtomicInteger) field.get(notifier);

        var method = SubmissionMailNotifier.class.getDeclaredMethod("subscribe", String.class,
            String.class);
        method.setAccessible(true);
        @SuppressWarnings("unchecked")
        var mono = (Mono<Void>) method.invoke(notifier, "a@example.com", "submission-received");
        assertThat(counter.get()).isZero();
        var disposable = mono.subscribe();
        assertThat(counter.get()).isEqualTo(1);
        disposable.dispose();
        assertThat(counter.get()).isZero();
    }

    @Test
    @DisplayName("HALO-255/343：真实用户名 anonymous 不被视图/MCP 匿名过滤误挡")
    void realUserNamedAnonymousIsNotBlocked() {
        var roleService = mock(RoleService.class);
        var client = mock(ReactiveExtensionClient.class);
        var auth = mock(Authentication.class);
        when(auth.isAuthenticated()).thenReturn(true);
        when(auth.getName()).thenReturn("anonymous");
        var context = mock(SecurityContext.class);
        when(context.getAuthentication()).thenReturn(auth);

        var provider = new SubmissionMcpToolProvider(roleService, client,
            mock(SubmissionAcceptService.class), mock(SubmissionMailNotifier.class));
        var username = Mono.deferContextual(ctx -> provider.currentUsername())
            .contextWrite(ReactiveSecurityContextHolder.withSecurityContext(Mono.just(context)))
            .block();
        assertThat(username).isEqualTo("anonymous");
    }

    @Test
    @DisplayName("HALO-259：MCP list items 为 null 时不 NPE")
    void mcpSummaryHandlesNullItems() throws Exception {
        var method = SubmissionMcpToolProvider.class.getDeclaredMethod("summaryOf",
            run.halo.app.extension.ListResult.class);
        method.setAccessible(true);
        var result = new run.halo.app.extension.ListResult<Submission>(1, 0, 0, null);
        assertThat(method.invoke(null, result)).isEqualTo("0 of 0 submissions on page 1");
        var content = SubmissionMcpToolProvider.class.getDeclaredMethod("pageContent",
            run.halo.app.extension.ListResult.class, boolean.class);
        content.setAccessible(true);
        @SuppressWarnings("unchecked")
        var page = (Map<String, Object>) content.invoke(null, result, false);
        assertThat(page.get("items")).isEqualTo(java.util.List.of());
    }
}
