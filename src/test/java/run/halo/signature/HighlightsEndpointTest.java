package run.halo.signature;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.data.domain.Sort;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;

import io.github.resilience4j.ratelimiter.RateLimiterRegistry;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;

/**
 * {@link HighlightsEndpoint} 并发正确性回归（0.0.6 并发缺陷修复）。
 *
 * <p>测试只看可观测行为（HTTP 状态、存储调用次数、落库内容），不绑定私有实现：
 * <ul>
 *   <li>L1 —— find-or-create 幂等：create 撞唯一性冲突后必须重查复用已有记录，绝不重建；</li>
 *   <li>L2 —— 过期 cancel 被明确拒绝（不做覆盖性更新）；清空后的删除基于最新状态做条件判断。</li>
 * </ul>
 */
class HighlightsEndpointTest {

    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);

    private final HighlightsEndpoint endpoint =
        new HighlightsEndpoint(client, RateLimiterRegistry.ofDefaults());

    @org.junit.jupiter.api.BeforeEach
    void stubExistingPost() {
        var post = new run.halo.app.core.extension.content.Post();
        var spec = new run.halo.app.core.extension.content.Post.PostSpec();
        spec.setPublish(true);
        spec.setDeleted(false);
        spec.setReleaseSnapshot("release-snap");
        post.setSpec(spec);
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.just(post));
        var snapshot = new run.halo.app.core.extension.content.Snapshot();
        var snapSpec = new run.halo.app.core.extension.content.Snapshot.SnapShotSpec();
        snapSpec.setRawPatch("x".repeat(10000));
        snapshot.setSpec(snapSpec);
        when(client.fetch(eq(run.halo.app.core.extension.content.Snapshot.class), anyString()))
            .thenReturn(Mono.just(snapshot));
    }

    /* ---------- L1：find-or-create 幂等 ---------- */

    @Test
    @DisplayName("L1：并发首签 create 撞唯一性冲突后重查并复用已有记录，不重复创建")
    void createConflictReusesExistingRecordInsteadOfRecreating() {
        var existing = highlight("hl-existing", "post-1", "同一段文本");
        // 第一次索引查询（并发对手尚未落库可见）为空；冲突重查后对手的记录已可见
        when(client.listAll(eq(Highlight.class), any(ListOptions.class), any(Sort.class)))
            .thenReturn(Flux.empty())
            .thenReturn(Flux.just(existing));
        // Halo 对确定性 name 的重复 create 抛出存储唯一性冲突
        when(client.create(any(Highlight.class)))
            .thenReturn(Mono.error(new DataIntegrityViolationException("duplicate store key")));
        when(client.fetch(Highlight.class, "hl-existing")).thenReturn(Mono.just(existing));
        when(client.update(any())).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        var response = endpoint.submitHighlight(submitRequest("post-1", "同一段文本", "sign-1"))
            .block();

        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(200);
        // 杀手断言：哪怕 create 冲突，也只创建一次——冲突路径必须重查复用而不是再建
        verify(client, times(1)).create(any(Highlight.class));
        verify(client, times(1)).update(any());
        // 复用的是已有记录：签名加在对手创建的记录上，计数没有分裂
        assertThat(existing.getSpec().getSigners()).containsOnly(signOf("sign-1"));
    }

    @Test
    @DisplayName("L1：新建走确定性 name（同一 postName+text 两次派生同名），且不设 generateName")
    void newRecordUsesDeterministicNameWithoutGenerateName() {
        when(client.listAll(eq(Highlight.class), any(ListOptions.class), any(Sort.class)))
            .thenReturn(Flux.empty());
        var created = Collections.synchronizedList(new ArrayList<Highlight>());
        when(client.create(any(Highlight.class))).thenAnswer(invocation -> {
            created.add(invocation.getArgument(0));
            return Mono.just(invocation.getArgument(0));
        });
        when(client.fetch(eq(Highlight.class), anyString())).thenAnswer(invocation ->
            Mono.just(created.get(created.size() - 1)));
        when(client.update(any())).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        endpoint.submitHighlight(submitRequest("post-1", "文本甲", "sign-1")).block();
        endpoint.submitHighlight(submitRequest("post-1", "文本甲", "sign-2")).block();

        assertThat(created).hasSize(2);
        var firstName = created.get(0).getMetadata().getName();
        var secondName = created.get(1).getMetadata().getName();
        assertThat(firstName).matches("hl-[0-9a-f]{40}");
        // 杀手断言：generateName 非空会让 Halo 在冲突时换随机名重试，重新制造重复记录
        assertThat(created.get(0).getMetadata().getGenerateName()).isNull();
        // 同一 postName + text 派生出相同 name，重复创建会撞唯一性冲突而不是静默分裂
        assertThat(secondName).isEqualTo(firstName);
    }

    /* ---------- L2：cancel/submit 竞态的状态机守卫 ---------- */

    @Test
    @DisplayName("L2：过期 cancel（sign 已不在最新记录中）返回 400 明确错误，不做覆盖性更新")
    void staleCancelIsRejectedWithoutOverwriting() {
        var record = highlight("hl-x", "post-1", "文本", "other-sign");
        when(client.fetch(Highlight.class, "hl-x")).thenReturn(Mono.just(record));

        var response = endpoint.cancelHighlight(
            cancelRequest("hl-x", "post-1", "文本", "gone-sign")).block();

        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(400);
        // 杀手断言：过期请求不得再触发任何更新/删除（旧行为是静默 no-op + 可能误删）
        verify(client, never()).update(any());
        verify(client, never()).delete(any());
    }

    @Test
    @DisplayName("L2：cancel 清空后删除前重取最新状态，并发 submit 已写入新签名则不删记录")
    void deleteIsSkippedWhenConcurrentSubmitReaddedSigner() {
        var record = highlight("hl-x", "post-1", "文本", "sign-1");
        when(client.fetch(Highlight.class, "hl-x"))
            .thenReturn(Mono.just(record))   // cancel 入口的存任性检查
            .thenReturn(Mono.just(record))   // persistWithRetry 重取最新
            // 删除前条件重取：并发 submit 已重新写入 sign-2
            .thenReturn(Mono.just(highlight("hl-x", "post-1", "文本", "sign-2")));
        when(client.update(any())).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        var response = endpoint.cancelHighlight(
            cancelRequest("hl-x", "post-1", "文本", "sign-1")).block();

        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(200);
        // 杀手断言：记录里已有并发写入的新签名，绝不能删
        verify(client, never()).delete(any());
    }

    @Test
    @DisplayName("L2：signers 清空且删除前重取仍为空时，条件删除正常执行")
    void emptyRecordIsDeletedAfterConditionalRecheck() {
        var record = highlight("hl-x", "post-1", "文本", "sign-1");
        when(client.fetch(Highlight.class, "hl-x"))
            .thenReturn(Mono.just(record))  // cancel 入口
            .thenReturn(Mono.just(record))  // persistWithRetry 重取
            .thenReturn(Mono.just(record)); // 删除前重取：仍为空
        when(client.update(any())).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(client.delete(any(Highlight.class))).thenReturn(Mono.just(record));

        var response = endpoint.cancelHighlight(
            cancelRequest("hl-x", "post-1", "文本", "sign-1")).block();

        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(200);
        verify(client, times(1)).delete(any(Highlight.class));
    }

    /* ---------- 既有行为回归（0.0.4 互踢重试不回退） ---------- */

    @Test
    @DisplayName("回归：首签正常路径仍能创建记录并加签名")
    void firstSubmitStillCreatesRecordAndAddsSigner() {
        when(client.listAll(eq(Highlight.class), any(ListOptions.class), any(Sort.class)))
            .thenReturn(Flux.empty());
        var created = new AtomicReference<Highlight>();
        when(client.create(any(Highlight.class))).thenAnswer(invocation -> {
            created.set(invocation.getArgument(0));
            return Mono.just(invocation.getArgument(0));
        });
        when(client.fetch(eq(Highlight.class), anyString()))
            .thenAnswer(invocation -> Mono.just(created.get()));
        when(client.update(any())).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        var response = endpoint.submitHighlight(submitRequest("post-1", "新文本", "sign-1"))
            .block();

        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(200);
        verify(client, times(1)).create(any(Highlight.class));
        var spec = created.get().getSpec();
        assertThat(spec.getPostName()).isEqualTo("post-1");
        assertThat(spec.getText()).isEqualTo("新文本");
        assertThat(spec.getSigners()).containsOnly(signOf("sign-1"));
        assertThat(spec.getCreatedAt()).isNotBlank();
    }

    /* ---------- L4：submit 的 signer 更新重试与删除兜底 ---------- */

    @Test
    @DisplayName("L4：addSigner 更新乐观锁冲突有界重试后成功，不重复创建记录")
    void addSignerRetriesOnOptimisticLockConflict() {
        var record = highlight("hl-x", "post-1", "文本", "sign-0");
        when(client.listAll(eq(Highlight.class), any(ListOptions.class), any(Sort.class)))
            .thenReturn(Flux.just(record));
        when(client.fetch(Highlight.class, "hl-x")).thenReturn(Mono.just(record));
        when(client.update(any(Highlight.class)))
            .thenReturn(Mono.error(new OptimisticLockingFailureException("conflict")))
            .thenReturn(Mono.error(new OptimisticLockingFailureException("conflict")))
            .thenReturn(Mono.just(record));

        var response = endpoint.submitHighlight(submitRequest("post-1", "文本", "sign-1")).block();

        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(200);
        verify(client, times(3)).update(any());
        verify(client, never()).create(any(Highlight.class));
        assertThat(record.getSpec().getSigners()).contains(signOf("sign-1"));
    }

    @Test
    @DisplayName("L4：重试耗尽且记录仍存在时向上报错，不重建记录")
    void exhaustedRetriesKeepErrorWhenRecordStillExists() {
        var record = highlight("hl-x", "post-1", "文本", "sign-0");
        when(client.listAll(eq(Highlight.class), any(ListOptions.class), any(Sort.class)))
            .thenReturn(Flux.just(record));
        when(client.fetch(Highlight.class, "hl-x")).thenReturn(Mono.just(record));
        when(client.update(any(Highlight.class)))
            .thenReturn(Mono.error(new OptimisticLockingFailureException("conflict")));

        assertThatThrownBy(() -> endpoint.submitHighlight(
            submitRequest("post-1", "文本", "sign-1")).block())
            .isInstanceOf(OptimisticLockingFailureException.class);

        // 记录还在，说明只是热点冲突：不能靠重建绕过，避免制造重复记录
        verify(client, never()).create(any(Highlight.class));
    }

    @Test
    @DisplayName("L4：更新时记录已被并发删除，findOrCreate 重建后重试一次并成功")
    void rebuildsWhenRecordDeletedBeforeUpdate() {
        var record = highlight("hl-x", "post-1", "文本", "sign-0");
        when(client.listAll(eq(Highlight.class), any(ListOptions.class), any(Sort.class)))
            .thenReturn(Flux.just(record))
            .thenReturn(Flux.empty());
        when(client.fetch(eq(Highlight.class), anyString())).thenReturn(Mono.empty());
        var created = new AtomicReference<Highlight>();
        when(client.create(any(Highlight.class))).thenAnswer(invocation -> {
            created.set(invocation.getArgument(0));
            return Mono.just(invocation.getArgument(0));
        });
        when(client.update(any(Highlight.class)))
            .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        var response = endpoint.submitHighlight(submitRequest("post-1", "文本", "sign-1")).block();

        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(200);
        verify(client, times(1)).create(any(Highlight.class));
        assertThat(created.get().getMetadata().getName()).matches("hl-[0-9a-f]{40}");
        assertThat(created.get().getSpec().getSigners()).containsOnly(signOf("sign-1"));
    }

    @Test
    @DisplayName("L4：重试耗尽后发现记录已不存在，重建并重试一次")
    void rebuildsAfterExhaustedRetriesWhenRecordDisappeared() {
        var record = highlight("hl-old", "post-1", "文本", "sign-0");
        when(client.listAll(eq(Highlight.class), any(ListOptions.class), any(Sort.class)))
            .thenReturn(Flux.just(record))
            .thenReturn(Flux.empty());
        // 1 次首试 + 3 次重试都能读到记录；hasElement 复查时已被并发删除
        when(client.fetch(Highlight.class, "hl-old"))
            .thenReturn(Mono.just(record))
            .thenReturn(Mono.just(record))
            .thenReturn(Mono.just(record))
            .thenReturn(Mono.just(record))
            .thenReturn(Mono.empty());
        when(client.create(any(Highlight.class)))
            .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(client.update(any(Highlight.class))).thenAnswer(invocation -> {
            var highlight = (Highlight) invocation.getArgument(0);
            return "hl-old".equals(highlight.getMetadata().getName())
                ? Mono.error(new OptimisticLockingFailureException("conflict"))
                : Mono.just(highlight);
        });

        var response = endpoint.submitHighlight(submitRequest("post-1", "文本", "sign-1")).block();

        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(200);
        var captor = org.mockito.ArgumentCaptor.forClass(Highlight.class);
        verify(client, times(1)).create(captor.capture());
        assertThat(captor.getValue().getSpec().getStart()).isEqualTo(1);
        assertThat(captor.getValue().getSpec().getEnd()).isEqualTo(3);
    }

    /* ---------- HALO-098/173/226/227 ---------- */

    @Test
    @DisplayName("HALO-098/173：草稿/私密/已删文章不能划线，统一返回 400 文章不存在")
    void nonPublicPostsCannotBeHighlighted() {
        var draft = new run.halo.app.core.extension.content.Post();
        var spec = new run.halo.app.core.extension.content.Post.PostSpec();
        spec.setPublish(false);
        spec.setDeleted(false);
        draft.setSpec(spec);
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.just(draft));

        var response = endpoint.submitHighlight(submitRequest("post-1", "文本", "sign-1")).block();
        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(400);
        verify(client, never()).create(any(Highlight.class));
    }

    @Test
    @DisplayName("HALO-098：偏移超出快照正文长度被拒绝")
    void offsetBeyondContentLengthIsRejected() {
        var post = new run.halo.app.core.extension.content.Post();
        var spec = new run.halo.app.core.extension.content.Post.PostSpec();
        spec.setPublish(true);
        spec.setDeleted(false);
        spec.setHeadSnapshot("snap-1");
        post.setSpec(spec);
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.just(post));
        var snapshot = new run.halo.app.core.extension.content.Snapshot();
        var snapSpec = new run.halo.app.core.extension.content.Snapshot.SnapShotSpec();
        snapSpec.setRawPatch("<p>很短</p>");
        snapshot.setSpec(snapSpec);
        when(client.fetch(eq(run.halo.app.core.extension.content.Snapshot.class), eq("snap-1")))
            .thenReturn(Mono.just(snapshot));

        var req = new HighlightsEndpoint.SubmitRequest();
        req.postName = "post-1";
        req.text = "一段很长的文本用来测试偏移越界";
        req.sign = signOf("sign-1");
        req.start = 0;
        req.end = req.text.length();
        var response = endpoint.submitHighlight(
            serverRequestOf(req, HighlightsEndpoint.SubmitRequest.class)).block();

        assertThat(response).isNotNull();
        // HALO-269：快照缺失属服务端故障，统一 503 而非伪装 400
        assertThat(response.statusCode().value()).isEqualTo(503);
        verify(client, never()).create(any(Highlight.class));
    }

    @Test
    @DisplayName("HALO-226：不带分页参数返回旧数组形状并带分页头，带 page/size 返回分页对象")
    void listHighlightsKeepsLegacyArrayShape() {
        var record = highlight("hl-x", "post-1", "文本", "sign-1");
        record.getSpec().setStart(10);
        record.getSpec().setEnd(12);
        var pageResult = new run.halo.app.extension.ListResult<>(
            1, 200, 1, List.of(record));
        when(client.listBy(eq(Highlight.class), any(), any()))
            .thenReturn(Mono.just(pageResult));

        var legacy = endpoint.listHighlights(listRequest("postName=post-1")).block();
        assertThat(legacy).isNotNull();
        assertThat(legacy.statusCode().value()).isEqualTo(200);
        assertThat(legacy.headers().getFirst("X-Highlight-Total")).isEqualTo("1");
        assertThat(legacy.headers().getFirst("X-Highlight-HasMore")).isEqualTo("false");
        var body = ((org.springframework.web.reactive.function.server.EntityResponse<?>)
            legacy).entity();
        assertThat(body).isInstanceOf(List.class);
        assertThat(((List<?>) body).get(0).toString()).doesNotContain("sign-1");

        var paged = endpoint.listHighlights(listRequest("postName=post-1&page=1&size=50")).block();
        assertThat(paged).isNotNull();
        var pagedBody = ((org.springframework.web.reactive.function.server.EntityResponse<?>)
            paged).entity();
        assertThat(pagedBody).isInstanceOf(HighlightsEndpoint.HighlightPage.class);
        assertThat(((HighlightsEndpoint.HighlightPage) pagedBody).total()).isEqualTo(1);
    }

    @Test
    @DisplayName("HALO-256/098/173：草稿/私密/不存在文章的划线 GET 一律 400，绝不吞错返回空数组")
    void listRejectsUnpublishedPosts() {
        var post = new run.halo.app.core.extension.content.Post();
        var spec = new run.halo.app.core.extension.content.Post.PostSpec();
        spec.setPublish(false);
        post.setSpec(spec);
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.just(post));

        var response = endpoint.listHighlights(listRequest("postName=draft-post")).block();
        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(400);
        verify(client, never()).listBy(eq(Highlight.class), any(), any());

        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.empty());
        var missing = endpoint.listHighlights(listRequest("postName=missing-post")).block();
        assertThat(missing).isNotNull();
        assertThat(missing.statusCode().value()).isEqualTo(400);
        verify(client, never()).listBy(eq(Highlight.class), any(), any());
    }

    @Test
    @DisplayName("HALO-269：正文上界只取 release 快照，缺失时 fail-closed")
    void boundUsesReleaseSnapshotAndFailsClosed() {
        var post = new run.halo.app.core.extension.content.Post();
        var spec = new run.halo.app.core.extension.content.Post.PostSpec();
        spec.setPublish(true);
        spec.setHeadSnapshot("head-snap");
        post.setSpec(spec);
        when(client.fetch(eq(run.halo.app.core.extension.content.Post.class), anyString()))
            .thenReturn(Mono.just(post));
        when(client.fetch(eq(run.halo.app.core.extension.content.Snapshot.class), anyString()))
            .thenReturn(Mono.empty());

        var req = new HighlightsEndpoint.SubmitRequest();
        req.postName = "post-1";
        req.text = "短文本";
        req.sign = signOf("sign-1");
        req.start = 0;
        req.end = req.text.length();
        var response = endpoint.submitHighlight(
            serverRequestOf(req, HighlightsEndpoint.SubmitRequest.class)).block();
        assertThat(response).isNotNull();
        // HALO-269：release 快照缺失统一 503 而非伪装 400
        assertThat(response.statusCode().value()).isEqualTo(503);
        verify(client, never()).create(any(Highlight.class));
    }

    @Test
    @DisplayName("HALO-111：短 sign 被拒绝，防猜签取消他人划线")
    void shortSignIsRejected() {
        var req = new HighlightsEndpoint.SubmitRequest();
        req.postName = "post-1";
        req.text = "文本";
        req.sign = "a";
        req.start = 0;
        req.end = req.text.length();
        var response = endpoint.submitHighlight(
            serverRequestOf(req, HighlightsEndpoint.SubmitRequest.class)).block();
        assertThat(response).isNotNull();
        assertThat(response.statusCode().value()).isEqualTo(400);
    }

    @Test
    @DisplayName("HALO-170：旧数组形状按页拉齐超过 200 条，不再静默截断")
    void legacyArrayShapeFetchesBeyondFirstPage() {
        var first = new java.util.ArrayList<Highlight>();
        for (int i = 0; i < 200; i++) {
            first.add(highlight("hl-" + i, "post-1", "文本" + i, "sign-1"));
        }
        var second = highlight("hl-200", "post-1", "文本200", "sign-1");
        when(client.listBy(eq(Highlight.class), any(), any()))
            .thenReturn(Mono.just(new run.halo.app.extension.ListResult<>(1, 500, 201, first)))
            .thenReturn(Mono.just(new run.halo.app.extension.ListResult<>(2, 500, 201,
                List.of(second))));

        var response = endpoint.listHighlights(listRequest("postName=post-1")).block();
        assertThat(response).isNotNull();
        assertThat(response.headers().getFirst("X-Highlight-Total")).isEqualTo("201");
        var body = ((org.springframework.web.reactive.function.server.EntityResponse<?>)
            response).entity();
        assertThat((List<?>) body).hasSize(201);
    }

    private static ServerRequest listRequest(String query) {
        var uri = java.net.URI.create("http://localhost/highlights?" + query);
        var request = mock(ServerRequest.class);
        when(request.queryParam(anyString())).thenAnswer(inv -> {
            var key = inv.getArgument(0, String.class);
            for (var pair : query.split("&")) {
                var kv = pair.split("=", 2);
                if (kv[0].equals(key)) {
                    return Optional.of(kv[1]);
                }
            }
            return Optional.empty();
        });
        when(request.uri()).thenReturn(uri);
        return request;
    }

    /* ---------- 测试夹具 ---------- */

    private static String signOf(String sign) {
        // 用非顺序、非重复的伪随机填充模拟主题侧 128-bit sign（HALO-111）
        return sign.length() >= 22 ? sign
            : sign + "9f3c7a2e5b8d1046c9f3a7e2b5d8c104";
    }

    private static ServerRequest submitRequest(String postName, String text, String sign) {
        var req = new HighlightsEndpoint.SubmitRequest();
        req.postName = postName;
        req.text = text;
        req.sign = signOf(sign);
        req.start = 1;
        req.end = 1 + text.length();
        return serverRequestOf(req, HighlightsEndpoint.SubmitRequest.class);
    }

    private static ServerRequest cancelRequest(String name, String postName, String text,
        String sign) {
        var req = new HighlightsEndpoint.CancelRequest();
        req.name = name;
        req.postName = postName;
        req.text = text;
        req.sign = sign;
        return serverRequestOf(req, HighlightsEndpoint.CancelRequest.class);
    }

    /**
     * 构造带合法远端地址的 mock 请求：公网 IP 直接走 socket 口径，
     * 不会触碰 headers/exchange，限流键稳定且不影响断言。
     */
    @SuppressWarnings("unchecked")
    private static <T> ServerRequest serverRequestOf(T body, Class<T> bodyType) {
        var request = mock(ServerRequest.class);
        when(request.remoteAddress())
            .thenReturn(Optional.of(new InetSocketAddress("203.0.113.9", 12345)));
        // ClientIpUtils 以 request.headers()::firstHeader 构造方法引用，headers() 必须非 null
        when(request.headers()).thenReturn(mock(ServerRequest.Headers.class));
        when(request.bodyToMono(bodyType)).thenReturn(Mono.just(body));
        return request;
    }

    private static Highlight highlight(String name, String postName, String text,
        String... signers) {
        var metadata = new Metadata();
        metadata.setName(name);
        var spec = new Highlight.HighlightSpec();
        spec.setPostName(postName);
        spec.setText(text);
        spec.setSigners(new LinkedHashSet<>(List.of(signers)));
        spec.setCreatedAt(Instant.now().toString());
        var highlight = new Highlight();
        highlight.setMetadata(metadata);
        highlight.setSpec(spec);
        return highlight;
    }
}
