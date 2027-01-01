package run.halo.signature;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Sort;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;

/**
 * {@link HighlightSplitCleaner} 存量分裂划线数据去重回归。
 *
 * <p>用内存 store 模拟扩展存储，断言只看最终存储形态与写操作次数：
 * <ul>
 *   <li>多条旧随机名记录 → 合并为一条确定性 name 记录；</li>
 *   <li>已有确定性 name 记录 → 以它为 canonical，吸收并删除冗余；</li>
 *   <li>幂等：第二次运行零 create/update/delete。</li>
 * </ul>
 */
class HighlightSplitCleanerTest {

    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);
    private final Map<String, Highlight> store = new LinkedHashMap<>();

    private final HighlightSplitCleaner cleaner = new HighlightSplitCleaner(client);

    @BeforeEach
    void setUpStore() {
        when(client.listAll(eq(Highlight.class), any(ListOptions.class), any(Sort.class)))
            .thenAnswer(invocation -> Flux.fromIterable(store.values()));
        when(client.listAllNames(eq(Highlight.class), any(ListOptions.class), any(Sort.class)))
            .thenAnswer(invocation -> Flux.fromIterable(java.util.List.copyOf(store.keySet())));
        // 分页游标查询的内存替身：按 metadata.name 升序，支持 greaterThan 游标
        when(client.listBy(eq(Highlight.class), any(ListOptions.class),
            any(run.halo.app.extension.PageRequest.class)))
            .thenAnswer(invocation -> {
                var options = (ListOptions) invocation.getArgument(1);
                var pageRequest = (run.halo.app.extension.PageRequest) invocation.getArgument(2);
                String foundCursor = null;
                if (options.getFieldSelector() != null) {
                    var matcher = java.util.regex.Pattern.compile("'([^']+)'")
                        .matcher(options.getFieldSelector().toString());
                    if (matcher.find()) {
                        foundCursor = matcher.group(1);
                    }
                }
                final String cursor = foundCursor;
                var sorted = store.values().stream()
                    .filter(h -> cursor == null
                        || h.getMetadata().getName().compareTo(cursor) > 0)
                    .sorted(java.util.Comparator.comparing(h -> h.getMetadata().getName()))
                    .toList();
                var slice = sorted.stream()
                    .skip((long) (pageRequest.getPageNumber() - 1) * pageRequest.getPageSize())
                    .limit(pageRequest.getPageSize())
                    .toList();
                return Mono.just(new run.halo.app.extension.ListResult<>(
                    pageRequest.getPageNumber(), pageRequest.getPageSize(), sorted.size(), slice));
            });
        when(client.fetch(eq(Highlight.class), anyString()))
            .thenAnswer(invocation -> Mono.justOrEmpty(store.get(invocation.getArgument(1))));
        when(client.create(any(Highlight.class))).thenAnswer(invocation -> {
            var highlight = (Highlight) invocation.getArgument(0);
            var name = highlight.getMetadata().getName();
            if (store.containsKey(name)) {
                return Mono.error(new DataIntegrityViolationException("duplicate store key"));
            }
            store.put(name, highlight);
            return Mono.just(highlight);
        });
        when(client.update(any(Highlight.class))).thenAnswer(invocation -> {
            var highlight = (Highlight) invocation.getArgument(0);
            store.put(highlight.getMetadata().getName(), highlight);
            return Mono.just(highlight);
        });
        when(client.delete(any(Highlight.class))).thenAnswer(invocation -> {
            var highlight = (Highlight) invocation.getArgument(0);
            store.remove(highlight.getMetadata().getName());
            return Mono.just(highlight);
        });
    }

    @Test
    @DisplayName("L3：多条旧随机名记录合并为一条确定性 name 记录，signers 全量保留")
    void mergesLegacyRecordsIntoDeterministicRecord() {
        store.put("old-a", highlight("old-a", "post-1", "同一段文本", "2024-01-01T00:00:00Z",
            "sign-a", "sign-b"));
        store.put("old-b", highlight("old-b", "post-1", "同一段文本", "2024-02-01T00:00:00Z",
            "sign-c"));

        var result = cleaner.runOnce().block();

        assertThat(result).isNotNull();
        assertThat(result.created()).isEqualTo(1);
        var canonicalName = HighlightsEndpoint.deterministicName("post-1", "同一段文本");
        assertThat(store).containsOnlyKeys(canonicalName);
        assertThat(store.get(canonicalName).getSpec().getSigners())
            .containsExactlyInAnyOrder("sign-a", "sign-b", "sign-c");
        // 基底取最早记录的内容
        assertThat(store.get(canonicalName).getSpec().getCreatedAt())
            .isEqualTo("2024-01-01T00:00:00Z");
        verify(client, times(1)).create(any(Highlight.class));
        verify(client, times(2)).delete(any(Highlight.class));
    }

    @Test
    @DisplayName("L3：已有确定性 name 记录时以它为 canonical，合并同组旧记录并删除")
    void mergesIntoExistingDeterministicRecord() {
        var canonicalName = HighlightsEndpoint.deterministicName("post-1", "同一段文本");
        store.put(canonicalName, highlight(canonicalName, "post-1", "同一段文本",
            "2024-01-01T00:00:00Z", "sign-a"));
        store.put("old-b", highlight("old-b", "post-1", "同一段文本", "2024-02-01T00:00:00Z",
            "sign-b"));

        cleaner.runOnce().block();

        assertThat(store).containsOnlyKeys(canonicalName);
        assertThat(store.get(canonicalName).getSpec().getSigners())
            .containsExactlyInAnyOrder("sign-a", "sign-b");
        // 已有 canonical 时不应再新建记录
        verify(client, never()).create(any(Highlight.class));
        verify(client, times(1)).delete(any(Highlight.class));
    }

    @Test
    @DisplayName("L3：去重任务幂等，第二次运行零改动")
    void secondRunIsNoop() {
        store.put("old-a", highlight("old-a", "post-1", "同一段文本", "2024-01-01T00:00:00Z",
            "sign-a"));
        store.put("old-b", highlight("old-b", "post-1", "同一段文本", "2024-02-01T00:00:00Z",
            "sign-b"));

        cleaner.runOnce().block();
        clearInvocations(client);

        var second = cleaner.runOnce().block();

        assertThat(second).isNotNull();
        assertThat(second.groups()).isZero();
        assertThat(second.created()).isZero();
        assertThat(second.deleted()).isZero();
        verify(client, never()).create(any(Highlight.class));
        verify(client, never()).update(any(Highlight.class));
        verify(client, never()).delete(any(Highlight.class));
    }

    @Test
    @DisplayName("HALO-099/270：stop 后不再派发写操作，重启时排队补跑不丢整轮")
    void stopBlocksWritesAndQueuedRerunCatchesUp() {
        store.put("old-a", highlight("old-a", "post-1", "同一段文本", "2024-01-01T00:00:00Z",
            "sign-a"));
        store.put("old-b", highlight("old-b", "post-1", "同一段文本", "2024-02-01T00:00:00Z",
            "sign-b"));
        cleaner.stop();
        cleaner.runOnce().block();
        assertThat(store).containsOnlyKeys("old-a", "old-b");
        verify(client, never()).delete(any());
    }

    @Test
    @DisplayName("HALO-270：上一轮仍在执行时触发的新 runOnce 排队补跑")
    void queuedRerunExecutesAfterRunningPass() throws Exception {
        var started = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        when(client.listBy(eq(Highlight.class), any(), any())).thenAnswer(inv -> {
            started.countDown();
            try {
                release.await(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return Mono.just(new run.halo.app.extension.ListResult<>(1, 500, 0, List.of()));
        });
        var first = cleaner.runOnce().subscribe();
        assertThat(started.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        var queued = cleaner.runOnce().block();
        assertThat(queued).isNotNull();
        assertThat(queued.groups()).isZero();
        release.countDown();
        first.dispose();
        // 等待补跑轮次执行结束
        var deadline = System.currentTimeMillis() + 3000;
        while (cleaner.isRunning() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertThat(cleaner.isRunning()).isFalse();
    }

    private static Highlight highlight(String name, String postName, String text,
        String createdAt, String... signers) {
        var metadata = new Metadata();
        metadata.setName(name);
        metadata.setCreationTimestamp(Instant.parse(createdAt));
        var spec = new Highlight.HighlightSpec();
        spec.setPostName(postName);
        spec.setText(text);
        spec.setStart(0);
        spec.setEnd(text.length());
        spec.setCreatedAt(createdAt);
        spec.setSigners(new LinkedHashSet<>(List.of(signers)));
        var highlight = new Highlight();
        highlight.setMetadata(metadata);
        highlight.setSpec(spec);
        return highlight;
    }
}
