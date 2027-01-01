package run.halo.signature;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import reactor.core.publisher.Mono;
import run.halo.app.extension.SchemeManager;
import run.halo.app.extension.index.IndexSpecs;
import run.halo.app.extension.index.ValueIndexSpec;
import run.halo.app.plugin.PluginContext;

/**
 * HALO-170/227：分页排序字段索引注册契约。
 */
class PostSignaturePluginTest {

    @Test
    @DisplayName("HALO-170/227：spec.postName / spec.text / spec.start 均注册索引，start 兼容 null")
    void registersHighlightIndexesForPaginationAndSort() {
        var schemeManager = mock(SchemeManager.class);
        var cleaner = mock(HighlightSplitCleaner.class);
        var notifier = mock(SubmissionMailNotifier.class);
        when(cleaner.runOnce()).thenReturn(Mono.just(HighlightSplitCleaner.CleanupResult.zero()));
        when(notifier.runStartupMaintenance()).thenReturn(Mono.empty());

        var captured = new ArrayList<ValueIndexSpec<Highlight, ?>>();
        org.mockito.Mockito.doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            Consumer<IndexSpecs<Highlight>> consumer = invocation.getArgument(1);
            consumer.accept(new IndexSpecs<>() {
                @Override
                public <K extends Comparable<K>> void add(ValueIndexSpec<Highlight, K> spec) {
                    captured.add(spec);
                }

                @Override
                public List<ValueIndexSpec<Highlight, ?>> getIndexSpecs() {
                    return captured;
                }
            });
            return null;
        }).when(schemeManager).register(org.mockito.ArgumentMatchers.eq(Highlight.class), any());

        var plugin = new PostSignaturePlugin(mock(PluginContext.class), schemeManager,
            cleaner, notifier);
        plugin.start();
        plugin.stop();

        // HALO-313：同 bean 停启必须复位 cleaner/notifier 的 stopped 闩锁并重新派发任务
        org.mockito.Mockito.verify(cleaner).start();
        org.mockito.Mockito.verify(notifier).start();

        var names = captured.stream().map(ValueIndexSpec::getName).toList();
        assertThat(names).contains("spec.postName", "spec.text", "spec.start");
        var startSpec = captured.stream()
            .filter(spec -> "spec.start".equals(spec.getName()))
            .findFirst().orElseThrow();
        assertThat(startSpec.getKeyType()).isEqualTo(Integer.class);
        assertThat(startSpec.isNullable()).isTrue();
    }
}
