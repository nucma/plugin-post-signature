package run.halo.signature;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;

/**
 * 存量「划线分裂」数据去重任务：插件启动后执行一次，幂等，可重复触发。
 *
 * <p>背景：0.0.6 之前的 {@code findOrCreate} 在 Halo 的 {@code generateName} 撞唯一键时
 * 会静默换随机名重建，线上因此留下「同一 {@code postName + text} 却各持部分 signers」
 * 的分裂记录。修复后的写入已使用确定性 name，但存量记录不会自己合并，需要一次清理。</p>
 *
 * <p>分组键与 {@link HighlightsEndpoint#deterministicName(String, String)} 完全一致
 * （{@code hl-} + SHA-256(postName + '\0' + text) 前 40 位 hex），保证清理出来的
 * canonical 记录正好是后续写入会命中的那条。</p>
 *
 * <p>合并规则：
 * <ul>
 *   <li>组内已有确定性 name 记录 → 以它为 canonical，合并其它记录的 signers 后删除冗余；</li>
 *   <li>组内全是旧随机名 → 以 creationTimestamp 最早的记录为内容基底，新建确定性 name
 *       记录（合并全组 signers）后删除旧记录；新建撞唯一键时按 findOrCreate 相同的退避重查。</li>
 * </ul>
 *
 * <p>并发安全：合并走「重取最新 → 并集 → 更新（乐观锁重试）」，删除前再重取一次并确认
 * 该记录的 signers 已被 canonical 全部覆盖，最多重试
 * {@value #ABSORB_MAX_ATTEMPTS} 次，避免与并发 submit/cancel 抢写时丢签名。</p>
 *
 * @since 0.0.7
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class HighlightSplitCleaner {

    /** 冗余记录「吸收 + 删除」的最大轮次（并发写入时重新吸收）。 */
    static final int ABSORB_MAX_ATTEMPTS = 3;
    /** 存量清理每批处理的记录数，避免一次 listAll 全量分组占满内存。 */
    static final int CLEAN_BATCH_SIZE = 500;

    private final ReactiveExtensionClient client;

    /** 同一进程内防止插件重复启动导致任务并发执行。 */
    private final AtomicBoolean running = new AtomicBoolean(false);
    /** 插件 stop 时置位：每次删改前都检查，已派发的批次也不会继续写（HALO-099）。 */
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    /** 快速停启时上一轮尚未结束，本轮排队补跑，避免整轮清理缺失（HALO-270）。 */
    private final AtomicBoolean rerunRequested = new AtomicBoolean(false);
    /** 代次号：stop/start 各自递增，旧代次已派发的异步任务不会在新周期写库（HALO-099/270/313）。 */
    private final AtomicLong generation = new AtomicLong(0);
    /** 补跑订阅句柄：纳入 stop dispose，避免停插件后补跑仍执行（HALO-270）。 */
    private volatile reactor.core.Disposable rerunTask;

    /** 插件 start 时复位 stopped 并换新代次，使同 bean 停启后清理能再跑一轮（HALO-099/270/313）。 */
    public void start() {
        stopped.set(false);
        generation.incrementAndGet();
        // 上一轮若仍在执行，保留/登记补跑请求，由旧任务 doFinally 转交新代次（HALO-345）
        if (running.get()) {
            rerunRequested.set(true);
        } else {
            rerunRequested.set(false);
        }
    }

    /** 插件停用/卸载时调用，立即阻止后续批次的删改派发。 */
    public void stop() {
        stopped.set(true);
        generation.incrementAndGet();
        rerunRequested.set(false);
        var pending = rerunTask;
        rerunTask = null;
        if (pending != null && !pending.isDisposed()) {
            pending.dispose();
        }
    }

    private boolean active(long gen) {
        return !stopped.get() && generation.get() == gen;
    }

    /** 包级可见，供单测确认补跑轮次已结束。 */
    boolean isRunning() {
        return running.get();
    }

    /**
     * 执行一次去重。第二次运行应当零改动（幂等）。
     * 按页取实体而非 listAllNames + 逐条 fetch，消除 N+1 与全量内存尖峰（HALO-099）。
     */
    public Mono<CleanupResult> runOnce() {
        var gen = generation.get();
        if (!active(gen)) {
            log.info("划线去重任务已停止，跳过本次触发");
            return Mono.just(CleanupResult.zero());
        }
        if (!running.compareAndSet(false, true)) {
            // 上一轮仍在执行：排队补跑，不丢整轮清理（HALO-270）
            rerunRequested.set(true);
            log.info("划线去重任务正在执行，已排队补跑");
            return Mono.just(CleanupResult.zero());
        }
        return scanAfter(null, 0, gen)
            .doOnSuccess(result -> {
                if (!result.isNoop()) {
                    log.info("划线去重完成：{}", result);
                }
            })
            .doOnError(error -> log.warn("划线去重任务失败（不影响插件运行）", error))
            .doFinally(signal -> {
                running.set(false);
                if (rerunRequested.compareAndSet(true, false)) {
                    long currentGen = generation.get();
                    if (active(currentGen)) {
                        scheduleRerun();
                    } else if (!stopped.get()) {
                        // 代次已变（stop→start 且旧任务当时仍在跑）：把补跑转交新代次，
                        // 绝不在 doFinally 里吞掉 rerunRequested（HALO-345/270）
                        rerunRequested.set(true);
                        scheduleRerun();
                    }
                }
            });
    }

    private void scheduleRerun() {
        var task = reactor.core.publisher.Mono.defer(() -> runOnce())
            .delaySubscription(java.time.Duration.ofMillis(20))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .subscribe(result -> log.info("划线去重补跑完成：{}", result),
                error -> log.warn("划线去重补跑失败", error));
        rerunTask = task;
    }

    /** 以 metadata.name 为游标逐页分页扫描：删除不会让游标左移漏项，也不是全量 listAll（HALO-099）。 */
    private Mono<CleanupResult> scanAfter(String cursor, int scannedBatches, long gen) {
        if (!active(gen) || scannedBatches >= 10_000) {
            return Mono.just(CleanupResult.zero());
        }
        var options = cursor == null
            ? new ListOptions()
            : ListOptions.builder()
                .andQuery(run.halo.app.extension.index.query.Queries.greaterThan(
                    "metadata.name", cursor))
                .build();
        return client.listBy(Highlight.class, options,
                run.halo.app.extension.PageRequestImpl.of(1, CLEAN_BATCH_SIZE,
                    Sort.by(Sort.Order.asc("metadata.name"))))
            .flatMap(result -> {
                var items = result.getItems() == null ? List.<Highlight>of() : result.getItems();
                if (items.isEmpty() || !active(gen)) {
                    return Mono.just(CleanupResult.zero());
                }
                var last = items.get(items.size() - 1).getMetadata().getName();
                var mergeable = items.stream().filter(HighlightSplitCleaner::mergeable).toList();
                return cleanBatch(mergeable, gen)
                    .flatMap(batchResult -> items.size() < CLEAN_BATCH_SIZE
                        ? Mono.just(batchResult)
                        : scanAfter(last, scannedBatches + 1, gen).map(batchResult::plus));
            })
            .defaultIfEmpty(CleanupResult.zero());
    }

    private Mono<CleanupResult> cleanBatch(List<Highlight> batch, long gen) {
        var grouped = new java.util.LinkedHashMap<String, List<Highlight>>();
        for (var highlight : batch) {
            grouped.computeIfAbsent(deterministicNameOf(highlight), k -> new ArrayList<>())
                .add(highlight);
        }
        return Flux.fromIterable(grouped.entrySet())
            .flatMap(entry -> {
                if (!active(gen)) {
                    return Mono.just(CleanupResult.zero());
                }
                var local = entry.getValue();
                var canonicalName = entry.getKey();
                // 单条且已是确定性命名的记录：已是终态，无需查询/写入（幂等重跑靠这里跳过）
                if (local.size() == 1 && canonicalName.equals(nameOf(local.get(0)))) {
                    return Mono.just(CleanupResult.zero());
                }
                var sample = local.get(0).getSpec();
                // 组内记录可能跨批/被并发修改，按 postName+text 索引取全组再合并（有界）
                return client.listAll(Highlight.class,
                        HighlightsEndpoint.byPostAndTextQuery(sample.getPostName(), sample.getText()),
                        Sort.unsorted())
                    .collectList()
                    .map(full -> full.isEmpty() ? local : full)
                    .flatMap(full -> !active(gen)
                        ? Mono.just(CleanupResult.zero())
                        : cleanGroup(canonicalName, full, gen))
                    .onErrorResume(error -> {
                        log.warn("划线去重失败 key={}", canonicalName, error);
                        return Mono.just(CleanupResult.zero());
                    });
            }, 4)
            .reduce(CleanupResult.zero(), CleanupResult::plus);
    }

    private static boolean mergeable(Highlight highlight) {
        var spec = highlight.getSpec();
        return highlight.getMetadata() != null
            && highlight.getMetadata().getName() != null
            && spec != null
            && !isBlank(spec.getPostName())
            && !isBlank(spec.getText());
    }

    private static String deterministicNameOf(Highlight highlight) {
        return HighlightsEndpoint.deterministicName(
            highlight.getSpec().getPostName(), highlight.getSpec().getText());
    }

    private Mono<CleanupResult> cleanGroup(String canonicalName, Collection<Highlight> records,
        long gen) {
        var list = new ArrayList<>(records);
        var canonical = list.stream()
            .filter(highlight -> canonicalName.equals(nameOf(highlight)))
            .findFirst()
            .orElse(null);
        if (canonical == null) {
            // 全组都是旧随机名：以最早记录为基底重建确定性 name 记录。
            return rebuildGroup(canonicalName, list, gen);
        }
        var redundants = list.stream()
            .filter(highlight -> !canonicalName.equals(nameOf(highlight)))
            .toList();
        if (redundants.isEmpty()) {
            // 只有一条确定性记录：已是终态，不产生任何写操作（幂等重跑走这里）。
            return Mono.just(CleanupResult.zero());
        }
        return mergeSigners(canonicalName, unionSigners(redundants), gen)
            .flatMap(merged -> absorbAll(canonicalName, redundants, gen))
            // canonical 在扫描后被并发删掉了：退回重建路径。
            .switchIfEmpty(Mono.defer(() -> rebuildGroup(canonicalName, list, gen)));
    }

    private Mono<CleanupResult> rebuildGroup(String canonicalName, List<Highlight> records,
        long gen) {
        var base = records.stream().min(EARLIEST_FIRST).orElseThrow();
        var signers = unionSigners(records);
        var candidate = newCanonical(canonicalName, base, signers);
        return createCanonical(canonicalName, candidate, signers,
                HighlightsEndpoint.CREATE_CONFLICT_RETRIES, gen)
            .flatMap(created -> absorbAll(canonicalName, records, gen)
                .map(result -> new CleanupResult(1, created ? 1 : 0, result.deleted())))
            .switchIfEmpty(Mono.defer(() -> absorbAll(canonicalName, records, gen)
                .map(result -> new CleanupResult(1, 0, result.deleted()))));
    }

    /**
     * 新建确定性记录；撞唯一键（并发 submit 抢先创建）时退避后重查，
     * 命中则直接并入对方记录——与 {@code findOrCreate} 同一套恢复策略。
     *
     * @return true=本次真实新建了 canonical，false=复用了并发对手已建记录
     */
    private Mono<Boolean> createCanonical(String canonicalName, Highlight candidate,
        Set<String> signers, int remainingRetries, long gen) {
        if (!active(gen)) {
            return Mono.just(false);
        }
        return client.create(candidate)
            .flatMap(created -> mergeSigners(canonicalName, signers, gen).thenReturn(true))
            .onErrorResume(HighlightsEndpoint::isCreateConflict, error -> {
                if (remainingRetries <= 0 || !active(gen)) {
                    return Mono.error(error);
                }
                return Mono.delay(HighlightsEndpoint.CREATE_CONFLICT_BACKOFF)
                    .then(Mono.defer(() -> client.fetch(Highlight.class, canonicalName)))
                    .flatMap(existing -> mergeSigners(canonicalName, signers, gen).thenReturn(false))
                    .switchIfEmpty(Mono.defer(() -> createCanonical(canonicalName, candidate,
                        signers, remainingRetries - 1, gen)));
            });
    }

    /** 把冗余记录的 signers 吸收进 canonical，按真实删除数统计（HALO-318）。 */
    private Mono<CleanupResult> absorbAll(String canonicalName, List<Highlight> redundants,
        long gen) {
        return Flux.fromIterable(redundants)
            .map(HighlightSplitCleaner::nameOf)
            .filter(name -> !canonicalName.equals(name))
            .concatMap(name -> absorbAndDelete(canonicalName, name, ABSORB_MAX_ATTEMPTS, gen))
            .reduce(0, Integer::sum)
            // 按真实删除数计组数与删除数，避免冗余已消失时高报 groups（HALO-318）
            .map(deleted -> new CleanupResult(deleted > 0 ? 1 : 0, 0, deleted));
    }

    /**
     * 吸收一条冗余记录并删除。删除前重取最新状态：若并发 submit 又写了新签名，
     * 重新吸收一轮；轮次耗尽则保留该记录（宁可留着稍后再清，也不丢签名）。
     *
     * @return 1=真实删除成功，0=未删除
     */
    private Mono<Integer> absorbAndDelete(String canonicalName, String redundantName,
        int remaining, long gen) {
        if (!active(gen)) {
            return Mono.just(0);
        }
        return client.fetch(Highlight.class, redundantName)
            .switchIfEmpty(Mono.empty())
            .flatMap(redundant -> mergeSigners(canonicalName, signersOf(redundant), gen)
                .flatMap(canonical -> !active(gen)
                    ? Mono.<Integer>just(0)
                    : client.fetch(Highlight.class, redundantName)
                    .flatMap(latest -> {
                        if (!active(gen)) {
                            return Mono.just(0);
                        }
                        if (!signersOf(canonical).containsAll(signersOf(latest))) {
                            return remaining <= 0
                                ? Mono.<Integer>just(0)
                                : absorbAndDelete(canonicalName, redundantName, remaining - 1, gen);
                        }
                        return client.delete(latest).thenReturn(1);
                    })
                    .switchIfEmpty(Mono.just(0))))
            .defaultIfEmpty(0);
    }

    /**
     * 把 {@code incoming} 并进 canonical 的 signers。无新增时不写库，
     * 这是「第二次运行零改动」的关键；乐观锁冲突沿用既有重试口径。
     */
    private Mono<Highlight> mergeSigners(String canonicalName, Set<String> incoming, long gen) {
        var additions = incoming == null ? Set.<String>of() : new LinkedHashSet<>(incoming);
        return Mono.defer(() -> {
            if (!active(gen)) {
                return Mono.empty();
            }
            return client.fetch(Highlight.class, canonicalName)
                .flatMap(latest -> {
                    if (!active(gen)) {
                        return Mono.just(latest);
                    }
                    var spec = latest.getSpec();
                    if (spec == null) {
                        return Mono.just(latest);
                    }
                    var merged = spec.getSigners() == null
                        ? new LinkedHashSet<String>() : new LinkedHashSet<>(spec.getSigners());
                    if (!merged.addAll(additions)) {
                        return Mono.just(latest);
                    }
                    spec.setSigners(merged);
                    return client.update(latest);
                });
        })
            .retryWhen(Retry.backoff(3, Duration.ofMillis(100))
                .filter(HighlightsEndpoint::isOptimisticLockFailure));
    }

    private static Highlight newCanonical(String name, Highlight base, Set<String> signers) {
        var highlight = new Highlight();
        var metadata = new Metadata();
        metadata.setName(name);
        highlight.setMetadata(metadata);

        var baseSpec = base.getSpec();
        var spec = new Highlight.HighlightSpec();
        spec.setPostName(baseSpec.getPostName());
        spec.setText(baseSpec.getText());
        spec.setStart(baseSpec.getStart());
        spec.setEnd(baseSpec.getEnd());
        spec.setCreatedAt(baseSpec.getCreatedAt() == null
            ? Instant.now().toString() : baseSpec.getCreatedAt());
        spec.setSigners(new LinkedHashSet<>(signers));
        highlight.setSpec(spec);
        return highlight;
    }

    private static Set<String> unionSigners(Collection<Highlight> records) {
        var union = new LinkedHashSet<String>();
        records.forEach(highlight -> union.addAll(signersOf(highlight)));
        return union;
    }

    private static Set<String> signersOf(Highlight highlight) {
        var spec = highlight.getSpec();
        return spec == null || spec.getSigners() == null
            ? Set.of() : new LinkedHashSet<>(spec.getSigners());
    }

    private static String nameOf(Highlight highlight) {
        return highlight.getMetadata() == null ? null : highlight.getMetadata().getName();
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    /** creationTimestamp 最早者优先；缺失时间戳的排最后，同刻按 name 稳定排序。 */
    private static final Comparator<Highlight> EARLIEST_FIRST = Comparator
        .comparing((Highlight highlight) -> highlight.getMetadata().getCreationTimestamp(),
            Comparator.nullsLast(Comparator.naturalOrder()))
        .thenComparing(HighlightSplitCleaner::nameOf,
            Comparator.nullsLast(Comparator.naturalOrder()));

    /** 一次运行的结果，用于日志与单测断言。 */
    public record CleanupResult(int groups, int created, int deleted) {

        public static CleanupResult zero() {
            return new CleanupResult(0, 0, 0);
        }

        CleanupResult plus(CleanupResult other) {
            return new CleanupResult(groups + other.groups, created + other.created,
                deleted + other.deleted);
        }

        boolean isNoop() {
            return groups == 0 && created == 0 && deleted == 0;
        }
    }
}
