package run.halo.signature;

import static org.springdoc.core.fn.builders.apiresponse.Builder.responseBuilder;
import static org.springdoc.webflux.core.fn.SpringdocRouteBuilder.route;
import static run.halo.app.extension.index.query.Queries.and;
import static run.halo.app.extension.index.query.Queries.equal;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;

import org.apache.commons.lang3.StringUtils;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;

import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.ratelimiter.RateLimiterRegistry;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import io.github.resilience4j.reactor.ratelimiter.operator.RateLimiterOperator;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;
import run.halo.app.core.extension.endpoint.CustomEndpoint;
import run.halo.app.extension.GroupVersion;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.extension.router.selector.FieldSelector;
import run.halo.app.plugin.ApiVersion;

/**
 * 全网划线公开 API。
 *
 * <p>暴露给主题 {@code highlight.js} / {@code site-search.js} 的三个操作：
 * <ul>
 *   <li>{@code GET  /plugins/PluginPostSignature/highlights?postName=X} —— 查询某篇的全部划线；</li>
 *   <li>{@code POST /plugins/PluginPostSignature/highlights} —— 提交一条划线（相同文本合并计数）；</li>
 *   <li>{@code POST /plugins/PluginPostSignature/highlights/cancel} —— 取消自己那一份计数。</li>
 * </ul>
 *
 * <p>写接口是匿名的（游客也能划线），因此做了两层防御：
 * <ol>
 *   <li>输入边界：文本长度、偏移量范围、sign 长度都收敛到合理上限；</li>
 *   <li>频率限制（0.0.4）：写操作按 IP 每分钟 {@value #WRITE_LIMIT_PER_MINUTE} 次、
 *       全局每分钟 {@value #WRITE_GLOBAL_LIMIT_PER_MINUTE} 次，防止脚本灌爆扩展存储。</li>
 * </ol>
 *
 * <p>存储读写走 {@code spec.postName}/{@code spec.text} 索引（见
 * {@link PostSignaturePlugin#start()}），更新带乐观锁冲突重试，避免并发提交 500。
 *
 * @since 0.0.3
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ApiVersion("api.plugin.halo.run/v1alpha1")
public class HighlightsEndpoint implements CustomEndpoint {

    private static final int MAX_TEXT_LENGTH = 4000;
    /** sign 至少 128-bit 随机（base64url 22 字符 / 十六进制 32 字符），与主题侧一致（HALO-111）。 */
    private static final int MIN_SIGN_LENGTH = 22;
    private static final int MAX_SIGN_LENGTH = 64;
    private static final int MAX_POST_NAME_LENGTH = 200;
    private static final int MAX_SIGNERS = 50000;
    /** 划线偏移上限（文章正文长度上限内），防止 end=Integer.MAX_VALUE 之类的灌水。 */
    private static final int MAX_OFFSET = 2_000_000;
    /** 单篇划线列表每页条数默认值与上限，防止单篇划线过多时一次全量返回。 */
    private static final int DEFAULT_PAGE_SIZE = 200;
    private static final int MAX_PAGE_SIZE = 500;
    /** 旧数组形状 GET 的硬上限：最多 2 页 × 500 = 1000 条，杜绝匿名一次拉 25000 条（HALO-098/315）。 */
    private static final int LEGACY_MAX_PAGES = 2;
    private static final int LEGACY_PAGE_SIZE = 500;
    /** 公开 GET 读限流：IP 60/分钟；全局只对「旧形状全量拉取」计数且阈值按站点量级放宽，
     *  避免主题每篇文章页拉划线时正常流量打满全站 429（HALO-098/315/346）。 */
    static final int READ_LIMIT_PER_MINUTE = 60;
    static final int READ_GLOBAL_LIMIT_PER_MINUTE = 3000;
    private static final String GLOBAL_READ_LIMITER_NAME = "highlight-read-global";
    private static final RateLimiterConfig READ_IP_LIMITER_CONFIG = RateLimiterConfig.custom()
        .limitForPeriod(READ_LIMIT_PER_MINUTE)
        .limitRefreshPeriod(Duration.ofMinutes(1))
        .timeoutDuration(Duration.ZERO)
        .build();
    private static final RateLimiterConfig READ_GLOBAL_LIMITER_CONFIG = RateLimiterConfig.custom()
        .limitForPeriod(READ_GLOBAL_LIMIT_PER_MINUTE)
        .limitRefreshPeriod(Duration.ofMinutes(1))
        .timeoutDuration(Duration.ZERO)
        .build();

    /** 单个 IP 每分钟可执行的写操作次数。 */
    static final int WRITE_LIMIT_PER_MINUTE = 10;
    /** 全局每分钟写操作上限，兜底防 XFF 伪造绕过单 IP 限制。 */
    static final int WRITE_GLOBAL_LIMIT_PER_MINUTE = 60;
    /** 全局限流器名。 */
    private static final String GLOBAL_LIMITER_NAME = "highlight-write-global";
    /** 单 IP 限流器超过这个数量时清理一次闲置项，防止注册表无限增长。 */
    private static final int LIMITER_PRUNE_THRESHOLD = 500;
    /** 闲置超过这个毫秒数的单 IP 限流器会被清理。 */
    private static final long LIMITER_IDLE_MS = Duration.ofMinutes(10).toMillis();
    /** find-or-create 撞创建冲突后的重试次数与间隔（冲突后重查复用已有记录）。 */
    static final int CREATE_CONFLICT_RETRIES = 2;
    static final Duration CREATE_CONFLICT_BACKOFF = Duration.ofMillis(100);

    /**
     * submit 的 addSigner 更新：乐观锁冲突重试次数与 50~100ms 退避。
     * 与 cancel 共用 persistWithRetry 不同，这里对「记录被并发删除」还有一次重建补救。
     */
    private static final int SIGNER_UPDATE_RETRIES = 3;
    private static final Duration SIGNER_UPDATE_BACKOFF = Duration.ofMillis(50);
    private static final Duration SIGNER_UPDATE_BACKOFF_MAX = Duration.ofMillis(100);

    private static final RateLimiterConfig WRITE_IP_LIMITER_CONFIG = RateLimiterConfig.custom()
        .limitForPeriod(WRITE_LIMIT_PER_MINUTE)
        .limitRefreshPeriod(Duration.ofMinutes(1))
        .timeoutDuration(Duration.ZERO)
        .build();
    private static final RateLimiterConfig WRITE_GLOBAL_LIMITER_CONFIG = RateLimiterConfig.custom()
        .limitForPeriod(WRITE_GLOBAL_LIMIT_PER_MINUTE)
        .limitRefreshPeriod(Duration.ofMinutes(1))
        .timeoutDuration(Duration.ZERO)
        .build();

    private final ReactiveExtensionClient client;
    private final RateLimiterRegistry rateLimiterRegistry;

    private final Set<String> limiterNames = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<String, Long> limiterLastUsed = new ConcurrentHashMap<>();

    @Override
    public RouterFunction<ServerResponse> endpoint() {
        final var tag = "api.plugin.halo.run/v1alpha1/Highlight";
        return route()
            .GET("/plugins/PluginPostSignature/highlights", this::listHighlights,
                builder -> builder.operationId("ListHighlights")
                    .description("List all highlights of a post (public, anonymous readable)")
                    .tag(tag))
            .POST("/plugins/PluginPostSignature/highlights", this::submitHighlight,
                builder -> builder.operationId("SubmitHighlight")
                    .description("Submit a highlight; identical text is merged and counted")
                    .tag(tag))
            .POST("/plugins/PluginPostSignature/highlights/cancel", this::cancelHighlight,
                builder -> builder.operationId("CancelHighlight")
                    .description("Remove one anonymous signer from a highlight")
                    .tag(tag))
            .build();
    }

    @Override
    public GroupVersion groupVersion() {
        return GroupVersion.parseAPIVersion("api.plugin.halo.run/v1alpha1");
    }

    @PreDestroy
    void cleanup() {
        limiterNames.forEach(rateLimiterRegistry::remove);
        limiterNames.clear();
        limiterLastUsed.clear();
    }

    // 包级可见：仅供同包单测调用，公开路由与契约不变
    Mono<ServerResponse> listHighlights(ServerRequest request) {
        var postName = request.queryParam("postName").orElse("");
        if (postName.isBlank() || postName.length() > MAX_POST_NAME_LENGTH) {
            return badRequest("postName 参数缺失或非法");
        }
        boolean paged = request.queryParam("page").isPresent()
            || request.queryParam("size").isPresent();
        int page = parsePositiveInt(request.queryParam("page").orElse("1"), 1);
        int size = Math.min(MAX_PAGE_SIZE,
            parsePositiveInt(request.queryParam("size").orElse(String.valueOf(DEFAULT_PAGE_SIZE)),
                DEFAULT_PAGE_SIZE));
        // 文章必须已发布且公开未删除，草稿/私密/已删文章一律 400「文章不存在」，避免存在性探测（HALO-098/173/256）
        return requirePublicPublishedPost(postName)
            .switchIfEmpty(Mono.defer(() -> paged
                ? listPage(postName, page, size)
                : listAllPages(postName)))
            .onErrorResume(error -> {
                log.error("查询划线失败 postName={}", postName, error);
                return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(Map.of("title", "服务暂不可用", "detail", "查询划线失败，请稍后再试"));
            })
            .transformDeferred(paged ? java.util.function.UnaryOperator.identity()
                : RateLimiterOperator.of(globalReadLimiter()))
            .transformDeferred(RateLimiterOperator.of(readLimiterFor(request, postName)))
            .onErrorResume(RequestNotPermitted.class, e -> tooManyRequests(
                "查询划线过于频繁，请稍后再试"));
    }

    private RateLimiter globalReadLimiter() {
        limiterNames.add(GLOBAL_READ_LIMITER_NAME);
        return rateLimiterRegistry.rateLimiter(GLOBAL_READ_LIMITER_NAME, READ_GLOBAL_LIMITER_CONFIG);
    }

    private RateLimiter readLimiterFor(ServerRequest request, String postName) {
        var ip = clientIp(request);
        String bucket = ip;
        if ("unknown".equalsIgnoreCase(ip)) {
            // 解析不出 IP 时按请求特征分桶，避免反代配置异常导致全员共用一个 unknown 桶（HALO-346）
            var ua = request.headers() == null ? null : request.headers().firstHeader("User-Agent");
            var seed = String.valueOf(postName) + "|" + String.valueOf(ua);
            bucket = "unknown-" + (Math.floorMod(seed.hashCode(), 16) + 1);
            warnUnknownIpThrottled();
        }
        var name = "highlight-read-ip-" + bucket;
        limiterNames.add(name);
        limiterLastUsed.put(name, System.currentTimeMillis());
        pruneLimitersIfNeeded();
        return rateLimiterRegistry.rateLimiter(name, READ_IP_LIMITER_CONFIG);
    }

    private volatile long lastUnknownIpWarnAt = 0;

    private void warnUnknownIpThrottled() {
        long now = System.currentTimeMillis();
        if (now - lastUnknownIpWarnAt > Duration.ofMinutes(5).toMillis()) {
            lastUnknownIpWarnAt = now;
            log.warn("划线读取无法解析客户端 IP，已按特征分桶并放宽共桶影响，请检查反代转发头配置");
        }
    }

    /**
     * 校验文章状态：返回空流表示通过，返回 400 响应表示拒绝。
     * 不把错误吞成空完成，避免草稿/私密/不存在文章仍可匿名读划线（HALO-256）。
     */
    private Mono<ServerResponse> requirePublicPublishedPost(String postName) {
        return client.fetch(run.halo.app.core.extension.content.Post.class, postName)
            .filter(HighlightsEndpoint::isPublicPublishedPost)
            .hasElement()
            .flatMap(present -> present
                ? Mono.<ServerResponse>empty()
                : badRequest("文章不存在"))
            .onErrorResume(error -> {
                log.warn("查询文章发布状态失败，按服务暂不可用处理 postName={}", postName, error);
                return ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(Map.of("title", "服务暂不可用", "detail", "查询文章状态失败，请稍后再试"));
            });
    }

    /** 服务端分页 + 元信息（HALO-170）：按 spec.start + metadata.name 索引排序。 */
    private Mono<ServerResponse> listPage(String postName, int page, int size) {
        var sort = Sort.by(Sort.Order.asc("spec.start"), Sort.Order.asc("metadata.name"));
        var pageRequest = run.halo.app.extension.PageRequestImpl.of(page, size, sort);
        return client.listBy(Highlight.class, byPostAndTextQuery(postName, null), pageRequest)
            .flatMap(result -> {
                var items = result.getItems() == null
                    ? List.<HighlightView>of()
                    : result.getItems().stream().map(this::toView).toList();
                var total = result.getTotal();
                boolean hasMore = (long) page * size < total;
                return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                    .header("X-Highlight-Total", String.valueOf(total))
                    .header("X-Highlight-HasMore", String.valueOf(hasMore))
                    .bodyValue(new HighlightPage(items, total, page, size, hasMore));
            });
    }

    /**
     * 旧主题（site-search.js 按数组解析）兼容路径：硬上限 {@value #LEGACY_MAX_PAGES} 页
     * （每页 {@value #LEGACY_PAGE_SIZE} 条），附真实总数 X-Highlight-Total 与
     * X-Highlight-Truncated 截断信号，不再无上限拉齐 25000 条（HALO-098/170/315）。
     */
    private Mono<ServerResponse> listAllPages(String postName) {
        var sort = Sort.by(Sort.Order.asc("spec.start"), Sort.Order.asc("metadata.name"));
        return fetchLegacyPages(postName, sort)
            .flatMap(result -> {
                var items = result.items().stream().map(this::toView).toList();
                return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                    .header("X-Highlight-Total", String.valueOf(result.total()))
                    .header("X-Highlight-HasMore", String.valueOf(result.hasMore()))
                    .header("X-Highlight-Truncated", String.valueOf(result.hasMore()))
                    .bodyValue(items);
            });
    }

    private record AllPages(java.util.List<Highlight> items, long total, boolean hasMore) {}

    private Mono<AllPages> fetchLegacyPages(String postName, Sort sort) {
        return client.listBy(Highlight.class, byPostAndTextQuery(postName, null),
                run.halo.app.extension.PageRequestImpl.of(1, LEGACY_PAGE_SIZE, sort))
            .flatMap(first -> {
                var collected = new java.util.ArrayList<>(first.getItems() == null
                    ? List.<Highlight>of() : first.getItems());
                var total = first.getTotal();
                if (total <= collected.size() || LEGACY_MAX_PAGES <= 1) {
                    return Mono.just(new AllPages(collected, total, false));
                }
                return client.listBy(Highlight.class, byPostAndTextQuery(postName, null),
                        run.halo.app.extension.PageRequestImpl.of(2, LEGACY_PAGE_SIZE, sort))
                    .map(second -> {
                        if (second.getItems() != null) {
                            collected.addAll(second.getItems());
                        }
                        return new AllPages(collected, total, total > collected.size());
                    });
            });
    }

    // 包级可见（原 private）：仅供同包单测调用，公开路由与契约不变
    Mono<ServerResponse> submitHighlight(ServerRequest request) {
        return request.bodyToMono(SubmitRequest.class)
            .flatMap(this::validateSubmit)
            .flatMap(req -> addSignerWithRetry(req.postName, req.text, req.sign, req.start, req.end)
                .map(saved -> Map.of("name", saved.getMetadata().getName())))
            .flatMap(body -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body))
            .onErrorResume(IllegalArgumentException.class, e -> badRequest(e.getMessage()))
            .onErrorResume(SnapshotUnavailableException.class,
                e -> ServerResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(Map.of("title", "服务暂不可用", "detail", "读取文章正文快照失败，请稍后再试")))
            .transformDeferred(RateLimiterOperator.of(globalWriteLimiter()))
            /* 顺序不能反（HALO-203）：后应用的限流器在更外层先执行——IP 限流必须先于全站限流
               扣配额，否则单 IP 每次被 IP 限流拒绝前都已消耗一个全站配额，60 次就能把全站打满。 */
            .transformDeferred(RateLimiterOperator.of(writeLimiterFor(request)))
            .onErrorResume(RequestNotPermitted.class, e -> tooManyRequests());
    }

    // 包级可见（原 private）：仅供同包单测调用，公开路由与契约不变
    Mono<ServerResponse> cancelHighlight(ServerRequest request) {
        return request.bodyToMono(CancelRequest.class)
            .flatMap(this::validateCancel)
            .flatMap(req -> client.fetch(Highlight.class, req.name)
                .flatMap(highlight -> {
                    if (highlight.getSpec() == null) {
                        return Mono.error(new IllegalArgumentException("划线数据异常"));
                    }
                    return persistWithRetry(highlight.getMetadata().getName(),
                            spec -> {
                                removeSigner(spec, req.sign);
                                return spec;
                            })
                        .flatMap(updated -> {
                            var signers = updated.getSpec().getSigners();
                            if (signers != null && !signers.isEmpty()) {
                                // 携带本次真正移除的 sign，供主题按 removedSign 精确停试（HALO-276）
                                return Mono.just(Map.<String, Object>of(
                                    "removed", false, "removedSign", req.sign));
                            }
                            return deleteIfStillEmpty(updated, req.sign);
                        });
                })
                .defaultIfEmpty(Map.<String, Object>of("removed", true)))
            .flatMap(body -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body))
            .onErrorResume(IllegalArgumentException.class, e -> badRequest(e.getMessage()))
            .transformDeferred(RateLimiterOperator.of(globalWriteLimiter()))
            .transformDeferred(RateLimiterOperator.of(writeLimiterFor(request)))
            .onErrorResume(RequestNotPermitted.class, e -> tooManyRequests());
    }

    /* ---------- 频率限制 ---------- */

    private RateLimiter globalWriteLimiter() {
        limiterNames.add(GLOBAL_LIMITER_NAME);
        return rateLimiterRegistry.rateLimiter(GLOBAL_LIMITER_NAME, WRITE_GLOBAL_LIMITER_CONFIG);
    }

    private RateLimiter writeLimiterFor(ServerRequest request) {
        var name = "highlight-write-ip-" + clientIp(request);
        limiterNames.add(name);
        limiterLastUsed.put(name, System.currentTimeMillis());
        pruneLimitersIfNeeded();
        return rateLimiterRegistry.rateLimiter(name, WRITE_IP_LIMITER_CONFIG);
    }

    private void pruneLimitersIfNeeded() {
        if (limiterNames.size() <= LIMITER_PRUNE_THRESHOLD) {
            return;
        }
        long now = System.currentTimeMillis();
        limiterLastUsed.forEach((name, lastUsed) -> {
            if (now - lastUsed > LIMITER_IDLE_MS) {
                limiterLastUsed.remove(name);
                if (limiterNames.remove(name)) {
                    rateLimiterRegistry.remove(name);
                }
            }
        });
    }

    private static String clientIp(ServerRequest request) {
        return ClientIpUtils.of(request);
    }

    private static Mono<ServerResponse> tooManyRequests() {
        return tooManyRequests("划线操作过于频繁，请稍后再试");
    }

    private static Mono<ServerResponse> tooManyRequests(String detail) {
        return ServerResponse.status(HttpStatus.TOO_MANY_REQUESTS)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of(
                "title", "请求过于频繁",
                "detail", detail,
                "status", HttpStatus.TOO_MANY_REQUESTS.value()));
    }

    /* ---------- 校验 ---------- */

    private Mono<SubmitRequest> validateSubmit(SubmitRequest req) {
        if (req == null || isBlank(req.postName) || req.postName.length() > MAX_POST_NAME_LENGTH) {
            return Mono.error(new IllegalArgumentException("postName 缺失或非法"));
        }
        if (isBlank(req.text) || req.text.length() > MAX_TEXT_LENGTH) {
            return Mono.error(new IllegalArgumentException("text 缺失或超长"));
        }
        if (isBlank(req.sign) || req.sign.length() < MIN_SIGN_LENGTH
            || req.sign.length() > MAX_SIGN_LENGTH
            || !req.sign.matches("[A-Za-z0-9_-]+")
            || !hasSufficientSignEntropy(req.sign)) {
            // 客户端自选 sign 必须有 ≥128-bit 熵：长度之外还拒重复/低多样性模式，
            // 避免 22 个相同字符之类轻易猜到他人 sign 取消其划线（HALO-111）
            return Mono.error(new IllegalArgumentException("sign 缺失或熵不足"));
        }
        if (req.start == null || req.end == null || req.start < 0 || req.end <= req.start
            || req.end > MAX_OFFSET) {
            return Mono.error(new IllegalArgumentException("start/end 偏移非法"));
        }
        // 偏移长度必须与文本长度一致，防止正文与偏移无关的灌水记录
        if (req.end - req.start != req.text.length()) {
            return Mono.error(new IllegalArgumentException("start/end 偏移与文本长度不一致"));
        }
        // 文章必须真实存在且已发布、公开、未删除（HALO-098/173）：草稿/私密/已删文章不可划线，
        // 统一返回「文章不存在」，不给草稿名探测当预言机；偏移还须落在正文长度内。
        return client.fetch(run.halo.app.core.extension.content.Post.class, req.postName)
            .filter(HighlightsEndpoint::isPublicPublishedPost)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("文章不存在")))
            .flatMap(post -> contentLengthBound(post)
                .map(bound -> {
                    if (req.end > bound) {
                        throw new IllegalArgumentException("start/end 偏移超出正文长度");
                    }
                    return req;
                }))
            .onErrorMap(error -> error instanceof IllegalArgumentException
                || error instanceof SnapshotUnavailableException ? error
                : new SnapshotUnavailableException(error))
            .thenReturn(req);
    }

    /**
     * 拒绝低熵模式：顺序串/键盘序/子串重复/高重复字符（HALO-111）。
     * 主题侧 sign 是 's' + 32 位随机十六进制（128-bit），对 hex 型放宽连重复与字符种类阈值，
     * 避免真随机 sign 被小概率误杀；确定性低熵模式仍然一律拒绝。
     */
    static boolean hasSufficientSignEntropy(String sign) {
        if (sign == null || sign.length() < MIN_SIGN_LENGTH) {
            return false;
        }
        var counts = new java.util.HashMap<Character, Integer>();
        int maxRun = 1;
        int run = 1;
        for (int i = 0; i < sign.length(); i++) {
            char ch = sign.charAt(i);
            counts.merge(ch, 1, Integer::sum);
            if (i > 0 && sign.charAt(i - 1) == ch) {
                run++;
                maxRun = Math.max(maxRun, run);
            } else {
                run = 1;
            }
        }
        var lower = sign.toLowerCase(java.util.Locale.ROOT);
        boolean hexLike = lower.matches("s?[0-9a-f]+");
        int minDistinct = hexLike ? 8 : 12;
        int maxAllowedRun = hexLike ? 8 : 4;
        int maxShareDivisor = hexLike ? 3 : 4;
        if (counts.size() < minDistinct || maxRun >= maxAllowedRun
            || counts.values().stream().anyMatch(count -> count * maxShareDivisor > sign.length())) {
            return false;
        }
        return !hasSequentialPattern(lower) && !hasRepeatedSubstring(lower);
    }

    /** 顺序串（ascii 升序/降序）与键盘序（qwerty / asdfgh / zxcvbn 正反向）检测。 */
    private static boolean hasSequentialPattern(String lower) {
        String[] keyboards = {"qwertyuiop", "asdfghjkl", "zxcvbnm", "0123456789abcdef",
            "abcdefghijklmnopqrstuvwxyz"};
        for (var row : keyboards) {
            for (int i = 0; i + 6 <= row.length(); i++) {
                var seq = row.substring(i, i + 6);
                if (lower.contains(seq) || lower.contains(new StringBuilder(seq).reverse().toString())) {
                    return true;
                }
            }
        }
        return false;
    }

    /** 长度 ≥4 的子串重复出现 ≥3 次说明是确定性拼接而非随机（HALO-111）。 */
    private static boolean hasRepeatedSubstring(String lower) {
        int len = lower.length();
        for (int unit = 4; unit <= Math.min(8, len / 3); unit++) {
            for (int start = 0; start + unit <= len; start++) {
                var token = lower.substring(start, start + unit);
                int first = lower.indexOf(token);
                int second = lower.indexOf(token, first + unit);
                if (second >= 0 && lower.indexOf(token, second + unit) >= 0) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean isPublicPublishedPost(run.halo.app.core.extension.content.Post post) {
        if (post == null || post.getSpec() == null) {
            return false;
        }
        var spec = post.getSpec();
        if (!Boolean.TRUE.equals(spec.getPublish()) || Boolean.TRUE.equals(spec.getDeleted())) {
            return false;
        }
        return spec.getVisible() == null
            || spec.getVisible() == run.halo.app.core.extension.content.Post.VisibleEnum.PUBLIC;
    }

    /**
     * 正文长度上界（HALO-269）：只取已发布正文对应的 release 快照 rawPatch 长度，
     * 绝不用 headSnapshot（未发布编辑可放大/缩小上界）；快照缺失或读取失败一律 fail-closed，
     * 不再退回 {@value #MAX_OFFSET} 过宽上界。
     */
    private Mono<Integer> contentLengthBound(run.halo.app.core.extension.content.Post post) {
        var spec = post.getSpec();
        var snapshotName = spec == null ? null : spec.getReleaseSnapshot();
        if (StringUtils.isBlank(snapshotName)) {
            // 快照缺失属服务端数据/读取异常，与「文章不存在」400 明确区分→503（HALO-269/098）
            return Mono.error(new SnapshotUnavailableException(
                new IllegalStateException("release snapshot missing")));
        }
        return client.fetch(run.halo.app.core.extension.content.Snapshot.class, snapshotName)
            .flatMap(snapshot -> {
                var snapSpec = snapshot.getSpec();
                var patch = snapSpec == null ? null : snapSpec.getRawPatch();
                if (patch == null
                    || (snapSpec.getSubjectRef() != null && post.getMetadata() != null
                        && post.getMetadata().getName() != null
                        && !post.getMetadata().getName()
                            .equals(snapSpec.getSubjectRef().getName()))) {
                    // 快照缺失/为空或 subjectRef 归属不符一律 503（HALO-269）
                    return Mono.error(new SnapshotUnavailableException(
                        new IllegalStateException("release snapshot missing or mismatched")));
                }
                return Mono.just(Math.min(MAX_OFFSET, renderedTextLength(patch)));
            })
            .switchIfEmpty(Mono.error(new SnapshotUnavailableException(
                new IllegalStateException("release snapshot not found"))))
            .onErrorMap(error -> error instanceof SnapshotUnavailableException ? error
                : new SnapshotUnavailableException(error));
    }

    /**
     * 主题 highlight.js 用 Range.toString()/content.textContent 计算偏移：
     * 包含 <style>/<script> 文本节点、不额外插入块级空白，但会解码 HTML 实体。
     * 这里按同样口径真解析标签（跳过注释、正确处理引号内 '>'），再用 Spring HtmlUtils
     * 解全部命名/数字实体，避免正则剥标签在属性值含 '>' 或实体时算错（HALO-269/348/098）。
     */
    static int renderedTextLength(String htmlPatch) {
        if (htmlPatch == null || htmlPatch.isEmpty()) {
            return 0;
        }
        var text = new StringBuilder();
        int i = 0;
        int n = htmlPatch.length();
        while (i < n) {
            char c = htmlPatch.charAt(i);
            if (c != '<') {
                text.append(c);
                i++;
                continue;
            }
            if (htmlPatch.startsWith("<!--", i)) {
                int end = htmlPatch.indexOf("-->", i + 4);
                i = end < 0 ? n : end + 3;
                continue;
            }
            if (htmlPatch.startsWith("<![", i)) {
                int end = htmlPatch.indexOf('>', i + 3);
                i = end < 0 ? n : end + 1;
                continue;
            }
            // 扫描完整标签，引号内的 '>' 不作为标签结束（HALO-348）
            char quote = 0;
            int j = i + 1;
            while (j < n) {
                char ch = htmlPatch.charAt(j);
                if (quote != 0) {
                    if (ch == quote) {
                        quote = 0;
                    }
                } else if (ch == '"' || ch == '\'') {
                    quote = ch;
                } else if (ch == '>') {
                    break;
                }
                j++;
            }
            i = Math.min(j + 1, n);
        }
        return org.springframework.web.util.HtmlUtils.htmlUnescape(text.toString()).length();
    }

    private static int parsePositiveInt(String raw, int fallback) {
        try {
            int value = Integer.parseInt(raw == null ? "" : raw.trim());
            return value > 0 ? value : fallback;
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private Mono<CancelRequest> validateCancel(CancelRequest req) {
        if (req == null || isBlank(req.name)) {
            return Mono.error(new IllegalArgumentException("name 缺失"));
        }
        if (isBlank(req.sign) || req.sign.length() > MAX_SIGN_LENGTH) {
            return Mono.error(new IllegalArgumentException("sign 缺失或非法"));
        }
        return Mono.just(req);
    }

    /* ---------- 存储操作 ---------- */

    static ListOptions byPostAndTextQuery(String postName, String text) {
        var options = new ListOptions();
        var postQuery = equal("spec.postName", postName);
        if (text == null) {
            options.setFieldSelector(FieldSelector.of(postQuery));
        } else {
            options.setFieldSelector(
                FieldSelector.of(and(postQuery, equal("spec.text", text))));
        }
        return options;
    }

    /**
     * 按 postName + text 找已存在的划线；不存在则新建（带 name 生成）。
     * 走 {@code spec.postName}/{@code spec.text} 索引，不再全表扫描。
     *
     * <p>find-or-create 是幂等的：新建使用由 {@code postName + text} 派生的确定性 name，
     * 并发首签时只有一个 create 能成功，其余撞存储唯一性冲突
     * （{@link DataIntegrityViolationException}）后重查索引并复用对方已创建的记录，
     * 不会产生重复划线（此前的随机 name 并发首签会各自建一条，计数被静默分裂）。
     */
    private Mono<Highlight> findOrCreate(String postName, String text, Integer start, Integer end) {
        return findOrCreate(postName, text, start, end, CREATE_CONFLICT_RETRIES);
    }

    private Mono<Highlight> findOrCreate(String postName, String text, Integer start, Integer end,
                                         int remainingRetries) {
        return findExisting(postName, text)
            .next()
            .switchIfEmpty(Mono.defer(() -> createNew(postName, text, start, end)
                .onErrorResume(HighlightsEndpoint::isCreateConflict, error -> {
                    if (remainingRetries <= 0) {
                        return Mono.error(error);
                    }
                    // 冲突方刚创建的记录已随 create 事务写入索引，稍等后重查即可复用
                    return Mono.delay(CREATE_CONFLICT_BACKOFF)
                        .then(findOrCreate(postName, text, start, end, remainingRetries - 1));
                })));
    }

    private Flux<Highlight> findExisting(String postName, String text) {
        return client.listAll(Highlight.class, byPostAndTextQuery(postName, text), Sort.unsorted());
    }

    private Mono<Highlight> createNew(String postName, String text, Integer start, Integer end) {
        var highlight = new Highlight();
        var metadata = new Metadata();
        // 确定性 name 是幂等的关键；绝不能再设 generateName——
        // Halo 对「generateName 非空 + 唯一键冲突」会自动换随机名重试，那会重新制造重复记录。
        metadata.setName(deterministicName(postName, text));
        highlight.setMetadata(metadata);
        var spec = new Highlight.HighlightSpec();
        spec.setPostName(postName);
        spec.setText(text);
        spec.setStart(start);
        spec.setEnd(end);
        spec.setSigners(new LinkedHashSet<>());
        spec.setCreatedAt(Instant.now().toString());
        highlight.setSpec(spec);
        return client.create(highlight);
    }

    static boolean isCreateConflict(Throwable error) {
        return error instanceof DataIntegrityViolationException || isOptimisticLockFailure(error);
    }

    /**
     * 由 {@code postName + '\0' + text} 派生确定的记录名（{@code hl-} + SHA-256 前 40 位 hex），
     * 合法字符集、长度可控，且对不同文本碰撞概率可忽略。
     */
    static String deterministicName(String postName, String text) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            digest.update(postName.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            digest.update(text.getBytes(StandardCharsets.UTF_8));
            return "hl-" + HexFormat.of().formatHex(digest.digest()).substring(0, 40);
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 是 JCA 规范要求每个 Java 平台必须提供的算法，不会发生
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private void addSigner(Highlight.HighlightSpec spec, String sign) {
        if (spec == null) {
            throw new IllegalArgumentException("划线数据异常");
        }
        var signers = spec.getSigners() == null ? new LinkedHashSet<String>() : spec.getSigners();
        if (signers.size() >= MAX_SIGNERS) {
            throw new IllegalArgumentException("该划线计数已达上限");
        }
        signers.add(sign);
        spec.setSigners(signers);
    }

    private void removeSigner(Highlight.HighlightSpec spec, String sign) {
        if (spec == null) {
            throw new IllegalArgumentException("划线数据异常");
        }
        var signers = spec.getSigners();
        if (signers == null || !signers.contains(sign)) {
            // 状态机守卫：最新状态里已没有该签名（已被并发取消或从未提交），
            // 过期请求明确报错，而不是静默 no-op 后继续走删除、覆盖并发写入。
            throw new IllegalArgumentException("该划线标识不存在或已取消");
        }
        signers.remove(sign);
    }

    /**
     * 按 name 取最新版本 → 应用变更 → 更新；乐观锁冲突时自动重取重试，
     * 并发提交同一条划线不再互踢 500。
     */
    private Mono<Highlight> persistWithRetry(String name, UnaryOperator<Highlight.HighlightSpec> mutator) {
        return Mono.defer(() -> client.fetch(Highlight.class, name)
                .flatMap(latest -> {
                    mutator.apply(latest.getSpec());
                    return client.update(latest);
                }))
            .retryWhen(Retry.backoff(3, Duration.ofMillis(100))
                .filter(HighlightsEndpoint::isOptimisticLockFailure));
    }

    /**
     * submit 专用：addSigner 的更新在乐观锁冲突时有界重试（3 次、50~100ms 退避），
     * 记录被并发删除（fetch 为空）时按相同 {@code postName + text} 重建后重试一次。
     *
     * <p>并发的 cancel 可能把计数减到 0 并删掉记录，此时重试只会一直 fetch 空；
     * 用 findOrCreate 重建能保证这次提交不丢（重建仍是确定性 name，不会分裂计数）。</p>
     */
    private Mono<Highlight> addSignerWithRetry(String postName, String text, String sign,
                                               Integer start, Integer end) {
        return findOrCreate(postName, text, start, end)
            .flatMap(highlight -> persistWithSignerRetry(highlight.getMetadata().getName(), sign, start, end)
                .switchIfEmpty(Mono.defer(() -> rebuildAndAddSigner(postName, text, sign, start, end)))
                .onErrorResume(HighlightsEndpoint::isOptimisticLockFailure, error ->
                    client.fetch(Highlight.class, highlight.getMetadata().getName())
                        .hasElement()
                        .flatMap(exists -> exists
                            ? Mono.error(unwrapOptimisticLock(error))
                            : rebuildAndAddSigner(postName, text, sign, start, end))));
    }

    private Mono<Highlight> persistWithSignerRetry(String name, String sign, Integer start, Integer end) {
        return Mono.defer(() -> client.fetch(Highlight.class, name)
                .flatMap(latest -> {
                    // 合并已有划线时保留首签偏移；历史记录缺偏移则补齐
                    if (latest.getSpec().getStart() == null) {
                        latest.getSpec().setStart(start);
                        latest.getSpec().setEnd(end);
                    }
                    addSigner(latest.getSpec(), sign);
                    return client.update(latest);
                }))
            .retryWhen(Retry.backoff(SIGNER_UPDATE_RETRIES, SIGNER_UPDATE_BACKOFF)
                .maxBackoff(SIGNER_UPDATE_BACKOFF_MAX)
                .jitter(0)
                .filter(HighlightsEndpoint::isOptimisticLockFailure));
    }

    /** 记录被并发删除后的补救：重建（或复用并发对手刚建好的记录）后写入签名，只再试一次。 */
    private Mono<Highlight> rebuildAndAddSigner(String postName, String text, String sign,
                                                Integer start, Integer end) {
        return findOrCreate(postName, text, start, end)
            .flatMap(rebuilt -> {
                if (rebuilt.getSpec().getStart() == null) {
                    rebuilt.getSpec().setStart(start);
                    rebuilt.getSpec().setEnd(end);
                }
                addSigner(rebuilt.getSpec(), sign);
                return client.update(rebuilt);
            })
            .retryWhen(Retry.backoff(1, SIGNER_UPDATE_BACKOFF)
                .maxBackoff(SIGNER_UPDATE_BACKOFF_MAX)
                .jitter(0)
                .filter(HighlightsEndpoint::isOptimisticLockFailure));
    }

    /**
     * 清空后的记录删除是条件的：删除前重取最新状态，仅当 signers 仍为空才删。
     * 直接拿更新后的快照删，会覆盖并发 {@code submit} 刚重新写入的签名。
     * 记录已被并发请求删掉时视为已移除；乐观锁冲突重取重试。
     */
    private Mono<Map<String, Object>> deleteIfStillEmpty(Highlight updated, String sign) {
        return Mono.defer(() -> client.fetch(Highlight.class, updated.getMetadata().getName())
                .flatMap(latest -> {
                    var signers = latest.getSpec() == null ? null : latest.getSpec().getSigners();
                    if (signers != null && !signers.isEmpty()) {
                        return Mono.<Map<String, Object>>just(Map.of("removed", false));
                    }
                    return client.delete(latest)
                        .thenReturn(Map.<String, Object>of(
                            "removed", true, "removedSign", sign));
                })
                .defaultIfEmpty(Map.of("removed", true)))
            .retryWhen(Retry.backoff(2, Duration.ofMillis(100))
                .filter(HighlightsEndpoint::isOptimisticLockFailure));
    }

    static boolean isOptimisticLockFailure(Throwable error) {
        return optimisticLockCause(error) != null;
    }

    /**
     * 找出乐观锁冲突的根因：retryWhen 耗尽后抛出的是 RetryExhaustedException，
     * 直接看最外层类型会漏判。
     */
    private static Throwable optimisticLockCause(Throwable error) {
        for (var cause = error; cause != null && cause != cause.getCause();
            cause = cause.getCause()) {
            if (cause.getClass().getSimpleName().contains("OptimisticLockingFailure")) {
                return cause;
            }
        }
        return null;
    }

    private static Throwable unwrapOptimisticLock(Throwable error) {
        var cause = optimisticLockCause(error);
        return cause == null ? error : cause;
    }

    /* ---------- 视图 ---------- */

    private HighlightView toView(Highlight highlight) {
        var spec = highlight.getSpec();
        var signers = spec.getSigners();
        var view = new HighlightView();
        view.name = highlight.getMetadata().getName();
        view.start = spec.getStart();
        view.end = spec.getEnd();
        view.text = spec.getText();
        view.count = signers == null ? 0 : signers.size();
        return view;
    }

    private Mono<ServerResponse> badRequest(String detail) {
        return ServerResponse.badRequest()
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of("title", "参数验证失败", "detail", detail));
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    /* ---------- DTO ---------- */

    /** 正文快照读取故障：与「文章不存在」明确区分，映射 503（HALO-269）。 */
    static class SnapshotUnavailableException extends RuntimeException {
        SnapshotUnavailableException(Throwable cause) {
            super("failed to read release snapshot", cause);
        }
    }

    public static class SubmitRequest {
        public String postName;
        public String text;
        public Integer start;
        public Integer end;
        public String sign;
    }

    public static class CancelRequest {
        public String postName;
        public String name;
        public String text;
        public String sign;
    }

    /** 分页结果：items 为当前页划线，total/hasMore 供前端翻页（HALO-170）。 */
    public record HighlightPage(java.util.List<HighlightView> items, long total, int page,
        int size, boolean hasMore) {}

    public static class HighlightView {
        public String name;
        public Integer start;
        public Integer end;
        public String text;
        public int count;
    }
}
