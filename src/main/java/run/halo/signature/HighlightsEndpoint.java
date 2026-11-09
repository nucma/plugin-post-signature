package run.halo.signature;

import static org.springdoc.core.fn.builders.apiresponse.Builder.responseBuilder;
import static org.springdoc.webflux.core.fn.SpringdocRouteBuilder.route;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;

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
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;
import run.halo.app.core.extension.endpoint.CustomEndpoint;
import run.halo.app.extension.GroupVersion;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.extension.index.query.QueryFactory;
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
    private static final int MAX_SIGN_LENGTH = 64;
    private static final int MAX_POST_NAME_LENGTH = 200;
    private static final int MAX_SIGNERS = 50000;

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

    private Mono<ServerResponse> listHighlights(ServerRequest request) {
        var postName = request.queryParam("postName").orElse("");
        if (postName.isBlank() || postName.length() > MAX_POST_NAME_LENGTH) {
            return badRequest("postName 参数缺失或非法");
        }
        return client.listAll(Highlight.class, byPostAndText(postName, null), Sort.unsorted())
            .sort(Comparator.comparing(h -> h.getSpec().getStart() == null
                ? 0 : h.getSpec().getStart()))
            .map(this::toView)
            .collectList()
            .flatMap(list -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(list))
            .doOnError(error -> log.error("查询划线失败 postName={}", postName, error));
    }

    private Mono<ServerResponse> submitHighlight(ServerRequest request) {
        return request.bodyToMono(SubmitRequest.class)
            .flatMap(this::validateSubmit)
            .flatMap(req -> findOrCreate(req.postName, req.text)
                .flatMap(highlight -> persistWithRetry(highlight.getMetadata().getName(),
                        spec -> {
                            addSigner(spec, req.sign);
                            return spec;
                        })
                    .map(saved -> Map.of("name", saved.getMetadata().getName()))))
            .flatMap(body -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body))
            .onErrorResume(IllegalArgumentException.class, e -> badRequest(e.getMessage()))
            .transformDeferred(RateLimiterOperator.of(writeLimiterFor(request)))
            .transformDeferred(RateLimiterOperator.of(globalWriteLimiter()))
            .onErrorResume(RequestNotPermitted.class, e -> tooManyRequests());
    }

    private Mono<ServerResponse> cancelHighlight(ServerRequest request) {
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
                            if (signers == null || signers.isEmpty()) {
                                return client.delete(updated)
                                    .thenReturn(Map.of("removed", true));
                            }
                            return Mono.just(Map.of("removed", false));
                        });
                })
                .defaultIfEmpty(Map.of("removed", true)))
            .flatMap(body -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body))
            .onErrorResume(IllegalArgumentException.class, e -> badRequest(e.getMessage()))
            .transformDeferred(RateLimiterOperator.of(writeLimiterFor(request)))
            .transformDeferred(RateLimiterOperator.of(globalWriteLimiter()))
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
        var forwarded = request.headers().firstHeader("X-Forwarded-For");
        if (forwarded != null && !forwarded.isBlank()) {
            int comma = forwarded.indexOf(',');
            return (comma > 0 ? forwarded.substring(0, comma) : forwarded).trim();
        }
        var remoteAddress = request.exchange().getRequest().getRemoteAddress();
        if (remoteAddress != null && remoteAddress.getAddress() != null) {
            return remoteAddress.getAddress().getHostAddress();
        }
        return "unknown";
    }

    private static Mono<ServerResponse> tooManyRequests() {
        return ServerResponse.status(HttpStatus.TOO_MANY_REQUESTS)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of(
                "title", "请求过于频繁",
                "detail", "划线操作过于频繁，请稍后再试",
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
        if (isBlank(req.sign) || req.sign.length() > MAX_SIGN_LENGTH) {
            return Mono.error(new IllegalArgumentException("sign 缺失或非法"));
        }
        if (req.start == null || req.end == null || req.start < 0 || req.end <= req.start) {
            return Mono.error(new IllegalArgumentException("start/end 偏移非法"));
        }
        return Mono.just(req);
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

    private ListOptions byPostAndText(String postName, String text) {
        var options = new ListOptions();
        var postQuery = QueryFactory.equal("spec.postName", postName);
        if (text == null) {
            options.setFieldSelector(FieldSelector.of(postQuery));
        } else {
            options.setFieldSelector(
                FieldSelector.of(QueryFactory.and(postQuery, QueryFactory.equal("spec.text", text))));
        }
        return options;
    }

    /**
     * 按 postName + text 找已存在的划线；不存在则新建（带 name 生成）。
     * 走 {@code spec.postName}/{@code spec.text} 索引，不再全表扫描。
     */
    private Mono<Highlight> findOrCreate(String postName, String text) {
        return client.listAll(Highlight.class, byPostAndText(postName, text), Sort.unsorted())
            .next()
            .switchIfEmpty(Mono.defer(() -> {
                var highlight = new Highlight();
                var metadata = new run.halo.app.extension.Metadata();
                metadata.setGenerateName("hl-");
                highlight.setMetadata(metadata);
                var spec = new Highlight.HighlightSpec();
                spec.setPostName(postName);
                spec.setText(text);
                spec.setSigners(new LinkedHashSet<>());
                spec.setCreatedAt(Instant.now().toString());
                highlight.setSpec(spec);
                return client.create(highlight);
            }));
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
        if (signers != null) {
            signers.remove(sign);
        }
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

    private static boolean isOptimisticLockFailure(Throwable error) {
        return error.getClass().getSimpleName().contains("OptimisticLockingFailure");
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

    public static class HighlightView {
        public String name;
        public Integer start;
        public Integer end;
        public String text;
        public int count;
    }
}
