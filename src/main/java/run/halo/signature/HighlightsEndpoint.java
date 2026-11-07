package run.halo.signature;

import static org.springdoc.webflux.core.fn.SpringdocRouteBuilder.route;

import java.time.Instant;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.Map;

import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import run.halo.app.core.extension.endpoint.CustomEndpoint;
import run.halo.app.extension.GroupVersion;
import run.halo.app.extension.ReactiveExtensionClient;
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
 * <p>写接口是匿名的（游客也能划线），因此必须做输入边界防御：文本长度、偏移量范围、
 * sign 长度都收敛到合理上限，避免被灌爆扩展存储。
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

    private final ReactiveExtensionClient client;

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

    private Mono<ServerResponse> listHighlights(ServerRequest request) {
        var postName = request.queryParam("postName").orElse("");
        if (postName.isBlank() || postName.length() > MAX_POST_NAME_LENGTH) {
            return badRequest("postName 参数缺失或非法");
        }
        return client.list(Highlight.class,
                highlight -> highlight.getSpec() != null
                    && postName.equals(highlight.getSpec().getPostName()),
                null)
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
                .flatMap(highlight -> addSigner(highlight, req.sign)
                    .flatMap(this::persistHighlight)
                    .map(saved -> Map.of("name", saved.getMetadata().getName()))))
            .flatMap(body -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body))
            .onErrorResume(IllegalArgumentException.class, e -> badRequest(e.getMessage()));
    }

    private Mono<ServerResponse> cancelHighlight(ServerRequest request) {
        return request.bodyToMono(CancelRequest.class)
            .flatMap(this::validateCancel)
            .flatMap(req -> client.fetch(Highlight.class, req.name)
                .flatMap(highlight -> removeSigner(highlight, req.sign)
                    .flatMap(updated -> {
                        var signers = updated.getSpec().getSigners();
                        if (signers == null || signers.isEmpty()) {
                            return client.delete(updated)
                                .thenReturn(Map.of("removed", true));
                        }
                        return persistHighlight(updated)
                            .thenReturn(Map.of("removed", false));
                    }))
                .defaultIfEmpty(Map.of("removed", true)))
            .flatMap(body -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body))
            .onErrorResume(IllegalArgumentException.class, e -> badRequest(e.getMessage()));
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

    /**
     * 按 postName + text 找已存在的划线；不存在则新建（带 name 生成）。
     */
    private Mono<Highlight> findOrCreate(String postName, String text) {
        return client.list(Highlight.class,
                highlight -> highlight.getSpec() != null
                    && postName.equals(highlight.getSpec().getPostName())
                    && text.equals(highlight.getSpec().getText()),
                null)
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

    private Mono<Highlight> addSigner(Highlight highlight, String sign) {
        var spec = highlight.getSpec();
        var signers = spec.getSigners() == null ? new LinkedHashSet<String>() : spec.getSigners();
        if (signers.size() >= MAX_SIGNERS) {
            return Mono.error(new IllegalArgumentException("该划线计数已达上限"));
        }
        signers.add(sign);
        spec.setSigners(signers);
        return Mono.just(highlight);
    }

    private Mono<Highlight> removeSigner(Highlight highlight, String sign) {
        var signers = highlight.getSpec().getSigners();
        if (signers != null) {
            signers.remove(sign);
        }
        return Mono.just(highlight);
    }

    private Mono<Highlight> persistHighlight(Highlight highlight) {
        return client.update(highlight);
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
