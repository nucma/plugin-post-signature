package run.halo.signature;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import org.springframework.test.web.reactive.server.WebTestClient;

import io.github.resilience4j.ratelimiter.RateLimiterRegistry;
import reactor.core.publisher.Mono;
import run.halo.app.extension.ReactiveExtensionClient;

/**
 * 投稿方式开关的接口契约测试（0.0.8）。
 *
 * <ul>
 *   <li>关闭在线表单时 {@code POST /submissions} 直接 403，且不触碰存储——</li>
 *   <li>{@code GET /submit-channels} 按后台设置返回两个布尔，读不到时两者都开。</li>
 * </ul>
 */
class SubmissionPublicEndpointTest {

    private static final String BASE = "/apis/api.plugin.halo.run/v1alpha1";
    private static final String SUBMIT = BASE + "/plugins/PluginPostSignature/submissions";
    private static final String CHANNELS =
        BASE + "/plugins/PluginPostSignature/submit-channels";

    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);
    private final SubmissionMailNotifier mailNotifier = mock(SubmissionMailNotifier.class);

    private WebTestClient web;

    @BeforeEach
    void setUp() {
        var endpoint = new SubmissionPublicEndpoint(client, mailNotifier,
            RateLimiterRegistry.ofDefaults());
        // Halo 核心用 group-version 前缀组合 CustomEndpoint 的相对路由，这里复用同样的组合方式。
        RouterFunction<ServerResponse> router = RouterFunctions.route()
            .path(BASE, endpoint::endpoint)
            .build();
        web = WebTestClient.bindToRouterFunction(router).build();
    }

    @Test
    @DisplayName("网站投稿关闭时提交返回 403，且不写库、不发通知")
    void submitIsForbiddenWhenWebChannelClosed() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.just(config(true, false)));

        web.post().uri(SUBMIT)
            .bodyValue(validBody())
            .exchange()
            .expectStatus().isForbidden()
            .expectBody()
            .jsonPath("$.message").isEqualTo("网站投稿已关闭，请改用邮件投稿");

        // 杀手断言：入口关闭必须在落库/发信之前拦住，不能先写进去再报错
        verify(client, never()).create(any());
        verify(client, never()).listAll(any(), any(), any());
        verify(mailNotifier, never()).notifyAsync(any());
    }

    @Test
    @DisplayName("投稿方式查询返回设置里的两个布尔")
    void submitChannelsReflectsSettings() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.just(config(true, false)));

        web.get().uri(CHANNELS).exchange()
            .expectStatus().isOk()
            .expectHeader().contentType("application/json")
            .expectBody()
            .jsonPath("$.email").isEqualTo(true)
            .jsonPath("$.web").isEqualTo(false)
            .jsonPath("$.length()").isEqualTo(2);
    }

    @Test
    @DisplayName("设置读不到时投稿方式两者都开，投稿页不会变空白")
    void submitChannelsFallBackToBothOpen() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.empty());

        web.get().uri(CHANNELS).exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.email").isEqualTo(true)
            .jsonPath("$.web").isEqualTo(true);
    }

    private static SubmissionMailNotifier.SubmissionConfig config(boolean email, boolean web) {
        var cfg = new SubmissionMailNotifier.SubmissionConfig();
        cfg.setReceiveEmail("support@nucma.cn");
        cfg.setAdminEmail("admin@nucma.cn");
        cfg.setNotifySubmitter(true);
        cfg.setSubmitByEmail(email);
        cfg.setSubmitByWeb(web);
        return cfg;
    }

    private static Map<String, Object> validBody() {
        return Map.of(
            "title", "标题",
            "content", "正文内容",
            "contact", "visitor@example.com",
            "author", "访客",
            "type", "article"
        );
    }
}
