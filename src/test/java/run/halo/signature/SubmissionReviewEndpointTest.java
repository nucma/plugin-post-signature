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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;

import reactor.core.publisher.Mono;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.infra.ExternalLinkProcessor;

/**
 * 邮件免登录审核的接口契约测试（0.0.9）。
 *
 * <p>最重要的两条断言不是「能采纳」，而是：</p>
 * <ol>
 *   <li><strong>GET 绝不改状态</strong>——邮件网关会预取邮件里的每个链接，GET 有副作用
 *       等于让安全扫描器替人审核稿件；</li>
 *   <li><strong>非 PENDING 一律拒绝</strong>——这是真正的一次性闸门，即便令牌没被清掉
 *       也不会重复采纳 / 驳回。</li>
 * </ol>
 */
class SubmissionReviewEndpointTest {

    private static final String BASE = "/apis/api.plugin.halo.run/v1alpha1";
    private static final String REVIEW = BASE + "/plugins/PluginPostSignature/review";

    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);
    private final SubmissionAcceptService acceptService = mock(SubmissionAcceptService.class);
    private final SubmissionMailNotifier mailNotifier = mock(SubmissionMailNotifier.class);
    private final ExternalLinkProcessor linkProcessor = mock(ExternalLinkProcessor.class);

    private WebTestClient web;

    @BeforeEach
    void setUp() {
        when(linkProcessor.processLink(anyString()))
            .thenAnswer(invocation -> "https://nucma.cn" + invocation.getArgument(0));
        when(client.update(any(Submission.class)))
            .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(mailNotifier.notifyRejectedAsync(any(Submission.class), any()))
            .thenReturn(Mono.empty());
        when(mailNotifier.notifyAcceptedAsync(any(Submission.class), any()))
            .thenReturn(Mono.empty());
        // 与真实 mailNotifier 的初始 epoch 对齐，否则合法令牌被误判为过期（HALO-261）
        when(mailNotifier.quickReviewEpoch()).thenReturn(1);
        when(mailNotifier.currentQuickReviewEpoch()).thenReturn(Mono.just(1));

        var endpoint = new SubmissionReviewEndpoint(client, acceptService, mailNotifier,
            linkProcessor);
        RouterFunction<ServerResponse> router = RouterFunctions.route()
            .path(BASE, endpoint::endpoint)
            .build();
        web = WebTestClient.bindToRouterFunction(router).build();
    }

    @Test
    @DisplayName("GET 带合法令牌渲染确认页，且一次存储写入都不发生")
    void getRendersConfirmPageWithoutSideEffects() {
        var submission = submission("sub-1", "PENDING", "测试投稿");
        var token = ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7));
        when(client.fetch(Submission.class, "sub-1")).thenReturn(Mono.just(submission));

        web.get().uri(uri -> uri.path(REVIEW).queryParam("name", "sub-1")
                .queryParam("token", token).build())
            .exchange()
            .expectStatus().isOk()
            .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_HTML)
            .expectHeader().valueEquals("Referrer-Policy", "no-referrer")
            .expectHeader().valueEquals("X-Robots-Tag", "noindex, nofollow, noarchive")
            .expectBody(String.class)
            .value(body -> {
                assertThat(body).contains("投稿快捷审核").contains("测试投稿")
                    .contains("采纳这篇投稿").contains("驳回");
                assertThat(body).contains("name=\"action\" value=\"accept\"");
            });

        // 这条是这套设计的命门：邮件客户端预取链接时不能有任何状态变化。
        verify(client, never()).update(any());
        verify(client, never()).create(any());
        verify(mailNotifier, never()).notifyAcceptedAsync(any(), any());
        verify(mailNotifier, never()).notifyRejectedAsync(any(), any());
    }

    @Test
    @DisplayName("GET 令牌错误返回 410，且照样不写存储")
    void getWithForgedToken() {
        var submission = submission("sub-2", "PENDING", "测试投稿");
        ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7));
        when(client.fetch(Submission.class, "sub-2")).thenReturn(Mono.just(submission));

        web.get().uri(uri -> uri.path(REVIEW).queryParam("name", "sub-2")
                .queryParam("token", "forged").build())
            .exchange()
            .expectStatus().isEqualTo(410)
            .expectBody(String.class)
            .value(body -> assertThat(body).contains("链接不可用"));

        verify(client, never()).update(any());
    }

    @Test
    @DisplayName("GET 过期令牌返回 410 并说明原因")
    void getWithExpiredToken() {
        var submission = submission("sub-3", "PENDING", "测试投稿");
        var token = ReviewTokens.assign(submission, Instant.now().minus(Duration.ofDays(30)),
            Duration.ofDays(7));
        when(client.fetch(Submission.class, "sub-3")).thenReturn(Mono.just(submission));

        web.get().uri(uri -> uri.path(REVIEW).queryParam("name", "sub-3")
                .queryParam("token", token).build())
            .exchange()
            .expectStatus().isEqualTo(410)
            .expectBody(String.class)
            .value(body -> assertThat(body).contains("已过期"));
    }

    @Test
    @DisplayName("GET 已处理且令牌已清：返回 200 已处理页，且不泄露稿件正文")
    void getAlreadyProcessedWithConsumedToken() {
        var submission = submission("sub-9", "APPROVED", "测试投稿");
        // 令牌已随采纳被抹掉，旧邮件里的链接不能再看到内容
        when(client.fetch(Submission.class, "sub-9")).thenReturn(Mono.just(submission));

        web.get().uri(uri -> uri.path(REVIEW).queryParam("name", "sub-9")
                .queryParam("token", "stale").build())
            .exchange()
            .expectStatus().isOk()
            .expectBody(String.class)
            .value(body -> {
                assertThat(body).contains("已经处理过了").contains("已采纳");
                // 没有有效令牌的人只能知道状态，不能看到标题/正文
                assertThat(body).doesNotContain("测试投稿");
            });

        verify(client, never()).update(any());
    }

    @Test
    @DisplayName("GET 稿件已删除返回 404 页面而不是 500")
    void getMissingSubmission() {
        when(client.fetch(Submission.class, "gone")).thenReturn(Mono.empty());

        web.get().uri(uri -> uri.path(REVIEW).queryParam("name", "gone")
                .queryParam("token", "x").build())
            .exchange()
            .expectStatus().isNotFound()
            .expectBody(String.class)
            .value(body -> assertThat(body).contains("投稿不存在"));
    }

    @Test
    @DisplayName("POST 采纳：清令牌、留审核痕迹、给投稿人发采纳信")
    void postAccept() {
        var submission = submission("sub-4", "PENDING", "测试投稿");
        var token = ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7));
        when(client.fetch(Submission.class, "sub-4")).thenReturn(Mono.just(submission));
        when(acceptService.accept("sub-4", ReviewTokens.OPERATOR))
            .thenReturn(Mono.just(
                new SubmissionAcceptService.AcceptResult("post-abc", "sub-4")));

        web.post().uri(REVIEW)
            .contentType(MediaType.APPLICATION_FORM_URLENCODED)
            .bodyValue("name=sub-4&token=" + token + "&action=accept")
            .exchange()
            .expectStatus().isOk()
            .expectBody(String.class)
            .value(body -> assertThat(body).contains("已采纳").contains("post-abc"));

        assertThat(submission.getMetadata().getAnnotations())
            .doesNotContainKey(ReviewTokens.ANNO_TOKEN);
        verify(acceptService, times(1)).accept("sub-4", ReviewTokens.OPERATOR);
        verify(client, times(1)).update(any(Submission.class));
        verify(mailNotifier, times(1)).notifyAcceptedAsync(any(Submission.class),
            eq("post-abc"));
    }

    @Test
    @DisplayName("POST 驳回：状态置 REJECTED 且理由原样进通知")
    void postReject() {
        var submission = submission("sub-5", "PENDING", "测试投稿");
        var token = ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7));
        when(client.fetch(Submission.class, "sub-5")).thenReturn(Mono.just(submission));

        web.post().uri(REVIEW)
            .contentType(MediaType.APPLICATION_FORM_URLENCODED)
            .bodyValue("name=sub-5&token=" + token + "&action=reject&reason=内容重复")
            .exchange()
            .expectStatus().isOk()
            .expectBody(String.class)
            .value(body -> assertThat(body).contains("已驳回"));

        assertThat(submission.getSpec().getStatus()).isEqualTo("REJECTED");
        assertThat(submission.getMetadata().getAnnotations())
            .doesNotContainKey(ReviewTokens.ANNO_TOKEN);
        verify(mailNotifier, times(1)).notifyRejectedAsync(submission, "内容重复");
    }

    @Test
    @DisplayName("POST 已处理的稿件返回 409，绝不重复采纳")
    void postWhenAlreadyHandled() {
        var submission = submission("sub-6", "APPROVED", "测试投稿");
        var token = ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7));
        when(client.fetch(Submission.class, "sub-6")).thenReturn(Mono.just(submission));

        web.post().uri(REVIEW)
            .contentType(MediaType.APPLICATION_FORM_URLENCODED)
            .bodyValue("name=sub-6&token=" + token + "&action=accept")
            .exchange()
            .expectStatus().isEqualTo(409)
            .expectBody(String.class)
            .value(body -> assertThat(body).contains("已经处理过了"));

        verify(acceptService, never()).accept(anyString(), anyString());
        verify(client, never()).update(any());
    }

    @Test
    @DisplayName("POST 缺动作或理由超长都在写库之前被拦下")
    void postValidatesBeforeTouchingStorage() {
        web.post().uri(REVIEW)
            .contentType(MediaType.APPLICATION_FORM_URLENCODED)
            .bodyValue("name=sub-7&token=x")
            .exchange()
            .expectStatus().isBadRequest();

        web.post().uri(REVIEW)
            .contentType(MediaType.APPLICATION_FORM_URLENCODED)
            .bodyValue("name=sub-7&token=x&action=reject&reason=" + "长".repeat(501))
            .exchange()
            .expectStatus().isBadRequest();

        verify(client, never()).update(any());
    }

    @Test
    @DisplayName("访客输入的标题被转义，不会变成注入点")
    void escapesVisitorInput() {
        var submission = submission("sub-8", "PENDING",
            "<img src=x onerror=alert(1)>");
        var token = ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7));
        when(client.fetch(Submission.class, "sub-8")).thenReturn(Mono.just(submission));

        web.get().uri(uri -> uri.path(REVIEW).queryParam("name", "sub-8")
                .queryParam("token", token).build())
            .exchange()
            .expectStatus().isOk()
            .expectBody(String.class)
            .value(body -> {
                assertThat(body).doesNotContain("<img src=x onerror=alert(1)>");
                assertThat(body).contains("&lt;img src=x onerror=alert(1)&gt;");
            });
    }

    private static Submission submission(String name, String status, String title) {
        var metadata = new Metadata();
        metadata.setName(name);
        metadata.setCreationTimestamp(Instant.now());
        var spec = new Submission.SubmissionSpec();
        spec.setTitle(title);
        spec.setContent("正文内容");
        spec.setAuthor("访客");
        spec.setContact("visitor@example.com");
        spec.setType("article");
        spec.setStatus(status);
        var submission = new Submission();
        submission.setMetadata(metadata);
        submission.setSpec(spec);
        return submission;
    }
}
