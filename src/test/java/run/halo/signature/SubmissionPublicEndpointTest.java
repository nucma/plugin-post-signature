package run.halo.signature;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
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
    private SubmissionPublicEndpoint endpoint;

    @BeforeEach
    void setUp() {
        endpoint = new SubmissionPublicEndpoint(client, mailNotifier,
            RateLimiterRegistry.ofDefaults());
        var claimStore = new java.util.concurrent.ConcurrentHashMap<String,
            run.halo.app.extension.ConfigMap>();
        when(client.fetch(eq(run.halo.app.extension.ConfigMap.class), anyString()))
            .thenAnswer(inv -> Mono.justOrEmpty(claimStore.get(inv.getArgument(1))));
        when(client.create(any(run.halo.app.extension.ConfigMap.class))).thenAnswer(inv -> {
            var cm = (run.halo.app.extension.ConfigMap) inv.getArgument(0);
            claimStore.put(cm.getMetadata().getName(), cm);
            return Mono.just(cm);
        });
        when(client.update(any(run.halo.app.extension.ConfigMap.class))).thenAnswer(inv -> {
            var cm = (run.halo.app.extension.ConfigMap) inv.getArgument(0);
            claimStore.put(cm.getMetadata().getName(), cm);
            return Mono.just(cm);
        });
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
    @DisplayName("设置读不到时按 fail-closed 返回 web=false，不放开公开投稿")
    void submitChannelsFailClosedWhenConfigUnavailable() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.empty());

        web.get().uri(CHANNELS).exchange()
            .expectStatus().isOk()
            .expectBody()
            // 配置读取失败时全渠道 fail-closed（HALO-107/175）
            .jsonPath("$.email").isEqualTo(false)
            .jsonPath("$.web").isEqualTo(false);
    }

    @Test
    @DisplayName("设置读不到时提交返回 403，不按全开放行")
    void submitFailsClosedWhenConfigUnavailable() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.empty());

        web.post().uri(SUBMIT)
            .bodyValue(validBody())
            .exchange()
            .expectStatus().isForbidden();

        verify(client, never()).create(any());
    }

    private static final String SEND_CODE = BASE + "/plugins/PluginPostSignature/submissions/send-code";

    @Test
    @DisplayName("未通过邮箱验证码的在线投稿被拒绝")
    void submitRequiresEmailCode() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.just(config(true, true)));

        web.post().uri(SUBMIT)
            .bodyValue(validBody())
            .exchange()
            .expectStatus().isBadRequest()
            .expectBody()
            .jsonPath("$.message").isEqualTo("请先获取并填写邮箱验证码");

        verify(client, never()).create(any());
    }

    @Test
    @DisplayName("发送验证码后凭正确验证码可以提交，且验证码一次性消费")
    void sendCodeThenSubmit() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.just(config(true, true)));
        when(mailNotifier.sendVerifyCode(any(), any())).thenReturn(Mono.empty());
        when(mailNotifier.notifyAsync(any())).thenReturn(Mono.empty());
        when(client.listAll(any(), any(), any())).thenReturn(reactor.core.publisher.Flux.empty());
        when(client.create(any(run.halo.signature.Submission.class))).thenAnswer(inv -> {
            var created = (run.halo.signature.Submission) inv.getArgument(0);
            if (created.getMetadata() == null) {
                var meta = new run.halo.app.extension.Metadata();
                meta.setName("sub-1");
                created.setMetadata(meta);
            }
            return Mono.just(created);
        });

        web.post().uri(SEND_CODE)
            .bodyValue(Map.of("email", "visitor@example.com"))
            .exchange()
            .expectStatus().isOk();

        var codeCaptor = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(mailNotifier).sendVerifyCode(org.mockito.ArgumentMatchers.eq("visitor@example.com"),
            codeCaptor.capture());
        var body = new java.util.HashMap<>(validBody());
        body.put("emailCode", codeCaptor.getValue());
        web.post().uri(SUBMIT)
            .bodyValue(body)
            .exchange()
            .expectStatus().isOk();

        // 同一个验证码不能复用
        web.post().uri(SUBMIT)
            .bodyValue(body)
            .exchange()
            .expectStatus().isBadRequest();
        verify(client, times(1)).create(any(run.halo.signature.Submission.class));
    }

    @Test
    @DisplayName("HALO-204：单 IP 刷满自身限流不消耗全站配额，其他 IP 仍可投稿")
    void ipRateLimitDoesNotConsumeGlobalQuota() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.just(config(true, true)));
        var body = new SubmissionPublicEndpoint.SubmissionRequest(
            "标题", "正文", "visitor@example.com", "访客", "article", null, null);
        // 同一 IP 连续 60 次：前 3 次进校验（400），后 57 次被 IP 限流挡住（429）
        var limited = 0;
        for (int i = 0; i < 60; i++) {
            var response = endpoint.createSubmission(requestFrom("203.0.113.55", body)).block();
            if (response != null && response.statusCode().value() == 429) {
                limited++;
            }
        }
        org.assertj.core.api.Assertions.assertThat(limited).isEqualTo(57);

        // 另一 IP 仍能进入业务链（验证码校验失败 400，而不是被全站限流拒绝 429）
        var other = endpoint.createSubmission(requestFrom("203.0.113.56", body)).block();
        org.assertj.core.api.Assertions.assertThat(other).isNotNull();
        org.assertj.core.api.Assertions.assertThat(other.statusCode().value()).isEqualTo(400);
    }

    private static org.springframework.web.reactive.function.server.ServerRequest requestFrom(
        String ip, SubmissionPublicEndpoint.SubmissionRequest body) {
        var request = org.mockito.Mockito.mock(
            org.springframework.web.reactive.function.server.ServerRequest.class);
        when(request.remoteAddress())
            .thenReturn(java.util.Optional.of(new java.net.InetSocketAddress(ip, 12345)));
        when(request.headers())
            .thenReturn(org.mockito.Mockito.mock(
                org.springframework.web.reactive.function.server.ServerRequest.Headers.class));
        when(request.bodyToMono(SubmissionPublicEndpoint.SubmissionRequest.class))
            .thenReturn(Mono.just(body));
        return request;
    }

    @Test
    @DisplayName("HALO-167/171：重发验证码不作废上一个仍然有效的验证码")
    void resendDoesNotInvalidatePreviousCode() throws Exception {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.just(config(true, true)));
        when(mailNotifier.sendVerifyCode(any(), any())).thenReturn(Mono.empty());
        when(mailNotifier.notifyAsync(any())).thenReturn(Mono.empty());
        when(client.listAll(any(), any(), any())).thenReturn(reactor.core.publisher.Flux.empty());
        when(client.create(any(run.halo.signature.Submission.class)))
            .thenAnswer(inv -> Mono.just(inv.getArgument(0)));

        web.post().uri(SEND_CODE)
            .bodyValue(Map.of("email", "visitor@example.com"))
            .exchange().expectStatus().isOk();
        var captor = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(mailNotifier).sendVerifyCode(org.mockito.ArgumentMatchers.eq("visitor@example.com"),
            captor.capture());
        var firstCode = captor.getValue();

        // 模拟 60 秒冷却已过：直接替换 bucket.lastIssuedAt 以便复测重发
        var field = org.springframework.util.ReflectionUtils.findField(
            SubmissionPublicEndpoint.class, "emailCodes");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        var codes = (Map<String, Object>) org.springframework.util.ReflectionUtils
            .getField(field, endpoint);
        var bucket = codes.get("visitor@example.com");
        var lastIssued = bucket.getClass().getDeclaredField("lastIssuedAt");
        lastIssued.setAccessible(true);
        lastIssued.setLong(bucket, System.currentTimeMillis() - 120_000L);

        web.post().uri(SEND_CODE)
            .bodyValue(Map.of("email", "visitor@example.com"))
            .exchange().expectStatus().isOk();

        var body = new java.util.HashMap<>(validBody());
        body.put("emailCode", firstCode);
        web.post().uri(SUBMIT)
            .bodyValue(body)
            .exchange()
            .expectStatus().isOk();
    }

    @Test
    @DisplayName("HALO-230：send-code 非法 JSON 返回 400 而不是 500")
    void sendCodeRejectsInvalidJsonWith400() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.just(config(true, true)));
        web.post().uri(SEND_CODE)
            .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
            .bodyValue("{bad json")
            .exchange()
            .expectStatus().isBadRequest();
    }

    @Test
    @DisplayName("HALO-112/172/228：邮箱大小写变体归一，同邮箱并发只保留一篇 PENDING")
    void contactNormalizedAndDuplicateRejected() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.just(config(true, true)));
        when(mailNotifier.sendVerifyCode(any(), any())).thenReturn(Mono.empty());
        when(mailNotifier.notifyAsync(any())).thenReturn(Mono.empty());

        var pending = new java.util.ArrayList<run.halo.signature.Submission>();
        when(client.listAll(any(), any(), any())).thenAnswer(inv ->
            reactor.core.publisher.Flux.fromIterable(java.util.List.copyOf(pending)));
        when(client.create(any(run.halo.signature.Submission.class))).thenAnswer(inv -> {
            var created = (run.halo.signature.Submission) inv.getArgument(0);
            pending.add(created);
            return Mono.just(created);
        });
        when(client.delete(any())).thenAnswer(inv -> {
            pending.remove(inv.getArgument(0));
            return Mono.just(inv.getArgument(0));
        });

        web.post().uri(SEND_CODE)
            .bodyValue(Map.of("email", "Visitor@Example.com"))
            .exchange().expectStatus().isOk();
        var captor = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(mailNotifier).sendVerifyCode(org.mockito.ArgumentMatchers.eq("visitor@example.com"),
            captor.capture());

        var body = new java.util.HashMap<>(validBody());
        body.put("contact", "VISITOR@EXAMPLE.COM");
        body.put("emailCode", captor.getValue());
        web.post().uri(SUBMIT)
            .bodyValue(body)
            .exchange()
            .expectStatus().isOk();
        // 第二篇同邮箱（不同大小写）被去重
        web.post().uri(SUBMIT)
            .bodyValue(body)
            .exchange()
            .expectStatus().isBadRequest();
        org.assertj.core.api.Assertions.assertThat(pending).hasSize(1);
        org.assertj.core.api.Assertions.assertThat(pending.get(0).getSpec().getContact())
            .isEqualTo("visitor@example.com");
    }

    @Test
    @DisplayName("HALO-260/166：错猜只计桶级次数，成功校验不给其它码连坐计次")
    void wrongGuessDoesNotPenalizeOtherCodes() throws Exception {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.just(config(true, true)));
        when(mailNotifier.sendVerifyCode(any(), any())).thenReturn(Mono.empty());
        when(mailNotifier.notifyAsync(any())).thenReturn(Mono.empty());
        when(client.listAll(any(), any(), any())).thenReturn(reactor.core.publisher.Flux.empty());
        when(client.create(any(run.halo.signature.Submission.class)))
            .thenAnswer(inv -> Mono.just(inv.getArgument(0)));

        // 第一次发码后强制冷却过期再发一次，模拟两个有效码共存
        web.post().uri(SEND_CODE).bodyValue(Map.of("email", "visitor@example.com"))
            .exchange().expectStatus().isOk();
        var captor = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(mailNotifier).sendVerifyCode(org.mockito.ArgumentMatchers.eq("visitor@example.com"),
            captor.capture());
        var firstCode = captor.getValue();
        expireCooldown();

        web.post().uri(SEND_CODE).bodyValue(Map.of("email", "visitor@example.com"))
            .exchange().expectStatus().isOk();

        // 错猜 2 次（桶级计数，不触碰单 IP 每分钟 3 次提交上限），第一个码仍可用
        for (int i = 0; i < 2; i++) {
            var bad = new java.util.HashMap<>(validBody());
            bad.put("emailCode", "000000".equals(firstCode) ? "111111" : "000000");
            web.post().uri(SUBMIT).bodyValue(bad).exchange().expectStatus().isBadRequest();
        }
        org.assertj.core.api.Assertions.assertThat(((java.util.concurrent.atomic.AtomicInteger)
            bucketField("failedAttempts").get(emailCodes().get("visitor@example.com"))).get())
            .isEqualTo(2);

        var good = new java.util.HashMap<>(validBody());
        good.put("emailCode", firstCode);
        web.post().uri(SUBMIT).bodyValue(good).exchange().expectStatus().isOk();
        // 成功校验清零桶级错猜计数，且第二个仍有效的码未受连坐
        var bucket = emailCodes().get("visitor@example.com");
        org.assertj.core.api.Assertions.assertThat(
            ((java.util.concurrent.atomic.AtomicInteger) bucketField("failedAttempts").get(bucket))
                .get()).isZero();
        org.assertj.core.api.Assertions.assertThat(
            (Map<?, ?>) bucketField("codes").get(bucket)).isNotEmpty();
        verify(client, times(1)).create(any(run.halo.signature.Submission.class));
    }

    @Test
    @DisplayName("HALO-172：unknown IP 不参与同 IP 豁免，判重照常拒绝")
    void unknownIpIsNotExemptFromDuplicateCheck() {
        when(mailNotifier.submissionConfig()).thenReturn(Mono.just(config(true, true)));
        when(mailNotifier.sendVerifyCode(any(), any())).thenReturn(Mono.empty());
        when(client.listAll(any(), any(), any())).thenAnswer(inv -> {
            var existing = new run.halo.signature.Submission();
            var meta = new run.halo.app.extension.Metadata();
            meta.setName("existing");
            existing.setMetadata(meta);
            var spec = new run.halo.signature.Submission.SubmissionSpec();
            spec.setContact("visitor@example.com");
            spec.setStatus("PENDING");
            spec.setIp("unknown");
            existing.setSpec(spec);
            return reactor.core.publisher.Flux.just(existing);
        });

        web.post().uri(SEND_CODE).bodyValue(Map.of("email", "visitor@example.com"))
            .exchange().expectStatus().isOk();
        var captor = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(mailNotifier).sendVerifyCode(org.mockito.ArgumentMatchers.eq("visitor@example.com"),
            captor.capture());
        var body = new java.util.HashMap<>(validBody());
        body.put("emailCode", captor.getValue());
        web.post().uri(SUBMIT).bodyValue(body).exchange().expectStatus().isBadRequest();
        verify(client, never()).create(any(run.halo.signature.Submission.class));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> emailCodes() {
        var field = org.springframework.util.ReflectionUtils.findField(
            SubmissionPublicEndpoint.class, "emailCodes");
        field.setAccessible(true);
        return (Map<String, Object>) org.springframework.util.ReflectionUtils
            .getField(field, endpoint);
    }

    private java.lang.reflect.Field bucketField(String name) throws Exception {
        var field = emailCodes().get("visitor@example.com").getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private void expireCooldown() throws Exception {
        bucketField("lastIssuedAt").setLong(emailCodes().get("visitor@example.com"),
            System.currentTimeMillis() - 120_000L);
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
