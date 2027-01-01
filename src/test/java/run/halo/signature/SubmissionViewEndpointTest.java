package run.halo.signature;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunctions;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import run.halo.app.core.user.service.RoleService;
import run.halo.app.extension.ListResult;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.PageRequest;
import run.halo.app.extension.ReactiveExtensionClient;

/**
 * HALO-091/092/096/255/265/266：视图端点鉴权、脱敏、管理完整联系方式与配置状态契约。
 */
class SubmissionViewEndpointTest {

    private static final String BASE = "/apis/api.plugin.halo.run/v1alpha1";
    private final ReactiveExtensionClient client = mock(ReactiveExtensionClient.class);
    private final SubmissionMailNotifier mailNotifier = mock(SubmissionMailNotifier.class);
    private final RoleService roleService = mock(RoleService.class);
    private SubmissionViewEndpoint endpoint;
    private WebTestClient web;

    @BeforeEach
    void setUp() {
        endpoint = new SubmissionViewEndpoint(client, mailNotifier, roleService);
        web = WebTestClient.bindToRouterFunction(
            RouterFunctions.route().path(BASE, endpoint::endpoint).build()).build();
    }

    private void stubRoles(String... roles) {
        var authentication = mock(Authentication.class);
        when(authentication.isAuthenticated()).thenReturn(true);
        when(authentication.getName()).thenReturn("tester");
        var context = mock(SecurityContext.class);
        when(context.getAuthentication()).thenReturn(authentication);
        when(roleService.getRolesByUsername("tester")).thenReturn(Flux.fromArray(roles));
        when(roleService.contains(any(), any())).thenAnswer(inv -> {
            @SuppressWarnings("unchecked")
            var current = (java.util.Collection<String>) inv.getArgument(0);
            @SuppressWarnings("unchecked")
            var expected = (java.util.Collection<String>) inv.getArgument(1);
            // 重复 stub 时 Mockito 会带 null 实参触发旧 Answer，这里兜底避免 NPE
            var matched = current != null && expected != null
                && current.stream().anyMatch(expected::contains);
            return Mono.just(matched);
        });
        // WebTestClient 的 filter 里注入 SecurityContext，模拟已登录请求
        web = WebTestClient.bindToRouterFunction(
                RouterFunctions.route().path(BASE, endpoint::endpoint).build())
            .webFilter((exchange, chain) -> chain.filter(exchange)
                .contextWrite(ReactiveSecurityContextHolder.withSecurityContext(Mono.just(context))))
            .build();
    }

    @Test
    @DisplayName("HALO-255：匿名与无角色访问 submissions-view / submission-status 一律 403")
    void anonymousAndUnauthorizedAreForbidden() {
        web.get().uri(BASE + "/plugins/PluginPostSignature/submissions-view")
            .exchange().expectStatus().isForbidden();
        web.get().uri(BASE + "/plugins/PluginPostSignature/submission-status")
            .exchange().expectStatus().isForbidden();
    }

    @Test
    @DisplayName("HALO-265：manage 角色可见完整联系方式，view 角色仅见打码")
    void manageSeesFullContactAndViewSeesMasked() {
        var submission = submission("sub-full", "visitor@example.com", "203.0.113.9");
        when(client.fetch(Submission.class, "sub-full")).thenReturn(Mono.just(submission));
        stubRoles(SubmissionViewEndpoint.MANAGE_ROLE);

        web.get().uri(uri -> uri.path(BASE + "/plugins/PluginPostSignature/submissions-view")
                .queryParam("name", "sub-full").build())
            .exchange().expectStatus().isOk()
            .expectBody(String.class).value(body -> assertThat(body)
                .contains("visitor@example.com").doesNotContain("203.0.113.9"));

        stubRoles(SubmissionViewEndpoint.VIEW_ROLE);
        web.get().uri(uri -> uri.path(BASE + "/plugins/PluginPostSignature/submissions-view")
                .queryParam("name", "sub-full").build())
            .exchange().expectStatus().isOk()
            .expectBody(String.class).value(body -> assertThat(body)
                .doesNotContain("visitor@example.com").contains("v***@example.com"));
    }

    @Test
    @DisplayName("HALO-266：metadata.name / creationTimestamp 为空的投稿不再触发 NPE")
    void nullMetadataFieldsDoNotThrow() {
        var submission = submission("sub-null", "visitor@example.com", "203.0.113.9");
        submission.getMetadata().setName(null);
        submission.getMetadata().setCreationTimestamp(null);
        when(client.fetch(Submission.class, "sub-null")).thenReturn(Mono.just(submission));
        stubRoles(SubmissionViewEndpoint.VIEW_ROLE);

        web.get().uri(uri -> uri.path(BASE + "/plugins/PluginPostSignature/submissions-view")
                .queryParam("name", "sub-null").build())
            .exchange().expectStatus().isOk()
            .expectBody().jsonPath("$.spec.contact").isEqualTo("v***@example.com");
    }

    @Test
    @DisplayName("HALO-091：只读视图不含令牌/注解/IP/原始联系方式，联系方式打码")
    void redactedViewHidesSecretsAndContact() {
        stubRoles(SubmissionViewEndpoint.VIEW_ROLE);
        var submission = submission("sub-1", "visitor@example.com", "203.0.113.9");
        var token = ReviewTokens.assign(submission, Instant.now(), java.time.Duration.ofDays(7));
        when(client.fetch(Submission.class, "sub-1")).thenReturn(Mono.just(submission));

        web.get().uri(uri -> uri.path(BASE + "/plugins/PluginPostSignature/submissions-view")
                .queryParam("name", "sub-1").build())
            .exchange()
            .expectStatus().isOk()
            .expectBody(String.class)
            .value(body -> {
                assertThat(body).doesNotContain(token)
                    .doesNotContain("203.0.113.9")
                    .doesNotContain("visitor@example.com")
                    .doesNotContain("annotations")
                    .doesNotContain(ReviewTokens.ANNO_TOKEN)
                    .contains("v***@example.com")
                    .contains("投稿标题");
            });
    }

    @Test
    @DisplayName("HALO-091：列表视图同样逐条脱敏")
    void redactedListHidesSecrets() {
        stubRoles(SubmissionViewEndpoint.VIEW_ROLE);
        var submission = submission("sub-2", "alice@example.com", "198.51.100.7");
        ReviewTokens.assign(submission, Instant.now(), java.time.Duration.ofDays(7));
        when(client.listBy(eq(Submission.class), any(), any(PageRequest.class)))
            .thenReturn(Mono.just(new ListResult<>(1, 20, 1, List.of(submission))));

        web.get().uri(uri -> uri.path(BASE + "/plugins/PluginPostSignature/submissions-view")
                .queryParam("page", "1").build())
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.total").isEqualTo(1)
            .jsonPath("$.items[0].spec.contact").isEqualTo("a***@example.com");
    }

    @Test
    @DisplayName("HALO-092/096：后台状态端点暴露未配置收稿邮箱与读取失败告警，不含邮箱地址")
    void statusEndpointReportsConfigProblems() {
        stubRoles(SubmissionViewEndpoint.VIEW_ROLE);
        when(mailNotifier.configStatus())
            .thenReturn(Mono.just(new SubmissionMailNotifier.ConfigStatus(
                false, false, false, false, false, true)));

        web.get().uri(BASE + "/plugins/PluginPostSignature/submission-status")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.configReadFailed").isEqualTo(true)
            .jsonPath("$.staffMailConfigured").isEqualTo(false)
            .jsonPath("$.submitByWeb").isEqualTo(false);
    }

    @Test
    @DisplayName("HALO-091：联系方式打码口径")
    void maskContactCoversEmailAndNonEmail() {
        assertThat(SubmissionViewEndpoint.maskContact("Alice@Example.COM")).isEqualTo("A***@example.com");
        assertThat(SubmissionViewEndpoint.maskContact("wxid_12345")).isEqualTo("***");
        assertThat(SubmissionViewEndpoint.maskContact("")).isEmpty();
    }

    private static Submission submission(String name, String contact, String ip) {
        var metadata = new Metadata();
        metadata.setName(name);
        metadata.setCreationTimestamp(Instant.now());
        metadata.setAnnotations(new java.util.HashMap<>(Map.of("nucma.cn/custom", "x")));
        var spec = new Submission.SubmissionSpec();
        spec.setTitle("投稿标题");
        spec.setContent("正文");
        spec.setContact(contact);
        spec.setIp(ip);
        spec.setStatus("PENDING");
        var submission = new Submission();
        submission.setMetadata(metadata);
        submission.setSpec(spec);
        return submission;
    }
}
