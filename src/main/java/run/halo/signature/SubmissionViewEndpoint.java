package run.halo.signature;

import static org.springdoc.webflux.core.fn.SpringdocRouteBuilder.route;
import static run.halo.app.extension.index.query.Queries.equal;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;
import org.springframework.data.domain.Sort;
import org.springframework.http.MediaType;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Mono;
import run.halo.app.core.extension.endpoint.CustomEndpoint;
import run.halo.app.core.user.service.RoleService;
import run.halo.app.extension.GroupVersion;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.PageRequestImpl;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.plugin.ApiVersion;

/**
 * 投稿只读视图端点（HALO-091）：供「投稿查看」角色使用。
 *
 * <p>标准 CRD 的 get/list 会返回完整实体（含 {@code metadata.annotations} 里的审核令牌哈希、
 * {@code spec.ip} 与 {@code spec.contact}），因此只读角色不再授予标准 CRUD 读取权限，
 * 改由本端点输出脱敏视图：联系方式打码、永不输出 IP、注解与令牌；
 * 内容、标题、署名、状态等审核所需字段照常提供。</p>
 *
 * <p>审核写操作仍然需要「投稿管理」角色或合法邮件审核令牌，只读角色无法越权审核。</p>
 *
 * @since 0.0.22
 */
@Component
@RequiredArgsConstructor
@ApiVersion("api.plugin.halo.run/v1alpha1")
public class SubmissionViewEndpoint implements CustomEndpoint {

    /** 与 roleTemplate.yaml、SubmissionMcpToolProvider 保持一致的权限角色名。 */
    static final String VIEW_ROLE = "role-template-signature-submission-view";
    static final String MANAGE_ROLE = "role-template-signature-submission-manage";
    /** Halo 2.27 超级管理员角色名（AuthorityUtils.SUPER_ROLE_NAME），显式列出防锁出（HALO-091/255/265/306）。 */
    static final String SUPER_ROLE = "super-role";
    /** Halo 内置 admin 角色名，配合 roleTemplate 的 aggregate-to-admin 标签。 */
    static final String ADMIN_ROLE = "admin";

    private final ReactiveExtensionClient client;
    private final SubmissionMailNotifier mailNotifier;
    private final RoleService roleService;

    @Override
    public RouterFunction<ServerResponse> endpoint() {
        final var tag = "api.plugin.halo.run/v1alpha1/SubmissionView";
        return route()
            .GET("/plugins/PluginPostSignature/submissions-view", this::listOrGet,
                builder -> builder.operationId("ListOrGetRedactedSubmissions")
                    .description("List or get redacted submissions for the submission view role")
                    .tag(tag))
            .GET("/plugins/PluginPostSignature/submission-status", this::status,
                builder -> builder.operationId("GetSubmissionConfigStatus")
                    .description("Submission channel and mail configuration status (no secrets)")
                    .tag(tag))
            .build();
    }

    @Override
    public GroupVersion groupVersion() {
        return GroupVersion.parseAPIVersion("api.plugin.halo.run/v1alpha1");
    }

    /**
     * 代码内显式鉴权（HALO-091/255）：本端点位于 api.plugin.halo.run 公开域，
     * 核心通配 get/list 对匿名放行，不能只依赖 RBAC，必须在这里校验查看/管理角色。
     */
    private Mono<Boolean> hasViewAccess() {
        // DefaultRoleService.contains 会对 super-role 直接返回 true，并展开角色依赖与
        // aggregateToRoles 聚合；这里仍显式列出 super-role/admin，避免不同版本口径漂移（HALO-306）。
        return currentRoles()
            .flatMap(roles -> roleService.contains(roles,
                Set.of(VIEW_ROLE, MANAGE_ROLE, SUPER_ROLE, ADMIN_ROLE)))
            .defaultIfEmpty(false)
            .onErrorReturn(false);
    }

    /** 投稿管理角色可看完整联系方式（HALO-265）；查看角色只能看打码视图。 */
    private Mono<Boolean> canManage() {
        return currentRoles()
            .flatMap(roles -> roleService.contains(roles,
                Set.of(MANAGE_ROLE, SUPER_ROLE, ADMIN_ROLE)))
            .defaultIfEmpty(false)
            .onErrorReturn(false);
    }

    private Mono<Set<String>> currentRoles() {
        return ReactiveSecurityContextHolder.getContext()
            .map(SecurityContext::getAuthentication)
            .filter(Authentication::isAuthenticated)
            // Spring Security 匿名令牌的 isAuthenticated() 为 true，必须单独挡掉（HALO-255）
            .filter(auth -> !(auth instanceof org.springframework.security.authentication
                .AnonymousAuthenticationToken))
            .map(Authentication::getName)
            .filter(StringUtils::isNotBlank)
            .filter(name -> !"anonymousUser".equalsIgnoreCase(name)
                && !"anonymous".equalsIgnoreCase(name))
            .flatMap(username -> roleService.getRolesByUsername(username)
                .collect(Collectors.toSet()));
    }

    private static Mono<ServerResponse> forbidden() {
        return ServerResponse.status(403).contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of("title", "无权访问", "detail", "需要投稿查看或投稿管理权限"));
    }

    private Mono<ServerResponse> status(ServerRequest request) {
        return hasViewAccess().flatMap(allowed -> allowed
            ? mailNotifier.configStatus()
                .flatMap(status -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(status))
            : forbidden());
    }

    private Mono<ServerResponse> listOrGet(ServerRequest request) {
        return hasViewAccess().flatMap(allowed -> allowed
            ? canManage().flatMap(manage -> doListOrGet(request, manage))
            : forbidden());
    }

    private Mono<ServerResponse> doListOrGet(ServerRequest request, boolean manage) {
        var name = request.queryParam("name").filter(StringUtils::isNotBlank).orElse(null);
        if (name != null) {
            return client.fetch(Submission.class, name.trim())
                .map(submission -> view(submission, manage))
                .flatMap(view -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(view))
                .switchIfEmpty(ServerResponse.status(404).contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(Map.of("title", "投稿不存在", "detail", "未找到该投稿")));
        }
        int page = Math.max(1, parsePositiveInt(request.queryParam("page").orElse("1"), 1));
        int size = Math.min(100, parsePositiveInt(request.queryParam("size").orElse("20"), 20));
        var builder = ListOptions.builder();
        request.queryParam("status").filter(StringUtils::isNotBlank)
            .ifPresent(status -> builder.andQuery(equal("spec.status", status.trim())));
        return client.listBy(Submission.class, builder.build(),
                PageRequestImpl.of(page, size, Sort.by(Sort.Order.desc("metadata.creationTimestamp"))))
            .map(result -> new RedactedSubmissionPage(
                result.getItems() == null ? List.<Map<String, Object>>of()
                    : result.getItems().stream()
                        .map(submission -> view(submission, manage)).toList(),
                result.getTotal(), page, size))
            .flatMap(data -> ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                .bodyValue(data));
    }

    /**
     * 输出与后台 UI 相同形状的视图，绝不携带 metadata.annotations / spec.ip；
     * 管理角色返回完整联系方式，仅查看角色打码（HALO-091/265）。
     * 用 LinkedHashMap 允许历史/导入数据中缺失的 metadata.name/creationTimestamp 为 null（HALO-266）。
     */
    static Map<String, Object> view(Submission submission, boolean fullContact) {
        var spec = submission.getSpec();
        var metadata = submission.getMetadata();
        var redactedSpec = new LinkedHashMap<String, Object>();
        redactedSpec.put("title", spec == null ? null : spec.getTitle());
        redactedSpec.put("content", spec == null ? null : spec.getContent());
        redactedSpec.put("author", spec == null ? null : spec.getAuthor());
        var contact = spec == null ? null : spec.getContact();
        redactedSpec.put("contact", fullContact ? contact : maskContact(contact));
        redactedSpec.put("type", spec == null ? null : spec.getType());
        redactedSpec.put("url", spec == null ? null : spec.getUrl());
        redactedSpec.put("source", spec == null ? null : spec.getSource());
        redactedSpec.put("status", spec == null ? null : spec.getStatus());
        redactedSpec.put("postName", spec == null ? null : spec.getPostName());
        var metadataView = new LinkedHashMap<String, Object>();
        metadataView.put("name", metadata == null ? null : metadata.getName());
        metadataView.put("creationTimestamp", metadata == null || metadata.getCreationTimestamp() == null
            ? null : metadata.getCreationTimestamp().toString());
        var result = new LinkedHashMap<String, Object>();
        result.put("metadata", metadataView);
        result.put("spec", redactedSpec);
        return result;
    }

    static Map<String, Object> redacted(Submission submission) {
        return view(submission, false);
    }

    /** 联系方式打码：仅保留首字符与域名，避免只读角色拿到完整联系方式（HALO-091）。 */
    static String maskContact(String contact) {
        if (StringUtils.isBlank(contact)) {
            return "";
        }
        var trimmed = contact.trim();
        if (!SubmissionMailNotifier.isEmail(trimmed)) {
            return "***";
        }
        int at = trimmed.indexOf('@');
        var local = trimmed.substring(0, at);
        var domain = trimmed.substring(at + 1);
        return local.substring(0, 1) + "***@" + domain.toLowerCase(Locale.ROOT);
    }

    private static int parsePositiveInt(String raw, int fallback) {
        try {
            int value = Integer.parseInt(raw.trim());
            return value > 0 ? value : fallback;
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** 脱敏投稿分页。 */
    public record RedactedSubmissionPage(List<Map<String, Object>> items, long total, int page,
        int size) {}
}
