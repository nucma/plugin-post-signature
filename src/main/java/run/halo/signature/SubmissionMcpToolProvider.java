package run.halo.signature;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import run.halo.app.core.user.service.RoleService;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.extension.index.query.Queries;
import run.halo.mcpserver.api.McpToolAnnotations;
import run.halo.mcpserver.api.McpToolDefinition;
import run.halo.mcpserver.api.McpToolException;
import run.halo.mcpserver.api.McpToolInvocation;
import run.halo.mcpserver.api.McpToolProvider;
import run.halo.mcpserver.api.McpToolResult;

/**
 * 投稿 MCP 工具：把投稿审核接入 MCP 服务，AI 助手可通过访问密钥代为
 * 查稿、驳回、采纳（采纳会生成文章草稿）。
 *
 * <p>仅当 MCP Server 插件在场时注册（见 {@link SubmissionMcpConfiguration} 的
 * {@code @ConditionalOnClass}），权限与后台「投稿管理」角色绑定——访问密钥的
 * 工具白名单之外，还要有对应角色才能执行。</p>
 *
 * <p>工具集（全部走 CRD 域与管理端点同一套业务规则）：
 * <ul>
 *   <li>{@code list_submissions} 按状态列投稿摘要（不回正文，控制返回体积）。</li>
 *   <li>{@code get_submission} 读一篇投稿全文。</li>
 *   <li>{@code reject_submission} 驳回（带理由，会发邮件给投稿人）。</li>
 *   <li>{@code accept_submission} 采纳（生成文章草稿并回填关联）。</li>
 *   <li>{@code mark_submission_done} 标记已处理（发通知；已驳回需先恢复）。</li>
 *   <li>{@code restore_submission_pending} 恢复为待处理（不发通知的撤销动作）。</li>
 *   <li>{@code send_test_mail} 向后台设置的收稿邮箱发测试邮件，验证邮件配置。</li>
 * </ul>
 *
 * @since 0.0.6
 */
public class SubmissionMcpToolProvider implements McpToolProvider {

    static final String VIEW_ROLE = SubmissionRoles.VIEW_ROLE;
    static final String MANAGE_ROLE = SubmissionRoles.MANAGE_ROLE;
    static final String SUPER_ROLE = SubmissionRoles.SUPER_ROLE;
    static final String ADMIN_ROLE = SubmissionRoles.ADMIN_ROLE;

    static final List<String> STATUSES = List.of("PENDING", "APPROVED", "REJECTED", "DONE");

    private final RoleService roleService;
    private final ReactiveExtensionClient client;
    private final SubmissionAcceptService acceptService;
    private final SubmissionMailNotifier mailNotifier;

    public SubmissionMcpToolProvider(RoleService roleService,
        ReactiveExtensionClient client, SubmissionAcceptService acceptService,
        SubmissionMailNotifier mailNotifier) {
        this.roleService = roleService;
        this.client = client;
        this.acceptService = acceptService;
        this.mailNotifier = mailNotifier;
    }

    @Override
    public Flux<McpToolDefinition> tools() {
        return Flux.just(listSubmissionsTool(), getSubmissionTool(),
            rejectSubmissionTool(), acceptSubmissionTool(),
            doneSubmissionTool(), pendingSubmissionTool(), sendTestMailTool());
    }

    // ---------- 权限 ----------

    Mono<Boolean> canView() {
        return hasAnyRole(SubmissionRoles.VIEW_ACCESS_ROLES);
    }

    Mono<Boolean> canManage() {
        return hasAnyRole(SubmissionRoles.MANAGE_ACCESS_ROLES);
    }

    Mono<Boolean> hasRole(String role) {
        return hasAnyRole(java.util.Set.of(role));
    }

    /** 角色查询异常一律按拒绝处理，并返回结构化 FORBIDDEN（HALO-259/306）。 */
    private Mono<Boolean> hasAnyRole(java.util.Set<String> required) {
        return currentUsername()
            .flatMap(username -> roleService.getRolesByUsername(username)
                .collect(Collectors.toSet()))
            .flatMap(roleNames -> roleService.contains(roleNames, required))
            .defaultIfEmpty(false)
            .onErrorReturn(false);
    }

    /** 与 SubmissionViewEndpoint 匿名过滤口径完全一致（HALO-255）：只挡匿名令牌与 anonymousUser。 */
    Mono<String> currentUsername() {
        return ReactiveSecurityContextHolder.getContext()
            .map(SecurityContext::getAuthentication)
            .filter(Authentication::isAuthenticated)
            .filter(auth -> !(auth instanceof org.springframework.security.authentication
                .AnonymousAuthenticationToken))
            .map(Authentication::getName)
            .filter(name -> !name.isBlank() && !"anonymousUser".equalsIgnoreCase(name));
    }

    Mono<McpToolResult> execute(McpToolInvocation invocation, Mono<Boolean> permitted,
        java.util.function.Function<Map<String, Object>, Mono<McpToolResult>> action) {
        var arguments = invocation.arguments() == null
            ? Map.<String, Object>of() : invocation.arguments();
        return permitted.flatMap(granted -> {
            if (!Boolean.TRUE.equals(granted)) {
                return Mono.just(McpToolResult.error("FORBIDDEN",
                    "The access key owner needs the submission view or manage permission."));
            }
            return action.apply(arguments);
        });
    }

    // ---------- 工具 ----------

    private McpToolDefinition listSubmissionsTool() {
        return McpToolDefinition.builder()
            .name("list_submissions")
            .title("List submissions")
            .description("List visitor submissions with optional status filter. Returns "
                + "summary fields (title, author, contact, type, status, creation time) "
                + "without the body content.")
            .displayTitle("列出投稿")
            .displayDescription("按状态列出访客投稿摘要，需投稿查看权限。")
            .category("投稿审核")
            .inputSchema(objectSchema(Map.of(
                "status", enumProperty(STATUSES, "Filter by status; omit for all."),
                "page", integerProperty("Page number, default 1."),
                "size", integerProperty("Page size, default 20, max 50.")),
                List.of()))
            .annotations(McpToolAnnotations.readOnly("List submissions"))
            .permission(invocation -> canView())
            .handler(invocation -> execute(invocation, canView(), this::doList))
            .build();
    }

    private McpToolDefinition getSubmissionTool() {
        return McpToolDefinition.builder()
            .name("get_submission")
            .title("Get a submission")
            .description("Get one submission with full body content by name.")
            .displayTitle("读取投稿")
            .displayDescription("按名称读取一篇投稿全文，需投稿查看权限。")
            .category("投稿审核")
            .inputSchema(objectSchema(Map.of(
                "name", stringProperty("Submission metadata name.")),
                List.of("name")))
            .annotations(McpToolAnnotations.readOnly("Get a submission"))
            .permission(invocation -> canView())
            .handler(invocation -> execute(invocation, canView(), this::doGet))
            .build();
    }

    private McpToolDefinition rejectSubmissionTool() {
        return McpToolDefinition.builder()
            .name("reject_submission")
            .title("Reject a submission")
            .description("Reject a PENDING submission with an optional reason; the reason "
                + "is emailed to the submitter. Only PENDING submissions can be rejected.")
            .displayTitle("驳回投稿")
            .displayDescription("驳回待处理投稿并把理由邮件通知投稿人，需投稿管理权限。")
            .category("投稿审核")
            .inputSchema(objectSchema(Map.of(
                "name", stringProperty("Submission metadata name."),
                "reason", stringProperty("Rejection reason, max 500 chars, emailed to "
                    + "the submitter.")),
                List.of("name")))
            .annotations(McpToolAnnotations.defaults("Reject a submission"))
            .permission(invocation -> canManage())
            .handler(invocation -> execute(invocation, canManage(), this::doReject))
            .build();
    }

    private McpToolDefinition acceptSubmissionTool() {
        return McpToolDefinition.builder()
            .name("accept_submission")
            .title("Accept a submission")
            .description("Accept a PENDING submission: creates a draft post from the "
                + "submission content and links it back. The draft needs manual review "
                + "and publish in the console.")
            .displayTitle("采纳投稿")
            .displayDescription("采纳投稿生成文章草稿并回填关联，需投稿管理权限。")
            .category("投稿审核")
            .inputSchema(objectSchema(Map.of(
                "name", stringProperty("Submission metadata name.")),
                List.of("name")))
            .annotations(McpToolAnnotations.defaults("Accept a submission"))
            .permission(invocation -> canManage())
            .handler(invocation -> execute(invocation, canManage(), this::doAccept))
            .build();
    }

    private McpToolDefinition doneSubmissionTool() {
        return McpToolDefinition.builder()
            .name("mark_submission_done")
            .title("Mark a submission as handled")
            .description("Mark a submission as DONE and email the submitter. Already-DONE "
                + "submissions are returned as-is without sending a second email; REJECTED "
                + "ones must be restored to PENDING first.")
            .displayTitle("标记已处理")
            .displayDescription("把投稿标记为已处理并邮件通知投稿人；已驳回的稿件需先恢复为待处理。"
                + "需投稿管理权限。")
            .category("投稿审核")
            .inputSchema(objectSchema(Map.of(
                "name", stringProperty("Submission metadata name.")),
                List.of("name")))
            .annotations(McpToolAnnotations.defaults("Mark a submission as handled"))
            .permission(invocation -> canManage())
            .handler(invocation -> execute(invocation, canManage(), this::doDone))
            .build();
    }

    private McpToolDefinition pendingSubmissionTool() {
        return McpToolDefinition.builder()
            .name("restore_submission_pending")
            .title("Restore a submission to pending")
            .description("Move a submission back to PENDING without notifying anyone. Use it to "
                + "undo a mistaken accept, reject or done.")
            .displayTitle("恢复为待处理")
            .displayDescription("把投稿状态改回待处理，不发任何通知，用于撤销误操作。"
                + "需投稿管理权限。")
            .category("投稿审核")
            .inputSchema(objectSchema(Map.of(
                "name", stringProperty("Submission metadata name.")),
                List.of("name")))
            .annotations(McpToolAnnotations.defaults("Restore a submission to pending"))
            .permission(invocation -> canManage())
            .handler(invocation -> execute(invocation, canManage(), this::doPending))
            .build();
    }

    private McpToolDefinition sendTestMailTool() {
        return McpToolDefinition.builder()
            .name("send_test_mail")
            .title("Send a test email")
            .description("Dispatch a test submission notification to the receive email configured "
                + "in the plugin settings and report the resolved recipient. Dispatch only means "
                + "the notification chain accepted it, not that SMTP delivered it. "
                + "No submission is created.")
            .displayTitle("发送测试邮件")
            .displayDescription("向后台设置的收稿邮箱发送一封测试通知，返回实际收件人；"
                + "派发成功不等于送达，收不到请查 SMTP 配置与插件日志。需投稿管理权限。")
            .category("投稿审核")
            .inputSchema(objectSchema(Map.of(), List.of()))
            .annotations(McpToolAnnotations.defaults("Send a test email"))
            .permission(invocation -> canManage())
            .handler(invocation -> execute(invocation, canManage(), args -> doSendTestMail()))
            .build();
    }

    // ---------- 实现 ----------

    private Mono<McpToolResult> doList(Map<String, Object> args) {
        var status = stringArg(args, "status");
        if (status != null && !STATUSES.contains(status)) {
            throw invalidArgument("Argument 'status' must be one of " + STATUSES);
        }
        var page = Math.max(1, intArg(args, "page", 1));
        var size = Math.min(50, Math.max(1, intArg(args, "size", 20)));
        var builder = ListOptions.builder();
        if (status != null) {
            builder.andQuery(Queries.equal("spec.status", status));
        }
        return canManage().flatMap(manage -> client.listBy(Submission.class, builder.build(),
            run.halo.app.extension.PageRequestImpl.of(page, size))
            .map(result -> McpToolResult.success(pageContent(result, Boolean.TRUE.equals(manage)),
                summaryOf(result))));
    }

    private static String summaryOf(run.halo.app.extension.ListResult<Submission> result) {
        var items = result == null ? null : result.getItems();
        return "%d of %d submissions on page %d".formatted(
            items == null ? 0 : items.size(),
            result == null ? 0 : result.getTotal(),
            result == null ? 1 : result.getPage());
    }

    private static Map<String, Object> pageContent(
        run.halo.app.extension.ListResult<Submission> result, boolean fullContact) {
        var source = result == null || result.getItems() == null
            ? List.<Submission>of() : result.getItems();
        var items = source.stream()
            .map(submission -> summary(submission, fullContact))
            .toList();
        Map<String, Object> content = new LinkedHashMap<>();
        content.put("page", result == null ? 1 : result.getPage());
        content.put("size", result == null ? 0 : result.getSize());
        content.put("total", result == null ? 0 : result.getTotal());
        content.put("items", items);
        return content;
    }

    static Map<String, Object> summary(Submission submission) {
        return summary(submission, false);
    }

    /** HALO-259：与 UI 脱敏口径一致，只有 manage 角色才能拿到完整联系方式。 */
    static Map<String, Object> summary(Submission submission, boolean fullContact) {
        var spec = submission.getSpec();
        var contact = spec == null ? null : spec.getContact();
        Map<String, Object> content = new LinkedHashMap<>();
        content.put("name", submission == null || submission.getMetadata() == null
            ? null : submission.getMetadata().getName());
        content.put("title", spec == null ? null : spec.getTitle());
        content.put("author", spec == null ? null : spec.getAuthor());
        content.put("contact", fullContact ? contact : SubmissionViewEndpoint.maskContact(contact));
        content.put("type", spec == null || spec.getType() == null
            ? "article" : spec.getType());
        content.put("url", spec == null ? null : spec.getUrl());
        content.put("status", spec == null ? null : spec.getStatus());
        content.put("postName", spec == null ? null : spec.getPostName());
        content.put("createdAt", submission == null || submission.getMetadata() == null
            ? null : submission.getMetadata().getCreationTimestamp());
        return content;
    }

    private Mono<McpToolResult> doGet(Map<String, Object> args) {
        var name = requireString(args, "name");
        return canManage().flatMap(manage -> client.fetch(Submission.class, name)
            .map(submission -> McpToolResult.success(detail(submission, Boolean.TRUE.equals(manage)),
                "Submission detail"))
            .switchIfEmpty(Mono.just(McpToolResult.error("NOT_FOUND",
                "Submission not found: " + name))));
    }

    static Map<String, Object> detail(Submission submission) {
        return detail(submission, false);
    }

    static Map<String, Object> detail(Submission submission, boolean fullContact) {
        var content = new LinkedHashMap<>(summary(submission, fullContact));
        var spec = submission.getSpec();
        content.put("content", spec == null ? null : spec.getContent());
        content.put("source", spec == null ? null : spec.getSource());
        return content;
    }

    Mono<McpToolResult> doReject(Map<String, Object> args) {
        var name = requireString(args, "name");
        var reason = stringArg(args, "reason");
        if (reason != null && reason.length() > 500) {
            throw invalidArgument("Argument 'reason' must be at most 500 characters.");
        }
        return client.fetch(Submission.class, name)
            .switchIfEmpty(Mono.error(() -> new McpToolException("NOT_FOUND",
                "Submission not found: " + name)))
            .flatMap(submission -> {
                var spec = submission.getSpec();
                // reject 口径与后台一致：租约内 APPROVING 拒绝，租约过期允许驳回并清租约（HALO-163）
                if ("APPROVING".equals(spec == null ? null : spec.getStatus())) {
                    if (!SubmissionAcceptService.isApprovingLeaseExpired(submission)) {
                        return Mono.error(() -> new McpToolException("CONFLICT",
                            "This submission is being accepted right now. Try again later."));
                    }
                    SubmissionAcceptService.clearApprovingLease(submission);
                } else if (spec == null || !"PENDING".equals(spec.getStatus())) {
                    return Mono.error(() -> new McpToolException("INVALID_ARGUMENT",
                        "Only PENDING submissions can be rejected."));
                }
                spec.setStatus("REJECTED");
                ReviewTokens.clear(submission);
                return client.update(submission)
                    // 与后台按钮同一套行为：驳回必须给投稿人发信，否则同一业务动作
                    // 在 MCP 与后台两条链路上表现不一致。通知器内部吞异常，不会把工具调用搞挂。
                    .flatMap(updated -> mailNotifier
                        .notifyRejectedAsync(updated, reason)
                        .thenReturn(updated));
            })
            .map(updated -> McpToolResult.success(
                Map.<String, Object>of("name", updated.getMetadata().getName(),
                    "status", "REJECTED"),
                "Submission rejected"))
            .transformDeferred(mono -> structuredErrors(mono, "reject_submission"));
    }

    Mono<McpToolResult> doAccept(Map<String, Object> args) {
        var name = requireString(args, "name");
        return currentUsername()
            .defaultIfEmpty("admin")
            .flatMap(operator -> acceptService.accept(name, operator))
            // acceptService 只回结果对象，联系方式等最新值要重取后再发采纳通知。
            .flatMap(result -> client.fetch(Submission.class, name)
                .flatMap(latest -> mailNotifier.notifyAcceptedAsync(latest, result.postName()))
                .thenReturn(result))
            .map(result -> McpToolResult.success(
                Map.<String, Object>of("name", result.submissionName(),
                    "postName", result.postName(),
                    "status", "APPROVED"),
                "Submission accepted, draft post created: " + result.postName()))
            .onErrorResume(IllegalArgumentException.class, e ->
                Mono.just(McpToolResult.error("INVALID_ARGUMENT", e.getMessage())))
            // HALO-177：DB/系统故障不原样上抛，返回结构化系统错误
            .onErrorResume(error -> {
                org.slf4j.LoggerFactory.getLogger(SubmissionMcpToolProvider.class)
                    .error("MCP 采纳投稿系统异常: name={}", name, error);
                return Mono.just(McpToolResult.error("INTERNAL_ERROR",
                    "采纳失败，服务端处理异常，请稍后重试"));
            });
    }

    Mono<McpToolResult> doDone(Map<String, Object> args) {
        var name = requireString(args, "name");
        return client.fetch(Submission.class, name)
            .switchIfEmpty(Mono.error(() -> new McpToolException("NOT_FOUND",
                "Submission not found: " + name)))
            .flatMap(submission -> {
                var spec = submission.getSpec();
                if (spec == null) {
                    return Mono.error(() -> new McpToolException("INVALID_ARGUMENT",
                        "Submission has no spec."));
                }
                if ("APPROVING".equals(spec.getStatus())) {
                    if (!SubmissionAcceptService.isApprovingLeaseExpired(submission)) {
                        return Mono.error(() -> new McpToolException("CONFLICT",
                            "This submission is being accepted right now. Try again later."));
                    }
                    SubmissionAcceptService.clearApprovingLease(submission);
                }
                if ("REJECTED".equals(spec.getStatus())) {
                    return Mono.error(() -> new McpToolException("INVALID_ARGUMENT",
                        "A rejected submission cannot be marked as done. "
                            + "Restore it to PENDING first."));
                }
                if ("DONE".equals(spec.getStatus())) {
                    // 幂等：重复调用不再发第二封「已收纳」邮件。
                    return Mono.just(submission);
                }
                spec.setStatus("DONE");
                ReviewTokens.clear(submission);
                return client.update(submission)
                    .flatMap(updated -> mailNotifier.notifyDoneAsync(updated)
                        .thenReturn(updated));
            })
            .map(updated -> McpToolResult.success(
                Map.<String, Object>of("name", updated.getMetadata().getName(),
                    "status", "DONE"),
                "Submission marked as handled"))
            .transformDeferred(mono -> structuredErrors(mono, "mark_submission_done"));
    }

    Mono<McpToolResult> doPending(Map<String, Object> args) {
        var name = requireString(args, "name");
        return client.fetch(Submission.class, name)
            .switchIfEmpty(Mono.error(() -> new McpToolException("NOT_FOUND",
                "Submission not found: " + name)))
            .flatMap(submission -> {
                var spec = submission.getSpec();
                if (spec == null) {
                    return Mono.error(() -> new McpToolException("INVALID_ARGUMENT",
                        "Submission has no spec."));
                }
                if ("APPROVING".equals(spec.getStatus())) {
                    if (!SubmissionAcceptService.isApprovingLeaseExpired(submission)) {
                        return Mono.error(() -> new McpToolException("CONFLICT",
                            "This submission is being accepted right now. Try again later."));
                    }
                    SubmissionAcceptService.clearApprovingLease(submission);
                }
                spec.setStatus("PENDING");
                // 恢复待处理时旧审核令牌作废；本动作按设计不发任何通知。
                ReviewTokens.clear(submission);
                return client.update(submission);
            })
            .map(updated -> McpToolResult.success(
                Map.<String, Object>of("name", updated.getMetadata().getName(),
                    "status", "PENDING"),
                "Submission restored to pending"))
            .transformDeferred(mono -> structuredErrors(mono, "restore_submission_pending"));
    }

    /** MCP reject/done/pending 统一结构化错误返回，不让底层异常泄漏为传输层错误（HALO-177）。 */
    private static Mono<McpToolResult> structuredErrors(Mono<McpToolResult> mono, String tool) {
        return mono
            .onErrorResume(McpToolException.class, error ->
                Mono.just(McpToolResult.error(error.code(), error.getMessage())))
            .onErrorResume(error -> {
                org.slf4j.LoggerFactory.getLogger(SubmissionMcpToolProvider.class)
                    .error("MCP {} 系统异常", tool, error);
                return Mono.just(McpToolResult.error("INTERNAL_ERROR",
                    tool + " 失败，服务端处理异常，请稍后重试"));
            });
    }

    private Mono<McpToolResult> doSendTestMail() {
        // 派发 ≠ 送达：通知中心是先订阅再 emit，调用方拿到 true 只代表"已交给通知链"，
        // SMTP 连不上时投递会在后台失败并只记日志。所以把收件人一并返回，
        // 并明确写清这个区别，避免管理员看到 dispatched 就以为邮件通了。
        return mailNotifier.receiveEmail()
            .flatMap(recipient -> mailNotifier.sendTestMail()
                .map(sent -> Boolean.TRUE.equals(sent)
                    ? McpToolResult.success(
                        Map.<String, Object>of(
                            "dispatched", true,
                            "recipient", recipient,
                            "deliveryConfirmed", false,
                            "reasonType", SubmissionMailNotifier.SUBMISSION_REASON),
                        "Test mail dispatched to " + recipient
                            + ". Dispatched is not delivered: if it does not arrive within ~30s, "
                            + "check the SMTP settings and search the plugin log for "
                            + "MailConnectException.")
                    : McpToolResult.error("MAIL_DELIVERY_FAILED",
                        "Test mail could not be dispatched to " + recipient
                            + ". Check the mail notifier configuration and plugin logs.")))
            .switchIfEmpty(Mono.just(McpToolResult.error("MAIL_NOT_CONFIGURED",
                "No recipient is configured. Fill in 收稿邮箱 (receiveEmail) or 管理员抄送邮箱 "
                    + "(adminEmail) in the plugin settings before sending a test mail.")));
    }

    // ---------- 参数与 schema 工具 ----------

    static McpToolException invalidArgument(String message) {
        return new McpToolException("INVALID_ARGUMENT", message);
    }

    static String requireString(Map<String, Object> args, String key) {
        var value = stringArg(args, key);
        if (value == null) {
            throw invalidArgument("Argument '" + key + "' is required.");
        }
        return value;
    }

    static String stringArg(Map<String, Object> args, String key) {
        return switch (args.get(key)) {
            case null -> null;
            case String value -> value.isBlank() ? null : value.trim();
            case Number value -> value.toString();
            case Boolean value -> value.toString();
            default -> null;
        };
    }

    static int intArg(Map<String, Object> args, String key, int defaultValue) {
        return switch (args.get(key)) {
            case null -> defaultValue;
            case Number value -> value.intValue();
            case String value -> {
                try {
                    yield Integer.parseInt(value.trim());
                } catch (NumberFormatException ex) {
                    yield defaultValue;
                }
            }
            default -> defaultValue;
        };
    }

    static Map<String, Object> objectSchema(Map<String, Object> properties,
        List<String> required) {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", "object");
        schema.put("properties", properties);
        if (!required.isEmpty()) {
            schema.put("required", required);
        }
        schema.put("additionalProperties", false);
        return schema;
    }

    static Map<String, Object> stringProperty(String description) {
        return property("string", description);
    }

    static Map<String, Object> integerProperty(String description) {
        return property("integer", description);
    }

    static Map<String, Object> enumProperty(List<String> values, String description) {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", "string");
        schema.put("enum", values);
        if (description != null) {
            schema.put("description", description);
        }
        return schema;
    }

    static Map<String, Object> property(String type, String description) {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", type);
        if (description != null) {
            schema.put("description", description);
        }
        return schema;
    }
}
