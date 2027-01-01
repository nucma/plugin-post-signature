package run.halo.signature;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;

import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import org.springframework.data.domain.Sort;
import run.halo.app.core.extension.User;
import run.halo.app.core.extension.content.Post;
import run.halo.app.core.extension.content.Snapshot;
import run.halo.app.core.user.service.RoleService;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Ref;

/**
 * 投稿采纳服务：把一篇待处理投稿转成 Halo 文章草稿。
 *
 * <p>产物形态（与控制台手动建稿一致，方便站长直接编辑发布）：
 * <ul>
 *   <li>Post：{@code spec.publish=false} 的草稿，slug 用 UUID 前缀避免中文 slug 兼容问题；
 *       标题/正文取投稿内容，署名写入 {@code nucma.cn/author}（主题已有的署名契约），
 *       来源投稿名写入 {@code nucma.cn/from-submission} 建立双向关联。</li>
 *   <li>Snapshot（content.halo.run/v1alpha1/Snapshot）：base 快照，rawType=html，
 *       正文按段落转 HTML 后整体放入 rawPatch——与站点现有文章的快照形态一致。</li>
 *   <li>Submission：状态置 APPROVED，{@code spec.postName} 记录生成的文章名。</li>
 * </ul>
 *
 * <p>只允许采纳 PENDING 状态的投稿；重复采纳、已驳回/已处理一律报错，
 * 避免同一篇投稿生成多份草稿。</p>
 *
 * @since 0.0.6
 */
@Component
public class SubmissionAcceptService {

    /** 署名注解键：主题文章页读取该键展示署名。 */
    public static final String AUTHOR_ANNO = "nucma.cn/author";

    /** 来源投稿注解键：文章 → 投稿的反向关联。 */
    public static final String FROM_SUBMISSION_ANNO = "nucma.cn/from-submission";

    /** APPROVING 抢占租约时间戳注解；超时未完成视为崩溃残留，可被重新抢占（HALO-163）。 */
    public static final String APPROVING_AT_ANNO = "nucma.cn/approving-at";

    /** APPROVING 抢占版本号：旧采纳不得释放/覆盖新抢占（HALO-163/229）。 */
    public static final String APPROVING_CLAIM_ANNO = "nucma.cn/approving-claim";

    /** 生成草稿归属的 claim 版本：回滚删除前必须重取校验，防止误删新 claim 同名草稿（HALO-258）。 */
    public static final String CREATED_BY_CLAIM_ANNO = "nucma.cn/created-by-claim";

    /** 投稿标题/内容指纹：孤儿清理只删仍属本投稿且未被人工改写的未发布草稿（HALO-257）。 */
    public static final String SUBMISSION_FINGERPRINT_ANNO = "nucma.cn/submission-fingerprint";

    /** APPROVING 租约：超过该时长仍停在 APPROVING 视为上次采纳崩溃，允许恢复（HALO-163）。 */
    static final Duration APPROVING_LEASE = Duration.ofMinutes(5);
    /** 长采纳期间的心跳间隔（远小于租约），防止在建草稿被误判为崩溃孤儿（HALO-094/229）。 */
    static final Duration LEASE_HEARTBEAT = Duration.ofSeconds(30);

    /** 撞名时最多尝试的后缀数量（HALO-205）。 */
    private static final int MAX_NAME_SUFFIX = 20;

    /** 允许作为文章 owner 的管理员角色（HALO-102）。 */
    private static final Set<String> ADMIN_ROLES = Set.of(
        "role-template-super-admin", "role-template-admin",
        SubmissionMcpToolProvider.MANAGE_ROLE);

    private final ReactiveExtensionClient client;
    private final RoleService roleService;

    public SubmissionAcceptService(ReactiveExtensionClient client, RoleService roleService) {
        this.client = client;
        this.roleService = roleService;
    }

    /**
     * 采纳投稿：先用乐观锁把状态抢占为中间态 {@code APPROVING}，再生成草稿、回填并置 APPROVED。
     *
     * <p>并发双路采纳同一投稿时只有一路能抢到 {@code APPROVING}，另一路得到「正在被处理」；
     * 中途任一步失败都会删除已建的 Post/Snapshot 并把状态回滚为 PENDING，可安全重试。
     * Post 的 metadata.name 由投稿名确定性派生，重试不会产生第二篇草稿。</p>
     *
     * @param submissionName 投稿 metadata.name
     * @param operator 执行采纳的后台用户名（写入文章 spec.owner）
     * @return 采纳结果（文章名 + 投稿名）
     */
    public Mono<AcceptResult> accept(String submissionName, String operator) {
        return resolveOwner(operator)
            .flatMap(owner -> claimApproving(submissionName)
                .flatMap(claim -> {
                    var submission = claim.submission();
                    final String baseName = deterministicPostName(submission.getMetadata().getName());
                    final java.util.concurrent.atomic.AtomicReference<String> postNameRef =
                        new java.util.concurrent.atomic.AtomicReference<>();
                    final java.util.concurrent.atomic.AtomicReference<String> snapshotRef =
                        new java.util.concurrent.atomic.AtomicReference<>();
                    final java.util.concurrent.atomic.AtomicBoolean postCreated =
                        new java.util.concurrent.atomic.AtomicBoolean(false);
                    // 心跳刷新租约，避免慢采纳期间被并发第二路当成崩溃残留（HALO-094/229）
                    var heartbeat = startLeaseHeartbeat(submissionName, claim.claimId());
                    // 租约过期后重新抢占：先清理上次崩溃残留的、明确属于本投稿的孤儿草稿（HALO-094/229）
                    return (claim.recovered() ? cleanupOrphansFor(submissionName) : Mono.<Void>empty())
                        .then(Mono.defer(() -> availablePostName(baseName, 1)))
                        .switchIfEmpty(Mono.error(new IllegalArgumentException(
                            "同名文章过多，无法自动换名采纳，请先在后台清理同名草稿后重试")))
                        .flatMap(postName -> createPostWithConflictRetry(submission, owner,
                                baseName, postName, claim.claimId(), 1))
                        .doOnNext(created -> {
                            postNameRef.set(created.getMetadata().getName());
                            postCreated.set(true);
                        })
                        .flatMap(post -> createBaseSnapshot(post, submission, claim.claimId())
                            .doOnNext(snapshotRef::set)
                            .flatMap(snapshotName -> linkPostToSnapshot(post, snapshotName))
                            .thenReturn(post.getMetadata().getName()))
                        .flatMap(name -> markApproved(submissionName, name, claim.claimId()))
                        .doFinally(signal -> heartbeat.dispose())
                        .onErrorResume(error -> {
                            // 回滚只删本次调用、且仍带本次 claim 归属的 Post/Snapshot（HALO-258）
                            var rollback = Mono.<Void>empty();
                            var createdPostName = postNameRef.get();
                            if (postCreated.get() && createdPostName != null) {
                                rollback = rollback.then(deleteQuietlyIfClaim(Post.class,
                                    createdPostName, claim.claimId()));
                            }
                            var createdSnapshot = snapshotRef.get();
                            if (createdSnapshot != null) {
                                rollback = rollback.then(deleteQuietlyIfClaim(Snapshot.class,
                                    createdSnapshot, claim.claimId()));
                            }
                            return rollback
                                .then(releaseClaim(submissionName, claim.claimId()))
                                .then(Mono.error(error instanceof ClaimConflictException
                                    ? new IllegalArgumentException(error.getMessage())
                                    : error instanceof IllegalArgumentException ? error
                                    : new IllegalArgumentException("创建草稿失败，已回滚："
                                        + StringUtils.defaultIfBlank(error.getMessage(), "未知错误"))));
                        });
                }))
            .map(postName -> new AcceptResult(postName, submissionName));
    }

    /** 抢占结果：携带本次版本号，确保旧采纳不能干扰新抢占（HALO-163/229）。 */
    private record Claim(Submission submission, String claimId, boolean recovered) {}

    /**
     * 采纳操作者归一为真实存在的启用管理员用户名（HALO-102）：邮件快捷审核传入的
     * 固定标识 {@link ReviewTokens#OPERATOR} 不是用户，落进 Post.spec.owner 会让
     * 后台作者列异常；此处只选启用且具备管理员/投稿管理角色的用户，无候选直接报错中止。
     */
    private Mono<String> resolveOwner(String operator) {
        var candidate = StringUtils.trimToNull(operator);
        if (candidate != null && !ReviewTokens.OPERATOR.equals(candidate)) {
            return enabledAdmin(candidate)
                .switchIfEmpty(Mono.defer(this::firstAdminUser));
        }
        return enabledAdmin("admin")
            .switchIfEmpty(Mono.defer(this::firstAdminUser));
    }

    private Mono<String> enabledAdmin(String username) {
        return client.fetch(User.class, username)
            .filter(SubmissionAcceptService::isEnabledUser)
            .flatMap(user -> hasAdminRole(username)
                .filter(Boolean::booleanValue)
                .map(ignored -> username));
    }

    private Mono<Boolean> hasAdminRole(String username) {
        if (roleService == null) {
            return Mono.just(false);
        }
        return roleService.getRolesByUsername(username)
            .collect(Collectors.toSet())
            .flatMap(roles -> roleService.contains(roles, ADMIN_ROLES))
            .defaultIfEmpty(false)
            .onErrorReturn(false);
    }

    private static boolean isEnabledUser(User user) {
        return user != null && user.getMetadata() != null
            && StringUtils.isNotBlank(user.getMetadata().getName())
            && (user.getSpec() == null || !Boolean.TRUE.equals(user.getSpec().getDisabled()));
    }

    /** 按用户名排序取第一个启用的管理员，无候选报错中止，绝不写入不存在的 owner（HALO-102）。 */
    private Mono<String> firstAdminUser() {
        return client.listAll(User.class, new ListOptions(), Sort.by(Sort.Order.asc("metadata.name")))
            .filter(SubmissionAcceptService::isEnabledUser)
            .flatMap(user -> hasAdminRole(user.getMetadata().getName())
                .filter(Boolean::booleanValue)
                .map(ignored -> user.getMetadata().getName()))
            .next()
            .switchIfEmpty(Mono.error(new IllegalArgumentException(
                "未找到可用的启用管理员账号，无法采纳投稿，请先在 Halo 后台创建管理员")));
    }

    /**
     * 找可用的文章名：base 空闲就用 base，否则依次尝试 base-2..base-N（截断保证 ≤63 字符）。
     * 找不到返回空流，由调用方报错。
     */
    private Mono<String> availablePostName(String base, int attempt) {
        if (attempt > MAX_NAME_SUFFIX) {
            return Mono.empty();
        }
        var candidate = attempt == 1 ? base : withSuffix(base, attempt);
        return client.fetch(Post.class, candidate)
            .hasElement()
            .flatMap(exists -> exists
                ? availablePostName(base, attempt + 1)
                : Mono.just(candidate));
    }

    private static String withSuffix(String base, int attempt) {
        var suffix = "-" + attempt;
        var max = 63 - suffix.length();
        var head = base.length() > max ? base.substring(0, max).replaceAll("-+$", "") : base;
        return head + suffix;
    }

    /**
     * create 冲突驱动换后缀（HALO-205）：查名与 create 非原子，并发撞名时继续换下一个后缀，
     * 直到找到可用名或达到上限；绝不删除/覆盖已存在的文章。
     */
    private Mono<Post> createPostWithConflictRetry(Submission submission, String operator,
        String base, String candidate, String claimId, int attempt) {
        return createPost(submission, operator, candidate, claimId)
            .onErrorResume(HighlightsEndpoint::isCreateConflict, error -> {
                if (attempt >= MAX_NAME_SUFFIX) {
                    return Mono.error(error);
                }
                var next = withSuffix(base, attempt + 1);
                return createPostWithConflictRetry(submission, operator, base, next, claimId,
                    attempt + 1);
            });
    }

    /** 乐观锁抢占：只有 PENDING（或租约过期的 APPROVING）能被改成 APPROVING，并写入新 claim 版本。 */
    private Mono<Claim> claimApproving(String submissionName) {
        return client.fetch(Submission.class, submissionName)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("投稿不存在或已被删除")))
            .flatMap(submission -> {
                var spec = submission.getSpec();
                if (spec == null || StringUtils.isBlank(spec.getTitle())) {
                    return Mono.error(new IllegalArgumentException("投稿数据异常，无法采纳"));
                }
                boolean recovered = false;
                if (spec.getStatus() != null && "APPROVING".equals(spec.getStatus())) {
                    // 租约恢复（HALO-163）：超过租约仍停在 APPROVING 视为上次采纳崩溃残留，
                    // 允许重新抢占；租约内仍报「正在被处理」。
                    if (!leaseExpired(submission, Instant.now())) {
                        return Mono.error(new IllegalArgumentException(
                            "该投稿正在被其他操作处理，请稍后刷新重试"));
                    }
                    recovered = true;
                    org.slf4j.LoggerFactory.getLogger(SubmissionAcceptService.class)
                        .warn("检测到过期的 APPROVING 抢占，按租约恢复后重新采纳: submission={}",
                            submissionName);
                } else if (!"PENDING".equals(spec.getStatus())) {
                    return Mono.error(new IllegalArgumentException(
                        "仅待处理（PENDING）的投稿可以采纳，当前状态：" + statusText(spec.getStatus())));
                }
                var claimId = UUID.randomUUID().toString();
                spec.setStatus("APPROVING");
                touchApproving(submission, claimId);
                return client.update(submission)
                    // 只有乐观锁冲突才是「被其他操作抢先」；DB/系统故障原样抛出并记录日志，
                    // 不能被误报成占用提示（HALO-177）。
                    .onErrorMap(HighlightsEndpoint::isOptimisticLockFailure,
                        error -> {
                            org.slf4j.LoggerFactory.getLogger(SubmissionAcceptService.class)
                                .warn("采纳抢占遇到乐观锁冲突: submission={} claim={}",
                                    submissionName, claimId);
                            return new IllegalArgumentException(
                                "该投稿正在被其他操作处理，请稍后刷新重试");
                        })
                    .doOnError(error -> org.slf4j.LoggerFactory
                        .getLogger(SubmissionAcceptService.class)
                        .warn("采纳抢占失败: submission={} claim={} err={}",
                            submissionName, claimId, error.toString()))
                    .thenReturn(new Claim(submission, claimId, recovered));
            });
    }

    /** 供 Admin/MCP 守卫判断 APPROVING 租约是否已过期（HALO-163）。 */
    public static boolean isApprovingLeaseExpired(Submission submission) {
        return submission != null && submission.getMetadata() != null
            && leaseExpired(submission, Instant.now());
    }

    /** 采纳期间定期刷新租约时间戳，避免长采纳被第二路抢占/清孤儿（HALO-094/229）。 */
    private Disposable startLeaseHeartbeat(String submissionName, String claimId) {
        return Flux.interval(LEASE_HEARTBEAT)
            .concatMap(tick -> client.fetch(Submission.class, submissionName)
                .flatMap(latest -> {
                    if (latest.getSpec() == null || !"APPROVING".equals(latest.getSpec().getStatus())
                        || !claimId.equals(claimOf(latest))) {
                        return Mono.empty();
                    }
                    touchApproving(latest, claimId);
                    return client.update(latest).then();
                })
                .onErrorResume(error -> Mono.empty()))
            .subscribeOn(Schedulers.boundedElastic())
            .subscribe();
    }

    /** 写入/刷新 APPROVING 租约时间戳与抢占版本号。 */
    private static void touchApproving(Submission submission, String claimId) {
        var metadata = submission.getMetadata();
        var annotations = metadata.getAnnotations() == null
            ? new java.util.HashMap<String, String>() : metadata.getAnnotations();
        annotations.put(APPROVING_AT_ANNO, String.valueOf(Instant.now().toEpochMilli()));
        annotations.put(APPROVING_CLAIM_ANNO, claimId);
        metadata.setAnnotations(annotations);
    }

    /**
     * 租约恢复时清理上次崩溃遗留的孤儿草稿（HALO-094/229/257）：只删同时满足
     * ① 带 from-submission 指向本投稿；② 未发布且未删除；③ headSnapshot == baseSnapshot（未被人工编辑）；
     * ④ 标题/内容指纹仍与当前投稿一致；⑤ 投稿本身尚未回填 postName 的确定性名草稿及其快照。
     * 已发布或人工编辑过的文章绝不触碰。
     */
    private Mono<Void> cleanupOrphansFor(String submissionName) {
        var baseName = deterministicPostName(submissionName);
        return client.fetch(Submission.class, submissionName)
            .flatMap(submission -> {
                var spec = submission.getSpec();
                if (spec == null || StringUtils.isNotBlank(spec.getPostName())) {
                    return Mono.<Void>empty();
                }
                var fingerprint = fingerprintOf(spec.getTitle(), spec.getContent());
                return Flux.range(1, MAX_NAME_SUFFIX)
                    .concatMap(attempt -> {
                        var candidate = attempt == 1 ? baseName : withSuffix(baseName, attempt);
                        return client.fetch(Post.class, candidate)
                            .filter(post -> isUnpublishedOwnedDraft(post, submissionName, fingerprint))
                            .flatMap(post -> {
                                var postSpec = post.getSpec();
                                var claimId = post.getMetadata().getAnnotations()
                                    .get(CREATED_BY_CLAIM_ANNO);
                                var rollback = Mono.<Void>empty();
                                if (StringUtils.isNotBlank(postSpec.getHeadSnapshot())
                                    && StringUtils.isBlank(claimId)) {
                                    // 新版本快照自带 claim 归属；旧孤儿无 claim 时只按其自身引用清理
                                    rollback = rollback.then(deleteQuietly(Snapshot.class,
                                        postSpec.getHeadSnapshot()));
                                }
                                if (StringUtils.isNotBlank(postSpec.getBaseSnapshot())
                                    && !postSpec.getBaseSnapshot().equals(postSpec.getHeadSnapshot())
                                    && StringUtils.isBlank(claimId)) {
                                    rollback = rollback.then(deleteQuietly(Snapshot.class,
                                        postSpec.getBaseSnapshot()));
                                }
                                return rollback.then(claimId == null
                                    ? deleteQuietly(Post.class, candidate)
                                    : deleteQuietlyIfClaim(Post.class, candidate, claimId));
                            });
                    })
                    .then();
            })
            .then();
    }

    private static boolean isUnpublishedOwnedDraft(Post post, String submissionName,
        String fingerprint) {
        if (post == null || post.getMetadata() == null
            || post.getMetadata().getAnnotations() == null) {
            return false;
        }
        var annotations = post.getMetadata().getAnnotations();
        if (!submissionName.equals(annotations.get(FROM_SUBMISSION_ANNO))
            || !fingerprint.equals(annotations.get(SUBMISSION_FINGERPRINT_ANNO))) {
            return false;
        }
        var spec = post.getSpec();
        if (spec == null || Boolean.TRUE.equals(spec.getPublish())
            || Boolean.TRUE.equals(spec.getDeleted())) {
            return false;
        }
        // 人工编辑/发布流程会改写 headSnapshot；head != base 视为已人工介入，跳过
        return StringUtils.isBlank(spec.getHeadSnapshot())
            || StringUtils.isBlank(spec.getBaseSnapshot())
            || spec.getHeadSnapshot().equals(spec.getBaseSnapshot());
    }

    static String fingerprintOf(String title, String content) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            digest.update(StringUtils.defaultString(title).getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            digest.update(StringUtils.defaultString(content).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest.digest());
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static boolean leaseExpired(Submission submission, Instant now) {
        var annotations = submission.getMetadata().getAnnotations();
        var raw = annotations == null ? null : annotations.get(APPROVING_AT_ANNO);
        if (StringUtils.isBlank(raw)) {
            // 旧版本写入的 APPROVING 没有租约时间戳，直接视为过期，避免永久卡死
            return true;
        }
        try {
            var at = Instant.ofEpochMilli(Long.parseLong(raw.trim()));
            return Duration.between(at, now).compareTo(APPROVING_LEASE) > 0;
        } catch (NumberFormatException e) {
            return true;
        }
    }

    /** 确定性文章名：由投稿名派生，限制在 63 字符内且只含合法字符，重试/并发不会新建第二篇。 */
    static String deterministicPostName(String submissionName) {
        var cleaned = (submissionName == null ? "" : submissionName).toLowerCase(java.util.Locale.ROOT)
            .replaceAll("[^a-z0-9-]", "-")
            .replaceAll("-+", "-")
            .replaceAll("^-|-$", "");
        if (cleaned.isEmpty()) {
            cleaned = "submission";
        }
        var name = "sub-" + cleaned;
        return name.length() > 63 ? name.substring(0, 63).replaceAll("-+$", "") : name;
    }

    private <T extends run.halo.app.extension.Extension> Mono<Void> deleteQuietly(Class<T> type,
        String name) {
        return client.fetch(type, name)
            .flatMap(client::delete)
            .onErrorResume(error -> Mono.empty())
            .then();
    }

    /**
     * 带 claim 归属校验的条件删除（HALO-258）：删除前重取最新实体，只有注解里的
     * created-by-claim / approving-claim 仍等于本次 claimId 才删，绝不会误删新 claim 同名草稿。
     */
    private <T extends run.halo.app.extension.Extension> Mono<Void> deleteQuietlyIfClaim(
        Class<T> type, String name, String claimId) {
        return client.fetch(type, name)
            .filter(entity -> {
                var annotations = entity.getMetadata() == null
                    ? null : entity.getMetadata().getAnnotations();
                if (annotations == null) {
                    return false;
                }
                var ownerClaim = annotations.get(CREATED_BY_CLAIM_ANNO);
                return claimId.equals(ownerClaim == null
                    ? annotations.get(APPROVING_CLAIM_ANNO) : ownerClaim);
            })
            .flatMap(client::delete)
            .onErrorResume(error -> Mono.empty())
            .then();
    }

    /** 抢占失败后回滚：仅当状态仍是 APPROVING 且 claim 版本仍是本次时恢复为 PENDING，并作废旧审核令牌（HALO-095）。 */
    private Mono<Void> releaseClaim(String submissionName, String claimId) {
        return client.fetch(Submission.class, submissionName)
            .flatMap(submission -> {
                var spec = submission.getSpec();
                if (spec == null || !"APPROVING".equals(spec.getStatus())
                    || !claimId.equals(claimOf(submission))) {
                    return Mono.empty();
                }
                spec.setStatus("PENDING");
                ReviewTokens.clear(submission);
                if (submission.getMetadata().getAnnotations() != null) {
                    submission.getMetadata().getAnnotations().remove(APPROVING_AT_ANNO);
                    submission.getMetadata().getAnnotations().remove(APPROVING_CLAIM_ANNO);
                }
                return client.update(submission).then();
            })
            .onErrorResume(error -> {
                org.slf4j.LoggerFactory.getLogger(SubmissionAcceptService.class)
                    .warn("回滚投稿抢占状态失败: submission={} err={}", submissionName, error.toString());
                return Mono.empty();
            })
            .then();
    }

    private static String claimOf(Submission submission) {
        var annotations = submission.getMetadata() == null
            ? null : submission.getMetadata().getAnnotations();
        return annotations == null ? null : annotations.get(APPROVING_CLAIM_ANNO);
    }

    private Mono<Post> createPost(Submission submission, String operator, String postName,
        String claimId) {
        var spec = submission.getSpec();
        var post = new Post();
        var metadata = new Metadata();
        metadata.setName(postName);
        metadata.setCreationTimestamp(Instant.now());
        var annotations = new java.util.HashMap<String, String>();
        annotations.put(AUTHOR_ANNO, StringUtils.defaultIfBlank(spec.getAuthor(), ""));
        annotations.put(FROM_SUBMISSION_ANNO, submission.getMetadata().getName());
        annotations.put(SUBMISSION_FINGERPRINT_ANNO,
            fingerprintOf(spec.getTitle(), spec.getContent()));
        annotations.put(CREATED_BY_CLAIM_ANNO, claimId);
        metadata.setAnnotations(annotations);
        post.setMetadata(metadata);

        var postSpec = new Post.PostSpec();
        postSpec.setTitle(spec.getTitle());
        // slug 用 uuid 前缀 + 短横线，避免纯中文标题生成超长编码 slug。
        // slug 用完整文章名派生（UUID 全段），熵由 4 位十六进制升到完整 UUID（HALO-169）
        postSpec.setSlug("sub-" + metadata.getName());
        postSpec.setExcerpt(newPostExcerpt(spec.getContent()));
        postSpec.setDeleted(false);
        postSpec.setPublish(false);
        postSpec.setPinned(false);
        postSpec.setAllowComment(true);
        postSpec.setVisible(Post.VisibleEnum.PUBLIC);
        postSpec.setPriority(0);
        postSpec.setOwner(StringUtils.defaultIfBlank(operator, "admin"));
        post.setSpec(postSpec);
        return client.create(post);
    }

    private static Post.Excerpt newPostExcerpt(String content) {
        var excerpt = new Post.Excerpt();
        excerpt.setAutoGenerate(true);
        excerpt.setRaw("");
        if (content == null) {
            return excerpt;
        }
        // 截首行作为摘要兜底（autoGenerate=true 时控制台仍会自动生成）。
        var firstLine = content.strip().split("\\R", 2)[0];
        excerpt.setRaw(firstLine.length() > 120 ? firstLine.substring(0, 120) : firstLine);
        return excerpt;
    }

    /**
     * 创建 base 快照：rawPatch 放全文（纯文本按空行分段转 HTML），contentPatch 留空，
     * parentSnapshotName 留空即为 base 快照（与站点现有文章形态一致）。
     */
    private Mono<String> createBaseSnapshot(Post post, Submission submission, String claimId) {
        var snapshot = new Snapshot();
        var metadata = new Metadata();
        metadata.setName(UUID.randomUUID().toString());
        metadata.setCreationTimestamp(Instant.now());
        metadata.setAnnotations(java.util.Map.of(CREATED_BY_CLAIM_ANNO, claimId));
        snapshot.setMetadata(metadata);

        var snapSpec = new Snapshot.SnapShotSpec();
        snapSpec.setSubjectRef(Ref.of(post.getMetadata().getName(), Post.GVK));
        snapSpec.setRawType("html");
        snapSpec.setRawPatch(toParagraphHtml(submission.getSpec().getContent()));
        snapSpec.setContentPatch("");
        snapSpec.setOwner(StringUtils.defaultIfBlank(
            post.getSpec().getOwner(), "admin"));
        snapSpec.setContributors(java.util.Set.of(snapSpec.getOwner()));
        snapSpec.setLastModifyTime(Instant.now());
        snapshot.setSpec(snapSpec);
        return client.create(snapshot)
            .map(created -> created.getMetadata().getName());
    }

    /** 把投稿纯文本正文按空行分段转成最简 HTML（转义后包 p 标签）。 */
    static String toParagraphHtml(String text) {
        if (text == null || text.isBlank()) {
            return "<p></p>";
        }
        var builder = new StringBuilder();
        for (var paragraph : text.strip().split("\\R\\s*\\R")) {
            var trimmed = paragraph.strip();
            if (trimmed.isEmpty()) {
                continue;
            }
            builder.append("<p>")
                .append(trimmed
                    .replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))
                .append("</p>\n");
        }
        return builder.isEmpty() ? "<p></p>" : builder.toString();
    }

    /** 文章头快照指向 base 快照，形成可编辑的完整草稿。 */
    private Mono<String> linkPostToSnapshot(Post post, String snapshotName) {
        post.getSpec().setBaseSnapshot(snapshotName);
        post.getSpec().setHeadSnapshot(snapshotName);
        return client.update(post).map(updated -> snapshotName);
    }

    /**
     * 落 APPROVED 前重取最新投稿并校验 claim 版本（HALO-163/229）：
     * 旧采纳即便租约过期后仍在执行，也不能改写新 claim 的状态。
     */
    private Mono<String> markApproved(String submissionName, String postName, String claimId) {
        return client.fetch(Submission.class, submissionName)
            .switchIfEmpty(Mono.error(new ClaimConflictException("投稿已被删除，无法采纳")))
            .flatMap(latest -> {
                if (latest.getSpec() == null || !"APPROVING".equals(latest.getSpec().getStatus())
                    || !claimId.equals(claimOf(latest))) {
                    return Mono.error(new ClaimConflictException(
                        "该投稿正在被其他操作处理，请稍后刷新重试"));
                }
                latest.getSpec().setStatus("APPROVED");
                latest.getSpec().setPostName(postName);
                // 状态变更统一作废邮件快捷审核令牌与抢占租约：已处理投稿的旧链接不得再可用
                ReviewTokens.clear(latest);
                if (latest.getMetadata().getAnnotations() != null) {
                    latest.getMetadata().getAnnotations().remove(APPROVING_AT_ANNO);
                    latest.getMetadata().getAnnotations().remove(APPROVING_CLAIM_ANNO);
                }
                return client.update(latest).thenReturn(postName);
            });
    }

    /** claim 版本冲突：与业务输入错误区分，避免被包装成「创建草稿失败」（HALO-177）。 */
    static class ClaimConflictException extends RuntimeException {
        ClaimConflictException(String message) {
            super(message);
        }
    }

    private static String statusText(String status) {
        return switch (status == null ? "" : status) {
            case "APPROVED" -> "已采纳";
            case "REJECTED" -> "已驳回";
            case "DONE" -> "已处理";
            case "APPROVING" -> "正在采纳";
            default -> status == null ? "未知" : status;
        };
    }

    /** 采纳结果。 */
    public record AcceptResult(String postName, String submissionName) {
        public @NonNull String toString() {
            return "AcceptResult[postName=" + postName + ", submissionName=" + submissionName
                + "]";
        }
    }
}
