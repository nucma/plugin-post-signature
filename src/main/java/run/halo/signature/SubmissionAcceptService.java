package run.halo.signature;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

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
@Slf4j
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

    /** 允许作为文章 owner 的管理员角色：与 View/MCP 统一，仅用实际可绑定的角色名（HALO-102/342/306）。 */
    private static final Set<String> ADMIN_ROLES = SubmissionRoles.MANAGE_ACCESS_ROLES;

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
                    // 心跳刷新租约，避免慢采纳期间被并发第二路当成崩溃残留（HALO-094/229）；
                    // 落 APPROVED 前先停心跳，消除心跳与 markApproved 的乐观锁竞态（HALO-344/316）
                    var heartbeat = startLeaseHeartbeat(submissionName, claim.claimId());
                    // 每次采纳（含普通重试）先对账清理明确属于本投稿的孤儿草稿与快照，
                    // 不让撞名换后缀把旧孤儿永远留在库里（HALO-094/205/229/257）
                    return cleanupOrphansFor(submissionName)
                        .then(Mono.defer(() -> availablePostName(baseName, 1)))
                        .switchIfEmpty(Mono.error(new IllegalArgumentException(
                            "同名文章过多，无法自动换名采纳，请先在后台清理同名草稿后重试")))
                        .flatMap(candidate -> createPostWithConflictRetry(submission, owner,
                                baseName, candidate.name(), claim.claimId(), candidate.attempt()))
                        .doOnNext(created -> {
                            postNameRef.set(created.getMetadata().getName());
                            postCreated.set(true);
                        })
                        .flatMap(post -> createBaseSnapshot(post, submission, claim.claimId())
                            .doOnNext(snapshotRef::set)
                            .flatMap(snapshotName -> linkPostToSnapshot(post, snapshotName))
                            .thenReturn(post.getMetadata().getName()))
                        .flatMap(name -> {
                            heartbeat.dispose();
                            return markApproved(submissionName, name, claim.claimId());
                        })
                        .doFinally(signal -> heartbeat.dispose())
                        .onErrorResume(error -> {
                            // 回滚前重查状态：若 markApproved 已成功（响应丢失/心跳冲突），
                            // 且投稿已指向本次草稿，则绝不删草稿，按成功返回（HALO-094/344/177）
                            var createdPostName = postNameRef.get();
                            var createdSnapshot = snapshotRef.get();
                            var rollback = createdPostName == null
                                ? rollbackCreated(null, createdSnapshot, claim.claimId())
                                : alreadyApprovedWith(submissionName, createdPostName)
                                    .flatMap(approved -> approved
                                        ? Mono.<Void>empty()
                                        : rollbackCreated(createdPostName, createdSnapshot,
                                            claim.claimId()));
                            return rollback.then(Mono.defer(() -> {
                                if (createdPostName != null) {
                                    return alreadyApprovedWith(submissionName, createdPostName)
                                        .flatMap(approved -> approved
                                            ? Mono.just(createdPostName)
                                            : releaseClaim(submissionName, claim.claimId())
                                                .then(Mono.<String>error(wrapAcceptError(error))));
                                }
                                return releaseClaim(submissionName, claim.claimId())
                                    .then(Mono.<String>error(wrapAcceptError(error)));
                            }));
                        });
                }))
            .map(postName -> new AcceptResult(postName, submissionName));
    }

    private static RuntimeException wrapAcceptError(Throwable error) {
        return error instanceof ClaimConflictException
            ? new IllegalArgumentException(error.getMessage())
            : error instanceof IllegalArgumentException ? (IllegalArgumentException) error
            : new IllegalArgumentException("创建草稿失败，已回滚："
                + StringUtils.defaultIfBlank(error.getMessage(), "未知错误"));
    }

    /** 投稿已处于 APPROVED 且指向本次草稿时，回滚不得删除草稿与快照（HALO-094/344）。 */
    private Mono<Boolean> alreadyApprovedWith(String submissionName, String postName) {
        return client.fetch(Submission.class, submissionName)
            .map(latest -> latest.getSpec() != null
                && "APPROVED".equals(latest.getSpec().getStatus())
                && postName.equals(latest.getSpec().getPostName()))
            .defaultIfEmpty(false)
            .onErrorReturn(false);
    }

    /** 只删本次调用、且仍带本次 claim 归属的 Post/Snapshot（HALO-258）。 */
    private Mono<Void> rollbackCreated(String postName, String snapshotName, String claimId) {
        var rollback = Mono.<Void>empty();
        if (postName != null) {
            rollback = rollback.then(deleteQuietlyIfClaim(Post.class, postName, claimId));
        }
        if (snapshotName != null) {
            rollback = rollback.then(deleteQuietlyIfClaim(Snapshot.class, snapshotName, claimId));
        }
        return rollback;
    }

    /** 候选名与后缀序号成对返回，保证撞名重试的 attempt 与候选后缀一致（HALO-205）。 */
    private record PostNameCandidate(String name, int attempt) {}

    /** 抢占结果：携带本次版本号，确保旧采纳不能干扰新抢占（HALO-163/229）。 */
    private record Claim(Submission submission, String claimId, boolean recovered) {}

    /**
     * 采纳操作者归一为真实存在的启用管理员用户名（HALO-102）：邮件快捷审核传入的
     * 固定标识 {@link ReviewTokens#OPERATOR} 不是用户，落进 Post.spec.owner 会让
     * 后台作者列异常；此处只选启用且具备管理员/投稿管理角色的用户，无候选直接报错中止。
     */
    private Mono<String> resolveOwner(String operator) {
        var candidate = StringUtils.trimToNull(operator);
        var preferred = candidate != null && !ReviewTokens.OPERATOR.equals(candidate)
            ? candidate : "admin";
        return enabledAdmin(preferred)
            .switchIfEmpty(Mono.defer(this::firstAdminUser))
            // RoleService 故障与「没有合格管理员」是两种不同错误，不能一律报无角色（HALO-102）
            .onErrorMap(error -> error instanceof IllegalArgumentException ? error
                : new IllegalStateException("查询管理员角色失败，无法采纳投稿：" + error.getMessage(),
                    error));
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
            .defaultIfEmpty(false);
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
            // concatMap 保序：按 metadata.name 升序选第一个合格管理员，owner 确定一致（HALO-102）
            .concatMap(user -> hasAdminRole(user.getMetadata().getName())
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
    private Mono<PostNameCandidate> availablePostName(String base, int attempt) {
        if (attempt > MAX_NAME_SUFFIX) {
            return Mono.empty();
        }
        var candidate = attempt == 1 ? base : withSuffix(base, attempt);
        return client.fetch(Post.class, candidate)
            .hasElement()
            .flatMap(exists -> exists
                ? availablePostName(base, attempt + 1)
                : Mono.just(new PostNameCandidate(candidate, attempt)));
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
                        error -> new IllegalArgumentException(
                            "该投稿正在被其他操作处理，请稍后刷新重试"))
                    // 只打一条结构化告警，避免乐观锁冲突时双重 warn 刷屏（HALO-177）
                    .doOnError(error -> log.warn("采纳抢占失败: submission={} claim={} err={}",
                        submissionName, claimId, error.toString()))
                    .thenReturn(new Claim(submission, claimId, recovered));
            });
    }

    /** 供 Admin/MCP 守卫判断 APPROVING 租约是否已过期（HALO-163）。 */
    public static boolean isApprovingLeaseExpired(Submission submission) {
        return submission != null && submission.getMetadata() != null
            && leaseExpired(submission, Instant.now());
    }

    /** 过期放行 done/pending/reject 时清除 APPROVING 租约与 claim 注解，避免残留误导后续操作（HALO-163）。 */
    public static void clearApprovingLease(Submission submission) {
        if (submission == null || submission.getMetadata() == null
            || submission.getMetadata().getAnnotations() == null) {
            return;
        }
        submission.getMetadata().getAnnotations().remove(APPROVING_AT_ANNO);
        submission.getMetadata().getAnnotations().remove(APPROVING_CLAIM_ANNO);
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
                // 心跳失败必须留日志（HALO-094/163/316）；乐观锁冲突通常是与 markApproved
                // 落状态并发——markApproved 会清 claim 注解，回滚按 claim 校验不会误删成功草稿。
                .onErrorResume(error -> {
                    log.warn("APPROVING 租约心跳刷新失败: submission={} claim={} err={}",
                        submissionName, claimId, error.toString());
                    return Mono.empty();
                }))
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
                var fingerprint = fingerprintOf(spec);
                var legacyFingerprint = fingerprintOf(spec.getTitle(), spec.getContent());
                var snapshotFingerprint = fingerprintOf("", toParagraphHtml(spec.getContent()));
                return Flux.range(1, MAX_NAME_SUFFIX)
                    .concatMap(attempt -> {
                        var candidate = attempt == 1 ? baseName : withSuffix(baseName, attempt);
                        // 必须区分「文章不存在」与「文章存在但非孤儿」：
                        // 后者绝不能对账删除现存文章的确定性名快照（HALO-341/257/094）
                        return client.fetch(Post.class, candidate)
                            .map(java.util.Optional::of)
                            .defaultIfEmpty(java.util.Optional.empty())
                            .flatMap(found -> {
                                if (found.isEmpty()) {
                                    return deleteUnlinkedSnapshot(candidate, submissionName,
                                        snapshotFingerprint, legacyFingerprint);
                                }
                                var post = found.get();
                                if (!isUnpublishedOwnedDraft(post, submissionName,
                                    fingerprint, legacyFingerprint, spec.getTitle())) {
                                    return Mono.<Void>empty();
                                }
                                var postSpec = post.getSpec();
                                var claimId = post.getMetadata().getAnnotations()
                                    .get(CREATED_BY_CLAIM_ANNO);
                                var rollback = Mono.<Void>empty();
                                if (StringUtils.isNotBlank(claimId)) {
                                    // 带 claim 的孤儿快照按 claim 双校验删除（HALO-094/257/316）
                                    if (StringUtils.isNotBlank(postSpec.getHeadSnapshot())) {
                                        rollback = rollback.then(deleteQuietlyIfClaim(Snapshot.class,
                                            postSpec.getHeadSnapshot(), claimId));
                                    }
                                    if (StringUtils.isNotBlank(postSpec.getBaseSnapshot())
                                        && !postSpec.getBaseSnapshot()
                                            .equals(postSpec.getHeadSnapshot())) {
                                        rollback = rollback.then(deleteQuietlyIfClaim(Snapshot.class,
                                            postSpec.getBaseSnapshot(), claimId));
                                    }
                                } else {
                                    // 旧孤儿无 claim：按快照 subjectRef + 投稿归属/指纹校验删除
                                    if (StringUtils.isNotBlank(postSpec.getHeadSnapshot())) {
                                        rollback = rollback.then(deleteQuietlyOwnedSnapshot(
                                            postSpec.getHeadSnapshot(), candidate,
                                            submissionName, snapshotFingerprint, legacyFingerprint));
                                    }
                                    if (StringUtils.isNotBlank(postSpec.getBaseSnapshot())
                                        && !postSpec.getBaseSnapshot()
                                            .equals(postSpec.getHeadSnapshot())) {
                                        rollback = rollback.then(deleteQuietlyOwnedSnapshot(
                                            postSpec.getBaseSnapshot(), candidate,
                                            submissionName, snapshotFingerprint, legacyFingerprint));
                                    }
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
        String fingerprint, String legacyFingerprint, String currentTitle) {
        if (post == null || post.getMetadata() == null
            || post.getMetadata().getAnnotations() == null) {
            return false;
        }
        var annotations = post.getMetadata().getAnnotations();
        if (!submissionName.equals(annotations.get(FROM_SUBMISSION_ANNO))) {
            return false;
        }
        var storedFingerprint = annotations.get(SUBMISSION_FINGERPRINT_ANNO);
        if (StringUtils.isNotBlank(storedFingerprint)) {
            // 人工改标题/正文/署名/联系方式/链接会改变指纹，孤儿清理绝不删除（HALO-257）
            if (!fingerprint.equals(storedFingerprint)
                && !legacyFingerprint.equals(storedFingerprint)) {
                return false;
            }
        } else if (currentTitle != null && !currentTitle.equals(post.getSpec() == null
            ? null : post.getSpec().getTitle())) {
            // 无指纹旧孤儿：仅当标题仍与当前投稿一致且未被人工改写时允许清理（HALO-205/257）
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

    /** 按确定性文章名派生快照名，使未关联快照也能按名对账清理，无需全表扫描。 */
    static String deterministicSnapshotName(String postName) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            digest.update(StringUtils.defaultString(postName).getBytes(StandardCharsets.UTF_8));
            return "sub-snap-" + HexFormat.of().formatHex(digest.digest()).substring(0, 32);
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /**
     * 仅当快照的 subjectRef 指向该草稿、归属本投稿且内容指纹未被人工改动时才删；
     * 同时要求 version 非空，经 client.delete 的乐观锁保护（HALO-257/258/341）。
     */
    private Mono<Void> deleteQuietlyOwnedSnapshot(String snapshotName, String postName,
        String submissionName, String fingerprint, String legacyFingerprint) {
        return client.fetch(Snapshot.class, snapshotName)
            .filter(snapshot -> snapshot.getMetadata() != null
                && snapshot.getMetadata().getVersion() != null
                && snapshot.getSpec() != null
                && snapshot.getSpec().getSubjectRef() != null
                && postName.equals(snapshot.getSpec().getSubjectRef().getName())
                && snapshotOwnedBySubmission(snapshot, submissionName, fingerprint,
                    legacyFingerprint))
            .flatMap(client::delete)
            .onErrorResume(error -> Mono.empty())
            .then();
    }

    /** 快照归属校验：带 from-submission 与指纹注解时两项均须匹配，缺注解的旧快照不删（fail-closed）。 */
    private static boolean snapshotOwnedBySubmission(Snapshot snapshot, String submissionName,
        String fingerprint, String legacyFingerprint) {
        var annotations = snapshot.getMetadata().getAnnotations();
        if (annotations == null) {
            return false;
        }
        if (!submissionName.equals(annotations.get(FROM_SUBMISSION_ANNO))) {
            return false;
        }
        var stored = annotations.get(SUBMISSION_FINGERPRINT_ANNO);
        return StringUtils.isNotBlank(stored)
            && (fingerprint.equals(stored) || legacyFingerprint.equals(stored));
    }

    private Mono<Void> deleteUnlinkedSnapshot(String candidatePostName, String submissionName,
        String fingerprint, String legacyFingerprint) {
        // 草稿确实不存在时，按确定性名对账仍指向该草稿名且归属本投稿的未关联快照（HALO-094/257/341）
        return deleteQuietlyOwnedSnapshot(deterministicSnapshotName(candidatePostName),
            candidatePostName, submissionName, fingerprint, legacyFingerprint);
    }

    /** 当前投稿完整指纹（含标题/正文/署名/联系方式/来源/类型/链接），防止人工改任一字段后误删。 */
    static String fingerprintOf(Submission.SubmissionSpec spec) {
        if (spec == null) {
            return fingerprintOf("", "");
        }
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            for (var part : List.of(StringUtils.defaultString(spec.getTitle()),
                StringUtils.defaultString(spec.getContent()),
                StringUtils.defaultString(spec.getAuthor()),
                StringUtils.defaultString(spec.getContact()),
                StringUtils.defaultString(spec.getSource()),
                StringUtils.defaultString(spec.getType()),
                StringUtils.defaultString(spec.getUrl()))) {
                digest.update(part.getBytes(StandardCharsets.UTF_8));
                digest.update((byte) 0);
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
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

    /**
     * 删除 freshly fetched 实体：Halo 2.27.1 ReactiveExtensionClientImpl.delete(E) 会以
     * entity.metadata.version 调用 store.update(name, version, data)，即删除自带乐观锁版本校验；
     * 取不到版本则绝不删，避免并发发布竞态下误删（HALO-257/258）。
     */
    private <T extends run.halo.app.extension.Extension> Mono<Void> deleteQuietly(Class<T> type,
        String name) {
        return client.fetch(type, name)
            .filter(entity -> entity.getMetadata() != null
                && entity.getMetadata().getVersion() != null)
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
            .filter(entity -> entity.getMetadata() != null
                && entity.getMetadata().getVersion() != null
                && claimMatches(entity, claimId))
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

    private static boolean claimMatches(run.halo.app.extension.Extension entity, String claimId) {
        var annotations = entity.getMetadata() == null
            ? null : entity.getMetadata().getAnnotations();
        if (annotations == null) {
            return false;
        }
        var ownerClaim = annotations.get(CREATED_BY_CLAIM_ANNO);
        return claimId.equals(ownerClaim == null
            ? annotations.get(APPROVING_CLAIM_ANNO) : ownerClaim);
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
        annotations.put(SUBMISSION_FINGERPRINT_ANNO, fingerprintOf(spec));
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
        if (StringUtils.isBlank(operator)) {
            throw new IllegalStateException("采纳操作者不能为空，无法写入文章 owner");
        }
        postSpec.setOwner(operator);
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
        return createBaseSnapshot(post, submission, claimId, 1);
    }

    /** 确定性快照名撞名时：归属本次草稿则复用，否则换备用名重试，杜绝采纳永久失败（HALO-205/344）。 */
    private Mono<String> createBaseSnapshot(Post post, Submission submission, String claimId,
        int attempt) {
        if (attempt > MAX_NAME_SUFFIX) {
            return Mono.error(new IllegalArgumentException(
                "可用的快照名已耗尽，无法采纳投稿，请先在后台清理同名快照"));
        }
        var snapshot = new Snapshot();
        var metadata = new Metadata();
        // 由确定性文章名派生快照名，未关联快照也能按名对账清理（HALO-094/257/316）
        var baseSnapName = deterministicSnapshotName(post.getMetadata().getName());
        metadata.setName(attempt == 1 ? baseSnapName : withSuffix(baseSnapName, attempt));
        metadata.setCreationTimestamp(Instant.now());
        var rawPatch = toParagraphHtml(submission.getSpec().getContent());
        metadata.setAnnotations(java.util.Map.of(
            CREATED_BY_CLAIM_ANNO, claimId,
            FROM_SUBMISSION_ANNO, submission.getMetadata().getName(),
            SUBMISSION_FINGERPRINT_ANNO, fingerprintOf("", rawPatch)));
        snapshot.setMetadata(metadata);

        var snapSpec = new Snapshot.SnapShotSpec();
        snapSpec.setSubjectRef(Ref.of(post.getMetadata().getName(), Post.GVK));
        snapSpec.setRawType("html");
        snapSpec.setRawPatch(rawPatch);
        snapSpec.setContentPatch("");
        if (StringUtils.isBlank(post.getSpec().getOwner())) {
            throw new IllegalStateException("文章 owner 为空，无法写入快照 owner");
        }
        snapSpec.setOwner(post.getSpec().getOwner());
        snapSpec.setContributors(java.util.Set.of(snapSpec.getOwner()));
        snapSpec.setLastModifyTime(Instant.now());
        snapshot.setSpec(snapSpec);
        return client.create(snapshot)
            .map(created -> created.getMetadata().getName())
            .onErrorResume(HighlightsEndpoint::isCreateConflict, error ->
                client.fetch(Snapshot.class, metadata.getName())
                    .flatMap(existing -> snapshotReusable(existing, post, rawPatch, claimId)
                        ? Mono.just(existing.getMetadata().getName())
                        : Mono.<String>error(error))
                    .switchIfEmpty(Mono.defer(() ->
                        createBaseSnapshot(post, submission, claimId, attempt + 1))));
    }

    /** 撞名快照只有指向本次草稿、正文与本次投稿一致且带本次 claim 时才可复用。 */
    private static boolean snapshotReusable(Snapshot existing, Post post, String rawPatch,
        String claimId) {
        if (existing == null || existing.getMetadata() == null
            || existing.getMetadata().getAnnotations() == null || existing.getSpec() == null) {
            return false;
        }
        if (!claimId.equals(existing.getMetadata().getAnnotations().get(CREATED_BY_CLAIM_ANNO))) {
            return false;
        }
        return existing.getSpec().getSubjectRef() != null
            && post.getMetadata().getName().equals(existing.getSpec().getSubjectRef().getName())
            && rawPatch.equals(existing.getSpec().getRawPatch());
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
        return Mono.defer(() -> markApprovedOnce(submissionName, postName, claimId))
            .retryWhen(reactor.util.retry.Retry.backoff(2, Duration.ofMillis(50))
                .filter(error -> error instanceof ClaimConflictException));
    }

    private Mono<String> markApprovedOnce(String submissionName, String postName, String claimId) {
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
                return client.update(latest)
                    // 落 APPROVED 遇乐观锁冲突属「被其他操作抢先」，映射 ClaimConflict，
                    // 回滚按 claim 校验不会误删成功草稿（HALO-177/163）
                    .onErrorMap(HighlightsEndpoint::isOptimisticLockFailure,
                        error -> new ClaimConflictException(
                            "该投稿已被其他操作处理，请稍后刷新重试"))
                    .thenReturn(postName);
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
