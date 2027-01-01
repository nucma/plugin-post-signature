package run.halo.signature;

import java.time.Instant;
import java.util.UUID;

import org.apache.commons.lang3.StringUtils;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;

import reactor.core.publisher.Mono;
import run.halo.app.core.extension.content.Post;
import run.halo.app.core.extension.content.Snapshot;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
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

    private final ReactiveExtensionClient client;

    public SubmissionAcceptService(ReactiveExtensionClient client) {
        this.client = client;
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
        return claimApproving(submissionName)
            .flatMap(submission -> {
                final String postName = deterministicPostName(submission.getMetadata().getName());
                final java.util.concurrent.atomic.AtomicReference<String> snapshotRef =
                    new java.util.concurrent.atomic.AtomicReference<>();
                final java.util.concurrent.atomic.AtomicBoolean postCreated =
                    new java.util.concurrent.atomic.AtomicBoolean(false);
                // 撞名检测：deterministicPostName 是确定性的，若同名文章已存在（上次采纳的草稿、
                // 甚至已发布文章），直接报错终止，绝不能走 create 失败后的回滚把原文章删掉。
                return client.fetch(Post.class, postName)
                    .flatMap(existing -> Mono.<String>error(new IllegalArgumentException(
                        "已存在同名文章（" + postName + "），本次采纳已取消，不会覆盖或删除原文章；"
                            + "请先在后台处理该文章后重试")))
                    .switchIfEmpty(Mono.defer(() -> createPost(submission, operator, postName)
                        .doOnNext(created -> postCreated.set(true))
                        .flatMap(post -> createBaseSnapshot(post, submission)
                            .doOnNext(snapshotRef::set)
                            .flatMap(snapshotName -> linkPostToSnapshot(post, snapshotName))
                            .thenReturn(postName))
                        .flatMap(name -> markApproved(submission, name))))
                    .onErrorResume(error -> {
                        // 回滚只删本次调用新建的 Post/Snapshot，已存在的文章绝不触碰。
                        var rollback = Mono.<Void>empty();
                        if (postCreated.get()) {
                            rollback = rollback.then(deleteQuietly(Post.class, postName));
                        }
                        var createdSnapshot = snapshotRef.get();
                        if (createdSnapshot != null) {
                            rollback = rollback.then(deleteQuietly(Snapshot.class, createdSnapshot));
                        }
                        return rollback
                            .then(releaseClaim(submissionName))
                            .then(Mono.error(error instanceof IllegalArgumentException ? error
                                : new IllegalArgumentException("创建草稿失败，已回滚："
                                    + StringUtils.defaultIfBlank(error.getMessage(), "未知错误"))));
                    });
            })
            .map(postName -> new AcceptResult(postName, submissionName));
    }

    /** 乐观锁抢占：只有 PENDING 能被改成 APPROVING；并发更新失败即视为已被其他操作处理。 */
    private Mono<Submission> claimApproving(String submissionName) {
        return client.fetch(Submission.class, submissionName)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("投稿不存在或已被删除")))
            .flatMap(submission -> {
                var spec = submission.getSpec();
                if (spec == null || StringUtils.isBlank(spec.getTitle())) {
                    return Mono.error(new IllegalArgumentException("投稿数据异常，无法采纳"));
                }
                if (spec.getStatus() != null && "APPROVING".equals(spec.getStatus())) {
                    return Mono.error(new IllegalArgumentException("该投稿正在被其他操作处理，请稍后刷新重试"));
                }
                if (!"PENDING".equals(spec.getStatus())) {
                    return Mono.error(new IllegalArgumentException(
                        "仅待处理（PENDING）的投稿可以采纳，当前状态：" + statusText(spec.getStatus())));
                }
                spec.setStatus("APPROVING");
                return client.update(submission)
                    .onErrorMap(error -> new IllegalArgumentException(
                        "该投稿正在被其他操作处理，请稍后刷新重试"));
            });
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

    private <T extends run.halo.app.extension.Extension> Mono<Void> deleteQuietly(Class<T> type, String name) {
        return client.fetch(type, name)
            .flatMap(client::delete)
            .onErrorResume(error -> Mono.empty())
            .then();
    }

    /** 抢占失败后回滚：仅当状态仍是 APPROVING 时恢复为 PENDING。 */
    private Mono<Void> releaseClaim(String submissionName) {
        return client.fetch(Submission.class, submissionName)
            .flatMap(submission -> {
                var spec = submission.getSpec();
                if (spec == null || !"APPROVING".equals(spec.getStatus())) {
                    return Mono.empty();
                }
                spec.setStatus("PENDING");
                return client.update(submission).then();
            })
            .onErrorResume(error -> {
                org.slf4j.LoggerFactory.getLogger(SubmissionAcceptService.class)
                    .warn("回滚投稿抢占状态失败: submission={} err={}", submissionName, error.toString());
                return Mono.empty();
            })
            .then();
    }

    private Mono<Post> createPost(Submission submission, String operator, String postName) {
        var spec = submission.getSpec();
        var post = new Post();
        var metadata = new Metadata();
        metadata.setName(postName);
        metadata.setCreationTimestamp(Instant.now());
        metadata.setAnnotations(java.util.Map.of(
            AUTHOR_ANNO, StringUtils.defaultIfBlank(spec.getAuthor(), ""),
            FROM_SUBMISSION_ANNO, submission.getMetadata().getName()
        ));
        post.setMetadata(metadata);

        var postSpec = new Post.PostSpec();
        postSpec.setTitle(spec.getTitle());
        // slug 用 uuid 前缀 + 短横线，避免纯中文标题生成超长编码 slug。
        postSpec.setSlug("sub-" + metadata.getName().substring(0, 8));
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
    private Mono<String> createBaseSnapshot(Post post, Submission submission) {
        var snapshot = new Snapshot();
        var metadata = new Metadata();
        metadata.setName(UUID.randomUUID().toString());
        metadata.setCreationTimestamp(Instant.now());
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

    private Mono<String> markApproved(Submission submission, String postName) {
        submission.getSpec().setStatus("APPROVED");
        submission.getSpec().setPostName(postName);
        // 状态变更统一作废邮件快捷审核令牌：已处理投稿的旧链接不得再可用
        ReviewTokens.clear(submission);
        return client.update(submission).thenReturn(postName);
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
