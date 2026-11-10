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
     * 采纳投稿：生成文章草稿并把投稿状态置为 APPROVED。
     *
     * @param submissionName 投稿 metadata.name
     * @param operator 执行采纳的后台用户名（写入文章 spec.owner）
     * @return 采纳结果（文章名 + 投稿名）
     */
    public Mono<AcceptResult> accept(String submissionName, String operator) {
        return client.fetch(Submission.class, submissionName)
            .switchIfEmpty(Mono.error(new IllegalArgumentException("投稿不存在或已被删除")))
            .flatMap(submission -> {
                var spec = submission.getSpec();
                if (spec == null || StringUtils.isBlank(spec.getTitle())) {
                    return Mono.error(new IllegalArgumentException("投稿数据异常，无法采纳"));
                }
                if (!"PENDING".equals(spec.getStatus())) {
                    return Mono.error(new IllegalArgumentException(
                        "仅待处理（PENDING）的投稿可以采纳，当前状态：" + statusText(spec.getStatus())));
                }
                return createPost(submission, operator)
                    .flatMap(post -> createBaseSnapshot(post, submission)
                        // 链上后续回填与返回值要的是文章名，快照名只在此处使用。
                        .flatMap(snapshotName -> linkPostToSnapshot(post, snapshotName)
                            .thenReturn(post.getMetadata().getName())))
                    .flatMap(postName -> markApproved(submission, postName))
                    .map(postName -> new AcceptResult(postName, submissionName));
            });
    }

    private Mono<Post> createPost(Submission submission, String operator) {
        var spec = submission.getSpec();
        var post = new Post();
        var metadata = new Metadata();
        metadata.setName(UUID.randomUUID().toString());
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
        return client.update(submission).thenReturn(postName);
    }

    private static String statusText(String status) {
        return switch (status == null ? "" : status) {
            case "APPROVED" -> "已采纳";
            case "REJECTED" -> "已驳回";
            case "DONE" -> "已处理";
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
