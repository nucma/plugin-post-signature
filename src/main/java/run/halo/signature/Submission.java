package run.halo.signature;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;
import lombok.EqualsAndHashCode;
import run.halo.app.extension.AbstractExtension;
import run.halo.app.extension.GVK;

/**
 * 投稿实体：访客通过前台「我要投稿」页面提交的稿件。
 *
 * <p>来源有两种：{@code website}（在线表单）与 {@code email}（引导到邮箱）。
 * 邮箱来源一般不需要落库，但为了后台统一查看、以及站长可能希望把「已通过邮件投来的
 * 稿」也登记进后台，这里统一存一条记录；在线投稿是否向收稿邮箱发通知由后台设置决定，
 * 未配置收稿邮箱时绝不外发（HALO-092/175）。
 *
 * @since 0.0.3
 */
@Data
@EqualsAndHashCode(callSuper = true)
@GVK(group = "signature.plugin.halo.run", version = "v1alpha1",
    kind = "Submission", plural = "submissions", singular = "submission")
public class Submission extends AbstractExtension {

    private SubmissionSpec spec;

    @Data
    public static class SubmissionSpec {

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED, description = "稿件标题")
        private String title;

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED, description = "正文内容")
        private String content;

        @Schema(description = "联系方式：邮箱 / 微信 / QQ / 手机等")
        private String contact;

        @Schema(description = "投稿人署名（可选）")
        private String author;

        @Schema(description = "稿件来源：website=在线表单，email=邮箱投稿")
        private String source;

        @Schema(description = "处理状态：PENDING=待处理，APPROVED=已采纳（已生成文章草稿），"
            + "REJECTED=已驳回，DONE=已处理")
        private String status;

        @Schema(description = "投稿类型：article=文章，idea=想法/选题，link=链接推荐，"
            + "resource=资源推荐；缺省按 article 处理（兼容旧数据）")
        private String type;

        @Schema(description = "相关链接：link/resource 类型投稿的推荐地址（选填）")
        private String url;

        @Schema(description = "采纳后生成的文章名（Post metadata.name），未采纳为空；"
            + "后台可据此跳转到文章编辑页")
        private String postName;

        @Schema(description = "提交者 IP（用于限流与追溯）")
        private String ip;
    }
}
