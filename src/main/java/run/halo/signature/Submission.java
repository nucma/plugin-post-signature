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
 * 稿」也登记进后台，这里统一存一条记录；表单提交会同时触发邮件通知到
 * {@code support@nucma.cn}。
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

        @Schema(description = "处理状态：PENDING=待处理，DONE=已处理")
        private String status;

        @Schema(description = "提交者 IP（用于限流与追溯）")
        private String ip;
    }
}
