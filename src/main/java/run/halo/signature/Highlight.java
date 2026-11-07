package run.halo.signature;

import io.swagger.v3.oas.annotations.media.Schema;
import java.util.LinkedHashSet;
import java.util.Set;
import lombok.Data;
import lombok.EqualsAndHashCode;
import run.halo.app.extension.AbstractExtension;
import run.halo.app.extension.GVK;

/**
 * 一条「全网划线」记录。
 *
 * <p>主题侧的划线（highlight.js）会把选中的正文文本（严格到标点）提交到这里，
 * 相同文本合并计数，不同浏览器/设备都能看到别人划过的句子。
 *
 * <p>设计要点：
 * <ul>
 *   <li>同一条 {@code text} 全局唯一（按 {@code postName + text} 建索引合并），
 *       所以「手机划了 PC 也能看到」靠的就是文本合并而不是区间去重。</li>
 *   <li>{@code signers} 保存匿名标识（前端 localStorage 生成的 sign），
 *       同一浏览器重复提交不会重复计数；数量就是 {@code signers.size()}。</li>
 *   <li>{@code start}/{@code end} 是正文纯文本偏移，只用于前端渲染定位，
 *       不参与合并键。</li>
 * </ul>
 *
 * @since 0.0.3
 */
@Data
@EqualsAndHashCode(callSuper = true)
@GVK(group = "signature.plugin.halo.run", version = "v1alpha1",
    kind = "Highlight", plural = "highlights", singular = "highlight")
public class Highlight extends AbstractExtension {

    private HighlightSpec spec;

    @Data
    public static class HighlightSpec {
        @Schema(requiredMode = Schema.RequiredMode.REQUIRED, description = "所属文章 name")
        private String postName;

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED, description = "划线文本（合并键，严格到标点）")
        private String text;

        @Schema(description = "正文纯文本起始偏移")
        private Integer start;

        @Schema(description = "正文纯文本结束偏移")
        private Integer end;

        @Schema(description = "匿名标识集合（去重计数用）")
        private Set<String> signers = new LinkedHashSet<>();

        @Schema(description = "创建时间（ISO-8601）")
        private String createdAt;
    }
}
