package run.halo.signature;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

import org.apache.commons.lang3.StringUtils;

/**
 * 邮件快捷审核的两个落地页：确认页与结果页。
 *
 * <p>自包含 HTML（内联样式、无外部资源），不依赖主题、不依赖登录态——邮件是在手机上点开的，
 * 任何外部 CSS/JS 都可能加载失败或被邮件客户端拦掉。</p>
 *
 * <p><strong>所有动态内容一律转义</strong>：标题、署名、联系方式、驳回理由都来自访客输入，
 * 直接拼进 HTML 等于把 XSS 送到管理员浏览器里。本类不输出任何未转义的访客数据。</p>
 *
 * @since 0.0.9
 */
final class ReviewPages {

    private static final DateTimeFormatter TIME_FMT =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm").withZone(ZoneId.systemDefault());

    /** 确认页上正文只放前这么多字，避免长稿把按钮顶到屏幕外。 */
    private static final int EXCERPT_MAX = 600;

    private ReviewPages() {
    }

    /** 动作：采纳 / 驳回。 */
    enum Action {
        ACCEPT, REJECT;

        static Action of(String raw) {
            if (raw == null) {
                return null;
            }
            return switch (raw.trim().toLowerCase(java.util.Locale.ROOT)) {
                case "accept", "approve" -> ACCEPT;
                case "reject" -> REJECT;
                default -> null;
            };
        }
    }

    /**
     * 确认页：只读展示 + 两个表单。
     *
     * <p>GET 绝不执行动作——邮件网关与客户端会预取邮件里的每个链接，GET 一旦有副作用，
     * 稿件会被扫描器批量「审核」掉。所有写操作都在 POST 上。</p>
     *
     * @param pending true 表示仍可审核；false 表示已是终态，只展示状态
     * @param hint 邮件里点进来时带的动作提示（只影响按钮视觉强调，不决定结果）
     */
    static String confirm(Submission submission, boolean pending, Action hint,
        String consoleUrl, String notice) {
        var spec = submission.getSpec();
        var title = spec == null ? "" : nullToEmpty(spec.getTitle());
        var status = spec == null ? "" : nullToEmpty(spec.getStatus());
        var name = submission.getMetadata().getName();
        var token = submission.getMetadata().getAnnotations()
            .getOrDefault(ReviewTokens.ANNO_TOKEN, "");

        var body = new StringBuilder();
        if (StringUtils.isNotBlank(notice)) {
            body.append("<div class=\"notice\">").append(esc(notice)).append("</div>");
        }

        body.append("<table class=\"meta\">")
            .append(row("标题", title, true))
            .append(row("署名", spec == null ? "" : nullToEmpty(spec.getAuthor()), false))
            .append(row("联系方式", spec == null ? "" : nullToEmpty(spec.getContact()), false))
            .append(row("类型", SubmissionMailNotifier.typeText(
                spec == null ? null : spec.getType()), false))
            .append(spec == null || StringUtils.isBlank(spec.getUrl()) ? ""
                : row("链接", spec.getUrl(), false))
            .append(row("提交时间", submission.getMetadata().getCreationTimestamp() == null
                ? "" : TIME_FMT.format(submission.getMetadata().getCreationTimestamp()), false))
            .append(row("状态", statusText(status), false))
            .append("</table>");

        if (spec != null && StringUtils.isNotBlank(spec.getContent())) {
            body.append("<h2 class=\"sec\">正文</h2><pre class=\"body\">")
                .append(esc(excerpt(spec.getContent())))
                .append("</pre>");
        }

        if (pending) {
            body.append("<h2 class=\"sec\">处理</h2>")
                .append("<form method=\"post\" class=\"act\">")
                .append(hidden(name, token))
                .append("<input type=\"hidden\" name=\"action\" value=\"accept\">")
                .append("<button type=\"submit\" class=\"btn btn-accept")
                .append(hint == Action.ACCEPT ? " btn-emph" : "")
                .append("\">采纳这篇投稿</button>")
                .append("<p class=\"tip\">采纳会立即生成一篇<strong>草稿</strong>文章，"
                    + "还需要到后台补封面、分类并发布。</p>")
                .append("</form>")
                .append("<form method=\"post\" class=\"act\">")
                .append(hidden(name, token))
                .append("<input type=\"hidden\" name=\"action\" value=\"reject\">")
                .append("<label class=\"lab\" for=\"reason\">驳回理由（选填，会写进通知邮件）</label>")
                .append("<textarea id=\"reason\" name=\"reason\" rows=\"3\" maxlength=\"500\" "
                    + "placeholder=\"例如：与本联盟定位不符 / 内容重复 / 信息不完整\"></textarea>")
                .append("<button type=\"submit\" class=\"btn btn-reject")
                .append(hint == Action.REJECT ? " btn-emph" : "")
                .append("\">驳回</button>")
                .append("</form>");
        } else {
            body.append("<div class=\"notice\">这篇稿件当前状态是「")
                .append(esc(statusText(status)))
                .append("」，不需要再审核。</div>");
        }

        if (StringUtils.isNotBlank(consoleUrl)) {
            body.append("<p class=\"foot\"><a href=\"").append(esc(consoleUrl))
                .append("\" rel=\"noreferrer noopener\">前往后台查看</a></p>");
        }

        return page("投稿快捷审核", body.toString());
    }

    /**
     * 结果页。
     *
     * @param ok 成功与否，只影响配色
     */
    static String result(boolean ok, String heading, String detail, String consoleUrl) {
        var body = new StringBuilder();
        body.append("<div class=\"result ").append(ok ? "result-ok" : "result-bad").append("\">")
            .append("<h2>").append(esc(heading)).append("</h2>")
            .append("<p>").append(esc(detail)).append("</p>")
            .append("</div>");
        if (StringUtils.isNotBlank(consoleUrl)) {
            body.append("<p class=\"foot\"><a href=\"").append(esc(consoleUrl))
                .append("\" rel=\"noreferrer noopener\">前往后台查看</a></p>");
        }
        body.append("<p class=\"foot muted\">本页可以直接关闭。</p>");
        return page("投稿快捷审核", body.toString());
    }

    // ---------- 内部 ----------

    private static String hidden(String name, String token) {
        return "<input type=\"hidden\" name=\"name\" value=\"" + esc(name) + "\">"
            + "<input type=\"hidden\" name=\"token\" value=\"" + esc(token) + "\">";
    }

    private static String row(String label, String value, boolean strong) {
        if (StringUtils.isBlank(value)) {
            return "";
        }
        return "<tr><th>" + esc(label) + "</th><td"
            + (strong ? " class=\"strong\"" : "") + ">"
            + esc(value) + "</td></tr>";
    }

    private static String excerpt(String content) {
        var flat = content.strip();
        return flat.length() <= EXCERPT_MAX
            ? flat : flat.substring(0, EXCERPT_MAX) + "\n……（已截断，完整内容请到后台查看）";
    }

    static String statusText(String status) {
        return switch (status == null ? "" : status) {
            case "PENDING" -> "待处理";
            case "APPROVED" -> "已采纳";
            case "REJECTED" -> "已驳回";
            case "DONE" -> "已处理";
            default -> StringUtils.isBlank(status) ? "未知" : status;
        };
    }

    /** HTML 转义：五个字符全覆盖，够用且不引入依赖。 */
    static String esc(String raw) {
        if (raw == null) {
            return "";
        }
        return raw.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace("\"", "&quot;")
            .replace("'", "&#39;");
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    /**
     * 页面骨架。配色走系统变量，跟随阅读者的明暗偏好——邮件常在夜里点开，
     * 一屏纯白在手机上很刺眼。
     */
    private static String page(String title, String body) {
        return """
            <!DOCTYPE html>
            <html lang="zh-CN">
            <head>
            <meta charset="utf-8">
            <meta name="viewport" content="width=device-width,initial-scale=1">
            <meta name="robots" content="noindex,nofollow">
            <title>%s</title>
            <style>
            :root{--bg:#f6f7f9;--card:#fff;--fg:#172033;--muted:#64748b;--line:#e5e7eb;
            --red:#d13e43;--green:#3f7d4a}
            @media (prefers-color-scheme:dark){:root{--bg:#15161a;--card:#1c1e24;--fg:#e8eaed;
            --muted:#9aa3af;--line:#2b2f38;--red:#e8686d;--green:#5f9e6b}}
            *{box-sizing:border-box}
            body{margin:0;padding:24px 16px 56px;background:var(--bg);color:var(--fg);
            font:15px/1.7 -apple-system,BlinkMacSystemFont,"Segoe UI","Microsoft YaHei",sans-serif}
            .wrap{max-width:640px;margin:0 auto}
            .card{background:var(--card);border:1px solid var(--line);border-radius:10px;
            padding:22px 22px 24px}
            h1{margin:0 0 4px;font-size:19px;letter-spacing:.01em}
            .sub{margin:0 0 18px;color:var(--muted);font-size:13px}
            .sec{margin:22px 0 8px;font-size:14px;color:var(--muted);font-weight:600}
            table.meta{width:100%%;border-collapse:collapse;font-size:14px}
            table.meta th{width:76px;padding:7px 0;color:var(--muted);font-weight:400;
            text-align:left;vertical-align:top}
            table.meta td{padding:7px 0;word-break:break-word}
            table.meta td.strong{font-weight:600}
            pre.body{margin:0;padding:12px 14px;border:1px solid var(--line);border-radius:8px;
            background:rgba(127,127,127,.06);font:13px/1.7 ui-monospace,SFMono-Regular,Menlo,
            Consolas,monospace;white-space:pre-wrap;word-break:break-word;max-height:340px;
            overflow:auto}
            form.act{margin:16px 0 0}
            .lab{display:block;margin:0 0 6px;color:var(--muted);font-size:13px}
            textarea{width:100%%;padding:10px 12px;border:1px solid var(--line);border-radius:8px;
            background:var(--card);color:var(--fg);font:inherit;font-size:14px;resize:vertical}
            .btn{display:inline-block;margin-top:10px;padding:10px 18px;border:0;border-radius:8px;
            font:inherit;font-weight:600;cursor:pointer}
            .btn-accept{background:var(--green);color:#fff}
            .btn-reject{background:transparent;color:var(--red);border:1px solid var(--red)}
            .btn-emph{outline:2px solid rgba(209,62,67,.35);outline-offset:2px}
            .tip{margin:8px 0 0;color:var(--muted);font-size:12.5px}
            .notice{margin:14px 0 0;padding:11px 13px;border-left:3px solid var(--red);
            border-radius:0 6px 6px 0;background:rgba(209,62,67,.08);font-size:13.5px}
            .result{margin:6px 0 0;padding:16px 18px;border-radius:8px;border-left:4px solid var(--line)}
            .result h2{margin:0 0 6px;font-size:17px}
            .result p{margin:0;color:var(--muted);font-size:14px}
            .result-ok{border-left-color:var(--green);background:rgba(63,125,74,.09)}
            .result-bad{border-left-color:var(--red);background:rgba(209,62,67,.08)}
            .foot{margin:20px 0 0;font-size:13.5px}
            .foot a{color:var(--red)}
            .muted{color:var(--muted)}
            </style>
            </head>
            <body><div class="wrap"><div class="card">
            <h1>%s</h1>
            <p class="sub">NUCMA 投稿 · 免登录快捷审核</p>
            %s
            </div></div></body>
            </html>
            """.formatted(esc(title), esc(title), body);
    }
}
