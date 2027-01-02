package run.halo.signature;

import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;
import reactor.core.scheduler.Schedulers;
import run.halo.app.extension.Scheme;
import run.halo.app.extension.SchemeManager;
import run.halo.app.extension.index.IndexSpecs;
import run.halo.app.plugin.BasePlugin;
import run.halo.app.plugin.PluginContext;

/**
 * 文章署名插件。
 *
 * <p>提供两件事：
 * <ol>
 *   <li>控制台扩展：在文章列表操作菜单加「设置署名」，写入文章元数据
 *       {@code nucma.cn/author}，主题侧读取该键展示，不绑定注册用户。</li>
 *   <li>全网划线 API：{@link HighlightsEndpoint} 暴露 {@code /highlights}
 *       端点，承接主题 {@code highlight.js} 提交的划线并跨端合并计数。</li>
 *   <li>投稿：{@link Submission} 扩展实体 + 公开提交 API + {@code /submit} 前台路由，
 *       访客可在线投稿，投稿落库并邮件通知收稿邮箱。</li>
 * </ol>
 *
 * @since 0.0.1
 */
@Slf4j
@Component
public class PostSignaturePlugin extends BasePlugin {

    private final SchemeManager schemeManager;
    private final HighlightSplitCleaner highlightSplitCleaner;
    private final SubmissionMailNotifier mailNotifier;
    /** 启动时异步清理任务的句柄，stop 时必须取消，避免停用/卸载后继续删改数据。 */
    private volatile reactor.core.Disposable cleanupTask;
    /** 维护任务（历史明文令牌 / 过期订阅清理）句柄。 */
    private volatile reactor.core.Disposable maintenanceTask;

    public PostSignaturePlugin(PluginContext pluginContext, SchemeManager schemeManager,
        HighlightSplitCleaner highlightSplitCleaner, SubmissionMailNotifier mailNotifier) {
        super(pluginContext);
        this.schemeManager = schemeManager;
        this.highlightSplitCleaner = highlightSplitCleaner;
        this.mailNotifier = mailNotifier;
    }

    @Override
    public void start() {
        // 划线按 postName + text 建索引：查询某篇、以及「相同文本合并」都依赖这两列，
        // 否则每次都要全表读进内存 filter，划线多了会越来越慢。
        schemeManager.register(Highlight.class, indexSpecs -> {
            indexSpecs.add(IndexSpecs.<Highlight, String>single("spec.postName", String.class)
                .indexFunc(highlight -> highlight.getSpec() == null
                    ? null : trimToNull(highlight.getSpec().getPostName())));
            indexSpecs.add(IndexSpecs.<Highlight, String>single("spec.text", String.class)
                .indexFunc(highlight -> highlight.getSpec() == null
                    ? null : trimToNull(highlight.getSpec().getText())));
            // 分页排序字段 spec.start 建索引；历史记录 start=null 统一归 0，排序稳定（HALO-227）。
            // 排序次级字段 metadata.name 由 Halo 核心对所有 Scheme 默认建索引，无需重复注册。
            indexSpecs.add(IndexSpecs.<Highlight, Integer>single("spec.start", Integer.class)
                .indexFunc(highlight -> highlight.getSpec() == null
                    || highlight.getSpec().getStart() == null
                    ? 0 : highlight.getSpec().getStart()));
        });
        // 投稿按 status / source / contact 建索引：后台按状态筛选、按来源过滤、
        // 以及「同一邮箱 PENDING 去重」都依赖这几列。
        schemeManager.register(Submission.class, indexSpecs -> {
            indexSpecs.add(IndexSpecs.<Submission, String>single("spec.status", String.class)
                .indexFunc(submission -> submission.getSpec() == null
                    ? null : trimToNull(submission.getSpec().getStatus())));
            indexSpecs.add(IndexSpecs.<Submission, String>single("spec.source", String.class)
                .indexFunc(submission -> submission.getSpec() == null
                    ? null : trimToNull(submission.getSpec().getSource())));
            // 索引侧统一 trim+小写：即使后续 CRUD/MCP 写入大写或带空格的联系方式，
            // 查重侧按小写精确查询的索引也能命中，不必等重启归一化（HALO-112/351）
            indexSpecs.add(IndexSpecs.<Submission, String>single("spec.contact", String.class)
                .indexFunc(submission -> submission.getSpec() == null
                    ? null : trimLowerToNull(submission.getSpec().getContact())));
        });
        // 复位 stopped 并换新代次，使同 bean 停启后划线清理与启动维护均能再跑一轮（HALO-099/270/271/313）
        highlightSplitCleaner.start();
        mailNotifier.start();
        // 旧版随机 name 造成的划线分裂数据：启动后异步清理一次，幂等，不阻塞插件启动。
        var previous = cleanupTask;
        if (previous != null && !previous.isDisposed()) {
            previous.dispose();
        }
        cleanupTask = highlightSplitCleaner.runOnce()
            .subscribeOn(Schedulers.boundedElastic())
            .subscribe(result -> log.info("划线去重任务完成：{}", result),
                error -> log.warn("划线去重任务失败（不影响插件运行）", error));

        var previousMaintenance = maintenanceTask;
        if (previousMaintenance != null && !previousMaintenance.isDisposed()) {
            previousMaintenance.dispose();
        }
        maintenanceTask = mailNotifier.runStartupMaintenance()
            .subscribe(null, error -> log.warn("启动维护任务失败（不影响插件运行）", error));
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        var trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static String trimLowerToNull(String value) {
        var trimmed = trimToNull(value);
        return trimmed == null ? null : trimmed.toLowerCase(java.util.Locale.ROOT);
    }

    @Override
    public void stop() {
        var task = cleanupTask;
        cleanupTask = null;
        highlightSplitCleaner.stop();
        if (task != null && !task.isDisposed()) {
            task.dispose();
        }
        var maintenance = maintenanceTask;
        maintenanceTask = null;
        if (maintenance != null && !maintenance.isDisposed()) {
            maintenance.dispose();
        }
        // 维护任务已派发的写操作也要在停插件时立即停止（HALO-271）
        mailNotifier.stop();
        schemeManager.unregister(Scheme.buildFromType(Highlight.class));
        schemeManager.unregister(Scheme.buildFromType(Submission.class));
    }
}
