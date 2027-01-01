package run.halo.signature;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.apache.commons.lang3.StringUtils;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import run.halo.app.core.extension.notification.Reason;
import run.halo.app.core.extension.notification.Subscription;
import run.halo.app.extension.ListOptions;
import run.halo.app.extension.Metadata;
import run.halo.app.extension.ReactiveExtensionClient;
import run.halo.app.infra.ExternalLinkProcessor;
import run.halo.app.notification.NotificationCenter;
import run.halo.app.notification.NotificationReasonEmitter;
import run.halo.app.notification.UserIdentity;
import run.halo.app.plugin.ReactiveSettingFetcher;

/**
 * 投稿邮件通知：新投稿通知收稿邮箱与管理员、回执给投稿人，驳回 / 采纳 / 收纳通知投稿人。
 *
 * <p>邮件走 Halo 通知中心（与成员插件同一套机制），发信依赖站点已配置的邮件通知器。
 * 投递失败只记日志、不影响业务——避免 SMTP 抖动把投稿或审核动作搞失败。</p>
 *
 * <p><strong>通知中心是按订阅关系投递的</strong>：只 emit 不订阅，Reason 建出来但没有任何
 * 接收者，会被无视、邮件永远发不出去。所以每次投递前都要先
 * {@code notificationCenter.subscribe(subscriber, interestReason)}，再 emit，顺序反了无效。
 * 订阅以「收件邮箱 + reasonType」为键，Halo 内部按该组合命名，重复订阅是覆盖而不是堆垃圾。</p>
 *
 * <p><strong>多收件人必须一人一条 Reason</strong>：订阅表达式按 {@code props.receiptEmail}
 * 匹配，一条 Reason 的 attributes 只能带一个 {@code receiptEmail}，所以收稿邮箱 + 管理员
 * 两个地址要各 emit 一次，不能合并在同一条里。</p>
 *
 * @since 0.0.3
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SubmissionMailNotifier {

    /** 未配置收稿邮箱时留空，绝不向写死的第三方邮箱外发投稿全文。 */
    static final String DEFAULT_RECEIVE_EMAIL = "";

    /** 未配置管理员抄送邮箱时留空。 */
    static final String DEFAULT_ADMIN_EMAIL = "";

    /** ReasonType 名称，与 extensions/notification.yaml 里声明的保持一致。 */
    static final String SUBMISSION_REASON = "submission-new";

    /** 投稿回执 ReasonType（发给投稿人本人，告知「已收到」）。 */
    static final String SUBMISSION_RECEIVED_REASON = "submission-received";

    /** 在线投稿邮箱验证码 ReasonType。 */
    static final String SUBMISSION_VERIFY_CODE_REASON = "submission-verify-code";

    /** 驳回通知 ReasonType 名称。 */
    static final String SUBMISSION_REJECTED_REASON = "submission-rejected";

    /** 采纳通知 ReasonType 名称。 */
    static final String SUBMISSION_ACCEPTED_REASON = "submission-accepted";

    /** 收纳（标记已处理）通知 ReasonType 名称。 */
    static final String SUBMISSION_DONE_REASON = "submission-done";

    /** 收件人属性名：订阅表达式按它匹配，模板按需取用。 */
    static final String RECEIPT_EMAIL_ATTR = "receiptEmail";

    /** 通知中心卡住时不能让线程无限 pending，超时即放弃本次通知。 */
    static final Duration NOTIFY_TIMEOUT = Duration.ofSeconds(10);

    /** 快捷审核链接默认有效期（7 天）。 */
    static final Duration DEFAULT_QUICK_REVIEW_TTL = Duration.ofDays(7);

    /** 测试邮件标题，方便收件人一眼认出这是配置验证而非真实投稿。 */
    static final String TEST_MAIL_TITLE = "测试邮件";

    /**
     * 历史版本写死的默认收稿邮箱（HALO-092/175）：存量 ConfigMap 里可能仍残留，
     * 读取时一律剔除，避免把投稿继续发往第三方邮箱。
     */
    static final java.util.Set<String> LEGACY_DEFAULT_EMAILS =
        java.util.Set.of("support@nucma.cn", "admin@nucma.cn");

    /** 联系方式是否为邮箱：只对邮箱发回执，微信 / QQ / 手机发不了。 */
    private static final Pattern EMAIL_PATTERN =
        Pattern.compile("^[^@\\s,;]+@[^@\\s,;]+\\.[^@\\s,;]{2,}$");

    private final NotificationReasonEmitter notificationReasonEmitter;
    private final NotificationCenter notificationCenter;
    private final ExternalLinkProcessor externalLinkProcessor;
    private final ReactiveSettingFetcher settingFetcher;
    /** 签发快捷审核令牌要把注解写回稿件，所以这里需要写权限。 */
    private final ReactiveExtensionClient client;

    /** 后台「投稿」设置组。 */
    @lombok.Data
    public static class SubmissionConfig {
        /** 收稿邮箱，支持用逗号分隔写多个。 */
        private String receiveEmail;
        /** 管理员抄送邮箱，支持用逗号分隔写多个。 */
        private String adminEmail;
        /**
         * 布尔项默认 false：Jackson 反序列化「部分损坏的 JSON（缺字段）」时会保留 false，
         * 天然 fail-closed；全新安装（没有 submission 分组）才由 {@link #defaults()} 显式开启（HALO-096）。
         */
        private boolean notifySubmitter = false;
        private boolean submitByEmail = false;
        private boolean submitByWeb = false;
        /** 新投稿通知邮件里是否附带免登录「采纳 / 驳回」按钮（默认关）。 */
        private boolean mailQuickReview = false;
        /** 快捷审核链接有效期（小时）；用 Integer 以便区分「没配」与「配了 0」。 */
        private Integer mailQuickReviewTtlHours = null;
        /** 仅内存标记：true=ConfigMap 读取异常导致的 fail-closed，用于后台告警；不可由 ConfigMap 伪造（HALO-271）。 */
        @com.fasterxml.jackson.annotation.JsonIgnore
        private boolean configReadFailed = false;
    }

    /** 历史默认邮箱一次性迁移标记：迁移完成后允许用户显式保存同名邮箱（HALO-092/175）。 */
    private volatile boolean legacyMailMigrated = false;
    /** 插件 stop 后置位：维护任务不再派发任何写操作（HALO-271）。 */
    private volatile boolean stopped = false;
    /** 快捷审核配置纪元：每次开关切换递增，使旧令牌在关闭再打开后仍永久失效（HALO-095/261）。 */
    private volatile int quickReviewEpoch = 1;
    private volatile Boolean lastQuickReviewEnabled = null;

    public void stop() {
        stopped = true;
    }

    int quickReviewEpoch() {
        return quickReviewEpoch;
    }

    private void observeQuickReview(SubmissionConfig cfg) {
        if (cfg == null) {
            return;
        }
        var enabled = cfg.isMailQuickReview();
        var previous = lastQuickReviewEnabled;
        lastQuickReviewEnabled = enabled;
        if (previous != null && previous != enabled) {
            quickReviewEpoch++;
            log.info("邮件快捷审核开关变更，旧审核令牌全部作废: enabled={} epoch={}",
                enabled, quickReviewEpoch);
        }
    }

    private Mono<SubmissionConfig> config() {
        return settingFetcher.fetch("submission", SubmissionConfig.class)
            // 区分「未配置（全新安装，走设置默认）」与「读取失败（fail-closed + 告警）」（HALO-096）
            .map(cfg -> {
                var effective = cfg == null ? defaults() : cfg;
                // 读取成功时绝不保留伪造/残留的失败告警标记（HALO-271）
                effective.setConfigReadFailed(false);
                observeQuickReview(effective);
                return effective;
            })
            .defaultIfEmpty(defaults())
            .onErrorResume(error -> {
                log.warn("读取投稿设置失败，按 fail-closed（关闭公开投稿）处理: {}", error.toString());
                return Mono.just(failClosed());
            });
    }

    /** 配置不可读时的安全兜底：公开投稿全渠道关闭、通知关闭、快捷审核关闭（HALO-175）。 */
    private static SubmissionConfig failClosed() {
        var cfg = defaults();
        cfg.setSubmitByWeb(false);
        cfg.setSubmitByEmail(false);
        cfg.setNotifySubmitter(false);
        cfg.setMailQuickReview(false);
        cfg.setConfigReadFailed(true);
        return cfg;
    }

    /**
     * 后台「投稿」设置（读不到时返回全开的默认值），供公开端点判断投稿方式开关。
     */
    public Mono<SubmissionConfig> submissionConfig() {
        return config();
    }

    private static SubmissionConfig defaults() {
        var cfg = new SubmissionConfig();
        cfg.setReceiveEmail(DEFAULT_RECEIVE_EMAIL);
        cfg.setAdminEmail(DEFAULT_ADMIN_EMAIL);
        cfg.setNotifySubmitter(true);
        // 布尔项在兜底路径里也显式设上：设置读不到时它决定投稿页与接口的默认行为，
        // 不能只靠字段初始化（Jackson 反序列化与 defaultIfEmpty 走的是两条路径）。
        cfg.setSubmitByEmail(true);
        cfg.setSubmitByWeb(true);
        // 快捷审核默认关：免登录审核等于「拿到邮件就能改状态」，必须站长主动开。
        cfg.setMailQuickReview(false);
        cfg.setMailQuickReviewTtlHours((int) DEFAULT_QUICK_REVIEW_TTL.toHours());
        return cfg;
    }

    /**
     * 收稿收件人：收稿邮箱 + 管理员抄送，去重后返回。
     * 未配置或配置读取失败时返回空列表（fail-closed），不向任何写死的第三方邮箱外发。
     */
    Mono<List<String>> staffEmails() {
        return config().map(this::staffEmailsOf);
    }

    private List<String> staffEmailsOf(SubmissionConfig cfg) {
        var emails = new ArrayList<String>();
        emails.addAll(parseEmails(cfg.getReceiveEmail()));
        emails.addAll(parseEmails(cfg.getAdminEmail()));
        return emails.stream()
            // 迁移前剔除历史写死的第三方邮箱；迁移后恢复正常配置语义（HALO-092/175）
            .filter(email -> legacyMailMigrated
                || !LEGACY_DEFAULT_EMAILS.contains(email.toLowerCase(java.util.Locale.ROOT)))
            .distinct().toList();
    }

    /**
     * 一次性迁移存量 ConfigMap 里历史写死的 support@/admin@nucma.cn 并落标记（HALO-092/175）：
     * 清掉旧默认邮箱避免继续外发，之后管理员显式保存同名邮箱时不再被误剔。
     * 用 ConfigMap 注解作为迁移幂等标记，避免重启后重复改写。
     */
    static final String LEGACY_MAIL_MIGRATED_ANNO = "nucma.cn/legacy-mail-migrated";
    static final String CONFIG_MAP_NAME = "plugin-post-signature-configmap";

    Mono<Void> migrateLegacyDefaultEmails() {
        return client.fetch(run.halo.app.extension.ConfigMap.class, CONFIG_MAP_NAME)
            .flatMap(cm -> {
                var annotations = cm.getMetadata() == null
                    ? null : cm.getMetadata().getAnnotations();
                if (annotations != null && "true".equals(annotations.get(LEGACY_MAIL_MIGRATED_ANNO))) {
                    legacyMailMigrated = true;
                    return Mono.empty();
                }
                var data = cm.getData();
                if (data == null) {
                    return markLegacyMailMigrated(cm);
                }
                var raw = data.get("submission");
                if (StringUtils.isBlank(raw)) {
                    return markLegacyMailMigrated(cm);
                }
                var changed = new java.util.concurrent.atomic.AtomicBoolean(false);
                try {
                    var tree = new com.fasterxml.jackson.databind.ObjectMapper().readTree(raw);
                    for (var field : List.of("receiveEmail", "adminEmail")) {
                        var node = tree.get(field);
                        if (node == null || !node.isTextual()) {
                            continue;
                        }
                        var kept = parseEmails(node.asText()).stream()
                            .filter(email -> !LEGACY_DEFAULT_EMAILS.contains(
                                email.toLowerCase(java.util.Locale.ROOT)))
                            .toList();
                        var original = parseEmails(node.asText());
                        if (kept.size() != original.size()) {
                            changed.set(true);
                            ((com.fasterxml.jackson.databind.node.ObjectNode) tree)
                                .put(field, String.join(",", kept));
                        }
                    }
                    if (changed.get()) {
                        var mutable = new java.util.LinkedHashMap<>(data);
                        mutable.put("submission", tree.toString());
                        cm.setData(mutable);
                        log.info("已迁移清理存量 ConfigMap 里的历史默认收稿邮箱: {}", CONFIG_MAP_NAME);
                    }
                } catch (Exception error) {
                    log.warn("解析存量投稿设置失败，仅清理内存侧历史默认邮箱: {}", error.toString());
                }
                return markLegacyMailMigrated(cm);
            })
            .onErrorResume(error -> {
                log.warn("迁移历史默认收稿邮箱失败（内存侧仍按历史默认剔除）: {}", error.toString());
                return Mono.empty();
            })
            .then();
    }

    private Mono<Void> markLegacyMailMigrated(run.halo.app.extension.ConfigMap cm) {
        if (stopped) {
            return Mono.empty();
        }
        if (cm.getMetadata() == null) {
            cm.setMetadata(new Metadata());
        }
        var annotations = cm.getMetadata().getAnnotations() == null
            ? new java.util.HashMap<String, String>() : cm.getMetadata().getAnnotations();
        annotations.put(LEGACY_MAIL_MIGRATED_ANNO, "true");
        cm.getMetadata().setAnnotations(annotations);
        return client.update(cm)
            .doOnSuccess(ignored -> legacyMailMigrated = true)
            .onErrorResume(error -> {
                log.warn("写入历史默认邮箱迁移标记失败: {}", error.toString());
                return Mono.empty();
            })
            .then();
    }

    /** 向投稿人邮箱发送 6 位验证码（仅用于在线投稿验证）。 */
    public Mono<Void> sendVerifyCode(String email, String code) {
        if (!isEmail(email)) {
            // 明确失败而不是空 mono，避免端点返回空响应而用户以为已发送（HALO-167）
            return Mono.error(new IllegalArgumentException("请填写正确的邮箱地址"));
        }
        var subject = Reason.Subject.builder()
            .apiVersion("notification.halo.run/v1alpha1")
            .kind("Reason")
            .name(SUBMISSION_VERIFY_CODE_REASON)
            .build();
        return subscribe(email, SUBMISSION_VERIFY_CODE_REASON)
            .then(notificationReasonEmitter.emit(SUBMISSION_VERIFY_CODE_REASON, builder -> builder
                .author(UserIdentity.anonymousWithEmail(email))
                .subject(subject)
                .attributes(Map.of("code", code, RECEIPT_EMAIL_ATTR, email))))
            .then();
    }

    /** 是否给投稿人发通知（后台可关）。 */
    Mono<Boolean> notifySubmitterEnabled() {
        return config().map(SubmissionConfig::isNotifySubmitter);
    }

    /** 收稿邮箱（首个，兼容旧调用）；未配置时返回空流，调用方需自行兜底。 */
    Mono<String> receiveEmail() {
        return staffEmails()
            .filter(list -> !list.isEmpty())
            .map(list -> list.get(0));
    }

    /**
     * 新投稿：通知收稿邮箱与管理员，并给投稿人本人发「已收到」回执。
     *
     * <p>永不抛错（失败仅记日志）——邮件不能反向影响投稿入库。</p>
     */
    public Mono<Void> notifyAsync(Submission submission) {
        // 收稿通知与投稿人回执并行、各自 10 秒超时互不取消（HALO-106）：先前的串行写法
        // 里 staff 邮件慢或超时会连带取消回执。
        var staff = publishNew(submission)
            .timeout(NOTIFY_TIMEOUT)
            .onErrorResume(error -> {
                log.warn("新投稿收稿通知投递失败（不影响回执）: {}", error.toString());
                return Mono.empty();
            });
        var receipt = receipt(submission)
            .timeout(NOTIFY_TIMEOUT)
            .onErrorResume(error -> {
                log.warn("投稿回执投递失败（不影响收稿通知）: {}", error.toString());
                return Mono.empty();
            });
        return Mono.whenDelayError(staff, receipt)
            .subscribeOn(Schedulers.boundedElastic());
    }

    /**
     * 驳回通知：发到投稿人填写的邮箱，永不抛错。
     */
    public Mono<Void> notifyRejectedAsync(Submission submission, String reason) {
        return Mono.defer(() -> publishRejected(submission, reason))
            .subscribeOn(Schedulers.boundedElastic())
            .timeout(NOTIFY_TIMEOUT)
            .onErrorResume(error -> {
                log.warn("投稿驳回邮件通知投递失败: {}", error.toString());
                return Mono.empty();
            });
    }

    /**
     * 采纳通知：发到投稿人填写的邮箱，永不抛错。
     *
     * @param submission 被采纳的投稿（联系方式用于定位收件人）
     * @param postName 采纳生成的文章名，用于拼控制台编辑地址
     */
    public Mono<Void> notifyAcceptedAsync(Submission submission, String postName) {
        return Mono.defer(() -> publishAccepted(submission, postName))
            .subscribeOn(Schedulers.boundedElastic())
            .timeout(NOTIFY_TIMEOUT)
            .onErrorResume(error -> {
                log.warn("投稿采纳邮件通知投递失败: {}", error.toString());
                return Mono.empty();
            });
    }

    /**
     * 收纳（标记已处理）通知：发到投稿人填写的邮箱，永不抛错。
     */
    public Mono<Void> notifyDoneAsync(Submission submission) {
        return Mono.defer(() -> publishDone(submission))
            .subscribeOn(Schedulers.boundedElastic())
            .timeout(NOTIFY_TIMEOUT)
            .onErrorResume(error -> {
                log.warn("投稿收纳邮件通知投递失败: {}", error.toString());
                return Mono.empty();
            });
    }

    /**
     * 向后台设置的收稿邮箱与管理员抄送发一封测试通知（reasonType 沿用
     * {@code submission-new}），用于验证投稿邮件配置是否可用。
     *
     * <p>返回值语义是「已交给通知链」（订阅 + emit 走完），<strong>不是「已送达」</strong>——
     * 真正的投递由站点邮件通知器异步完成，SMTP 连不上时这里依然返回 true，需查日志确认。</p>
     *
     * @return true=已派发（订阅 + emit 完成），false=未配置收件人或派发失败（已记日志）
     */
    public Mono<Boolean> sendTestMail() {
        return Mono.defer(() -> staffEmails()
                .flatMap(emails -> emails.isEmpty() ? Mono.just(false)
                    : publishNew(testSubmission()).thenReturn(true)))
            .subscribeOn(Schedulers.boundedElastic())
            .timeout(NOTIFY_TIMEOUT)
            .onErrorResume(error -> {
                log.warn("测试邮件派发失败: {}", error.toString());
                return Mono.just(false);
            });
    }

    /** 构造一封只用于配置验证的合成投稿，不落库。 */
    private static Submission testSubmission() {
        var submission = new Submission();
        submission.setApiVersion("signature.plugin.halo.run/v1alpha1");
        submission.setKind("Submission");
        var metadata = new Metadata();
        metadata.setName("test-mail-" + UUID.randomUUID());
        metadata.setCreationTimestamp(Instant.now());
        submission.setMetadata(metadata);

        var spec = new Submission.SubmissionSpec();
        spec.setTitle(TEST_MAIL_TITLE);
        spec.setContent("这是一封来自「文章署名与投稿」插件的测试邮件，"
            + "用于验证投稿通知的邮件配置是否可用。收到即表示配置正常，无需回复。");
        spec.setAuthor("系统测试");
        spec.setContact("");
        spec.setType("article");
        spec.setSource("website");
        spec.setStatus("PENDING");
        submission.setSpec(spec);
        return submission;
    }

    private Mono<Void> publishNew(Submission submission) {
        var spec = submission.getSpec();
        var subject = subjectOf(submission, spec == null ? "新投稿" : nullToEmpty(spec.getTitle()));
        var type = spec == null || spec.getType() == null ? "article" : spec.getType();
        var attributes = new HashMap<String, Object>();
        attributes.put("title", spec == null ? "" : nullToEmpty(spec.getTitle()));
        attributes.put("author", spec == null ? "" : nullToEmpty(spec.getAuthor()));
        attributes.put("contact", spec == null ? "" : nullToEmpty(spec.getContact()));
        attributes.put("content", spec == null ? "" : nullToEmpty(spec.getContent()));
        attributes.put("type", typeText(type));
        attributes.put("url", spec == null ? "" : nullToEmpty(spec.getUrl()));
        attributes.put("manageUrl",
            externalLinkProcessor.processLink("/console/plugins/PluginPostSignature"));
        return staffEmails().flatMap(emails -> {
            if (emails.isEmpty()) {
                // 没有收件人时不签发令牌：否则会覆盖并作废上一封邮件里仍有效的审核链接（HALO-176）
                return Mono.empty();
            }
            // 令牌签发先于 emit；若 emit 失败，仅在仍持有本次签发令牌时才恢复旧令牌，
            // 不能让一次发信故障复活已清令牌或覆盖新签令牌（HALO-176/268）。
            var previousToken = previousTokenOf(submission);
            return quickReviewAttributes(submission).flatMap(signed -> {
                attributes.putAll(signed.attributes());
                return emitTo(emails, SUBMISSION_REASON, subject, attributes)
                    .onErrorResume(error -> restorePreviousToken(submission, previousToken,
                        signed.issuedHash()).then(Mono.error(error)));
            });
        });
    }

    /** 管理端重发新投稿通知并签发新审核链接（HALO-168）。 */
    public Mono<Boolean> resendNewNotification(Submission submission) {
        return staffEmails()
            .flatMap(emails -> emails.isEmpty() ? Mono.just(false)
                : publishNew(submission).thenReturn(true))
            .subscribeOn(Schedulers.boundedElastic())
            .timeout(NOTIFY_TIMEOUT)
            .onErrorResume(error -> {
                log.warn("重发新投稿通知失败: {}", error.toString());
                return Mono.just(false);
            });
    }

    /** 签发结果与本次令牌哈希，供 emit 失败时做条件恢复（HALO-268）。 */
    private record SignedReviewAttributes(Map<String, Object> attributes, String issuedHash) {}

    /**
     * 给新投稿通知邮件补上「免登录快捷审核」的三个链接。
     *
     * <p>令牌签在稿件自身的注解上（见 {@link ReviewTokens}），所以这里要先落库再拿链接；
     * 落库失败就退化成「这封邮件没有按钮」，而不是让整封通知发不出去——管理员仍然可以
     * 点「前往后台查看」。</p>
     *
     * <p>两个返回空 Map 的情况：① 后台没开这个开关（默认关）；
     * ② 稿件还没落库（测试邮件用的是合成实体，没有 uid，签出来的链接点开只会 404）。</p>
     */
    private Mono<SignedReviewAttributes> quickReviewAttributes(Submission submission) {
        return config().flatMap(cfg -> {
            if (!cfg.isMailQuickReview()) {
                return Mono.just(new SignedReviewAttributes(Map.of(), null));
            }
            // 落库过的稿件才有 version（Halo 写入时置 1），合成实体（测试邮件）没有，
            // 给它签令牌只会签出一个点开就 404 的链接。
            if (submission.getMetadata() == null
                || submission.getMetadata().getVersion() == null) {
                return Mono.just(new SignedReviewAttributes(Map.of(), null));
            }
            var ttlHours = ReviewTokens.clampTtlHours(cfg.getMailQuickReviewTtlHours());
            var token = ReviewTokens.assign(submission, Instant.now(),
                Duration.ofHours(ttlHours), quickReviewEpoch);
            var issuedHash = submission.getMetadata().getAnnotations()
                .get(ReviewTokens.ANNO_TOKEN);
            return client.update(submission)
                .map(saved -> {
                    var base = "/apis/api.plugin.halo.run/v1alpha1"
                        + SubmissionReviewEndpoint.BASE_PATH
                        + "?name=" + saved.getMetadata().getName()
                        + "&token=" + token;
                    Map<String, Object> attributes = new HashMap<>();
                    attributes.put("reviewUrl", externalLinkProcessor.processLink(base));
                    attributes.put("acceptUrl",
                        externalLinkProcessor.processLink(base + "&action=accept"));
                    attributes.put("rejectUrl",
                        externalLinkProcessor.processLink(base + "&action=reject"));
                    attributes.put("reviewTtlHours", String.valueOf(ttlHours));
                    // 整句由后端拼好再交给模板：纯文本体的行内表达式里做多段字符串
                    // 拼接会让 Thymeleaf 整行放弃渲染（实测会原样输出 [(${...})]）。
                    attributes.put("reviewTtlText",
                        "链接有效期 " + ttlHours + " 小时，且只能用一次。");
                    return new SignedReviewAttributes(attributes, issuedHash);
                })
                .onErrorResume(error -> {
                    // 并发更新撞车（比如管理员恰好同时在处理这篇稿）不该拖累通知。
                    log.warn("签发快捷审核令牌失败，本次通知不带审核按钮: {}", error.toString());
                    return Mono.just(new SignedReviewAttributes(Map.of(), null));
                });
        });
    }

    /** 记录签发新令牌前的旧值，用于 emit 失败时回滚。 */
    private static java.util.Map<String, String> previousTokenOf(Submission submission) {
        var annotations = submission == null || submission.getMetadata() == null
            ? null : submission.getMetadata().getAnnotations();
        if (annotations == null) {
            return java.util.Map.of();
        }
        var previous = new java.util.HashMap<String, String>();
        var token = annotations.get(ReviewTokens.ANNO_TOKEN);
        var expires = annotations.get(ReviewTokens.ANNO_EXPIRES);
        if (token != null) {
            previous.put(ReviewTokens.ANNO_TOKEN, token);
        }
        if (expires != null) {
            previous.put(ReviewTokens.ANNO_EXPIRES, expires);
        }
        return previous;
    }

    /**
     * 发信失败后把审核令牌恢复成签发前的状态（HALO-176/268）：
     * 仅当当前注解仍是本次签发的值才恢复，避免复活已清令牌或覆盖新签令牌。
     */
    private Mono<Void> restorePreviousToken(Submission submission,
        java.util.Map<String, String> previous, String issuedHash) {
        if (stopped || issuedHash == null || submission == null
            || submission.getMetadata() == null
            || submission.getMetadata().getVersion() == null) {
            return Mono.empty();
        }
        return client.fetch(Submission.class, submission.getMetadata().getName())
            .flatMap(latest -> {
                var annotations = latest.getMetadata().getAnnotations();
                if (annotations == null || !issuedHash.equals(annotations.get(ReviewTokens.ANNO_TOKEN))) {
                    log.warn("跳过审核令牌恢复：当前令牌已变更或已作废 submission={}",
                        latest.getMetadata().getName());
                    return Mono.empty();
                }
                ReviewTokens.clear(latest);
                annotations.putAll(previous);
                return client.update(latest).then();
            })
            .onErrorResume(error -> {
                log.warn("恢复审核令牌失败（上一封审核链接可能已作废）: {}", error.toString());
                return Mono.empty();
            });
    }

    /**
     * 后台配置状态：供投稿管理页提示「未配置收稿邮箱 / 设置读取失败」（HALO-092/175）。
     * 单次配置快照，避免两次读取结论自相矛盾（HALO-271）。
     */
    public Mono<ConfigStatus> configStatus() {
        return config().map(cfg -> new ConfigStatus(cfg.isSubmitByWeb(), cfg.isSubmitByEmail(),
            cfg.isNotifySubmitter(), cfg.isMailQuickReview(),
            !staffEmailsOf(cfg).isEmpty(), cfg.isConfigReadFailed()));
    }

    /** 后台投稿配置状态（不含任何邮箱地址与稿件内容）。 */
    public record ConfigStatus(boolean submitByWeb, boolean submitByEmail,
        boolean notifySubmitter, boolean mailQuickReview, boolean staffMailConfigured,
        boolean configReadFailed) {}

    /**
     * 清理过期的匿名订阅记录（HALO-093/165）：给验证码邮箱逐个注册 Subscription，
     * 长期运行会无限增长，启动时和发码时按阈值清理超过 {@value #SUBSCRIPTION_TTL} 的条目。
     */
    static final Duration SUBSCRIPTION_TTL = Duration.ofDays(1);
    private static final int SUBSCRIPTION_PRUNE_THRESHOLD = 200;
    private volatile long lastSubscriptionPruneAt = 0;

    Mono<Void> cleanupStaleSubscriptions() {
        long now = System.currentTimeMillis();
        if (stopped || now - lastSubscriptionPruneAt < Duration.ofHours(1).toMillis()) {
            return Mono.empty();
        }
        var cutoff = Instant.now().minus(SUBSCRIPTION_TTL);
        return client.listAll(run.halo.app.core.extension.notification.Subscription.class,
                new ListOptions(), Sort.unsorted())
            .filter(sub -> !stopped && sub.getSpec() != null && sub.getSpec().getReason() != null
                && isOwnReason(sub.getSpec().getReason().getReasonType())
                && sub.getMetadata() != null && sub.getMetadata().getCreationTimestamp() != null
                && sub.getMetadata().getCreationTimestamp().isBefore(cutoff))
            .take(SUBSCRIPTION_PRUNE_THRESHOLD)
            .flatMap(sub -> client.delete(sub).onErrorResume(error -> Mono.empty()), 4)
            .then()
            .doOnSuccess(ignored -> lastSubscriptionPruneAt = System.currentTimeMillis());
    }

    /** 本插件注册的全部通知 reason（HALO-093）：清理不只覆盖验证码一种。 */
    private static boolean isOwnReason(String reasonType) {
        return reasonType != null && reasonType.startsWith("submission-");
    }

    /** 启动时清理注解里残留的历史明文审核令牌（HALO-168），只删明文、不触碰新哈希。 */
    Mono<Void> cleanupLegacyReviewTokens() {
        return Mono.defer(() -> {
            if (stopped) {
                return Mono.empty();
            }
            return client.listAll(Submission.class, new ListOptions(), Sort.unsorted())
                .filter(submission -> !stopped && ReviewTokens.scrubLegacyPlaintext(submission))
                .flatMap(submission -> client.update(submission)
                    .doOnSuccess(ignored -> log.info("已清理历史明文审核令牌: submission={}",
                        submission.getMetadata().getName())), 4)
                .then();
        })
            // 失败不吞错，返回给启动维护任务记录并允许下次重启重试（HALO-168）
            .retryWhen(reactor.util.retry.Retry.backoff(2, Duration.ofSeconds(1))
                .filter(error -> !stopped));
    }

    /** 给投稿人发「投稿已收到」回执；联系方式不是邮箱就跳过。 */
    private Mono<Void> receipt(Submission submission) {
        var spec = submission.getSpec();
        var contact = spec == null ? null : spec.getContact();
        return notifySubmitterEnabled()
            .filter(Boolean::booleanValue)
            .filter(enabled -> isEmail(contact))
            .flatMap(enabled -> {
                var subject = subjectOf(submission,
                    "投稿回执：" + nullToEmpty(spec.getTitle()));
                var type = spec.getType() == null ? "article" : spec.getType();
                var attributes = new HashMap<String, Object>();
                attributes.put("title", nullToEmpty(spec.getTitle()));
                attributes.put("type", typeText(type));
                return emitTo(List.of(contact.trim()), SUBMISSION_RECEIVED_REASON,
                    subject, attributes);
            })
            .then();
    }

    private Mono<Void> publishRejected(Submission submission, String reason) {
        var spec = submission.getSpec();
        var title = spec == null ? "" : nullToEmpty(spec.getTitle());
        var subject = subjectOf(submission, "投稿结果通知：" + title);
        var attributes = new HashMap<String, Object>();
        attributes.put("title", title);
        attributes.put("reason", nullToEmpty(reason));
        return submitterEmails(submission).flatMap(emails ->
            emitTo(emails, SUBMISSION_REJECTED_REASON, subject, attributes));
    }

    private Mono<Void> publishAccepted(Submission submission, String postName) {
        var spec = submission.getSpec();
        var subject = subjectOf(submission, "投稿结果通知：稿件已采纳");
        var attributes = new HashMap<String, Object>();
        attributes.put("title", spec == null ? "" : nullToEmpty(spec.getTitle()));
        // 采纳通知只给结果，不向未验证的投稿邮箱泄露草稿标识与后台编辑路径（HALO-105）
        return submitterEmails(submission).flatMap(emails ->
            emitTo(emails, SUBMISSION_ACCEPTED_REASON, subject, attributes));
    }

    private Mono<Void> publishDone(Submission submission) {
        var spec = submission.getSpec();
        var subject = subjectOf(submission, "投稿结果通知：稿件已收纳");
        var attributes = new HashMap<String, Object>();
        attributes.put("title", spec == null ? "" : nullToEmpty(spec.getTitle()));
        attributes.put("postName", spec == null ? "" : nullToEmpty(spec.getPostName()));
        return submitterEmails(submission).flatMap(emails ->
            emitTo(emails, SUBMISSION_DONE_REASON, subject, attributes));
    }

    /**
     * 投稿人收件人：取其填写的邮箱；不是邮箱（微信 / QQ / 手机）或留空时退回收稿邮箱，
     * 避免通知彻底丢失。后台关掉「通知投稿人」时返回空流。
     */
    private Mono<List<String>> submitterEmails(Submission submission) {
        var spec = submission.getSpec();
        var contact = spec == null ? null : spec.getContact();
        return notifySubmitterEnabled()
            .flatMap(enabled -> {
                if (!Boolean.TRUE.equals(enabled)) {
                    return Mono.<List<String>>just(List.of());
                }
                if (isEmail(contact)) {
                    return Mono.<List<String>>just(List.of(contact.trim()));
                }
                return staffEmails();
            });
    }

    /**
     * 逐个收件人「先订阅、再 emit」，一人一条 Reason。
     *
     * <p>订阅表达式用本插件自己的 {@code receiptEmail} 属性匹配，而不是拿投稿人填的
     * {@code contact} 去凑——收件人是固定的，不能跟着投稿内容变。</p>
     */
    private Mono<Void> emitTo(List<String> emails, String reasonType,
        Reason.Subject subject, Map<String, Object> baseAttributes) {
        var targets = emails == null ? List.<String>of() : emails.stream()
            .filter(SubmissionMailNotifier::isEmail)
            .map(String::trim)
            .distinct()
            .toList();
        if (targets.isEmpty()) {
            return Mono.empty();
        }
        return Flux.fromIterable(targets)
            .concatMap(email -> {
                var attributes = new HashMap<>(baseAttributes);
                attributes.put(RECEIPT_EMAIL_ATTR, email);
                return subscribe(email, reasonType)
                    .then(notificationReasonEmitter.emit(reasonType, builder -> builder
                        .author(UserIdentity.anonymousWithEmail(email))
                        .subject(subject)
                        .attributes(attributes)))
                    .then();
            })
            .then();
    }

    private static Reason.Subject subjectOf(Submission submission, String title) {
        return Reason.Subject.builder()
            .apiVersion(submission.getApiVersion())
            .kind(submission.getKind())
            .name(submission.getMetadata().getName())
            .title(title)
            .build();
    }

    /**
     * 先把「这个邮箱 + 这个 reasonType」注册成订阅者，再 emit 才有收件人。
     */
    private Mono<Void> subscribe(String email, String reasonType) {
        var interestReason = new Subscription.InterestReason();
        interestReason.setReasonType(reasonType);
        interestReason.setExpression(
            "props.%s == '%s'".formatted(RECEIPT_EMAIL_ATTR, escapeExpressionValue(email)));
        var subscriber = new Subscription.Subscriber();
        subscriber.setName(UserIdentity.anonymousWithEmail(email).name());
        return notificationCenter.subscribe(subscriber, interestReason).then();
    }

    private static String escapeExpressionValue(String value) {
        return String.valueOf(value).replace("'", "''");
    }

    static boolean isEmail(String value) {
        return value != null && EMAIL_PATTERN.matcher(value.trim()).matches();
    }

    /** 逗号 / 分号 / 空白分隔的多邮箱解析，只保留合法邮箱。 */
    static List<String> parseEmails(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        return Stream.of(raw.split("[,;\\s]+"))
            .map(String::trim)
            .filter(SubmissionMailNotifier::isEmail)
            .distinct()
            .toList();
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    static String typeText(String type) {
        return switch (type == null ? "" : type) {
            case "idea" -> "想法/选题";
            case "link" -> "链接推荐";
            case "resource" -> "资源推荐";
            default -> "文章";
        };
    }
}
