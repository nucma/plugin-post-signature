package run.halo.signature;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;

import org.apache.commons.lang3.StringUtils;

/**
 * 邮件快捷审核令牌：签发、校验、消费。
 *
 * <p>注解只存令牌的 SHA-256 摘要，明文令牌仅在签发后写入邮件审核链接；
 * 即使只读角色能读取投稿实体，也拿不到可用于审核的明文令牌。
 * 服务端按 {@code name} 取稿件后计算摘要并常量时间比对——不需要长期密钥、不需要索引、
 * 天然支持「清注解即作废」。</p>
 *
 * <p>令牌是<strong>一次性的</strong>：审核动作成功后由调用方 {@link #clear(Submission)}
 * 抹掉，同一个链接再点只会得到「链接已失效」。重新发信会签发新令牌，旧链接随之失效。</p>
 *
 * @since 0.0.9
 */
final class ReviewTokens {

    /** 令牌本体。 */
    static final String ANNO_TOKEN = "nucma.cn/review-token";

    /** 到期时间（epoch millis）。 */
    static final String ANNO_EXPIRES = "nucma.cn/review-token-exp";

    /** 签发时的快捷审核配置纪元号：开关切换即递增，旧令牌永久失效（HALO-095）。 */
    static final String ANNO_EPOCH = "nucma.cn/review-token-epoch";

    /** 审核人标识，只用于追溯，不参与鉴权。 */
    static final String ANNO_REVIEWED_BY = "nucma.cn/reviewed-by";

    /** 审核时间（ISO-8601）。 */
    static final String ANNO_REVIEWED_AT = "nucma.cn/reviewed-at";

    /** 审核来源（IP），用于事后追查「这条链接被谁点过」。 */
    static final String ANNO_REVIEW_SOURCE = "nucma.cn/reviewed-from";

    /** 邮件快捷审核的固定操作者名，会写进采纳生成的文章作者位与追溯注解。 */
    static final String OPERATOR = "邮件快捷审核";

    private static final int TOKEN_BYTES = 32;

    private static final SecureRandom RANDOM = new SecureRandom();

    private ReviewTokens() {
    }

    /** 32 字节随机数，base64url 无填充（43 个字符，URL 安全，无需再转义）。 */
    static String newToken() {
        var bytes = new byte[TOKEN_BYTES];
        RANDOM.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /**
     * 给投稿签发一个新令牌（覆盖旧的），只改内存对象，落库由调用方负责。
     */
    static String assign(Submission submission, Instant now, Duration ttl) {
        return assign(submission, now, ttl, 1);
    }

    static String assign(Submission submission, Instant now, Duration ttl, int epoch) {
        var token = newToken();
        var annotations = mutableAnnotationsOf(submission);
        annotations.put(ANNO_TOKEN, hashOf(token));
        annotations.put(ANNO_EXPIRES, String.valueOf(now.plus(ttl).toEpochMilli()));
        annotations.put(ANNO_EPOCH, String.valueOf(epoch));
        return token;
    }

    /** 抹掉令牌与到期时间（一次性消费 / 主动作废）。 */
    static void clear(Submission submission) {
        var annotations = submission == null || submission.getMetadata() == null
            ? null : submission.getMetadata().getAnnotations();
        if (annotations == null) {
            return;
        }
        annotations.remove(ANNO_TOKEN);
        annotations.remove(ANNO_EXPIRES);
    }

    /** 稿件上是否仍挂着有效审核令牌注解（含历史明文）。 */
    static boolean hasToken(Submission submission) {
        var annotations = submission == null || submission.getMetadata() == null
            ? null : submission.getMetadata().getAnnotations();
        return annotations != null && StringUtils.isNotBlank(annotations.get(ANNO_TOKEN));
    }

    /**
     * 历史版本（0.0.18 及以前）把 32 字节明文令牌直接写进注解，形态是 43 位 base64url。
     * 升级为 SHA-256 摘要（64 位十六进制）后，旧邮件链接全部无法通过校验；
     * 识别这种形态只用于给出「重新发信」的明确指引，绝不放行旧令牌（HALO-168）。
     */
    static boolean isLegacyPlaintext(String value) {
        return value != null && value.length() == 43
            && value.matches("[A-Za-z0-9_-]{43}");
    }

    /** 是否为哈希后的新令牌（64 位小写十六进制）。 */
    static boolean isHashedToken(String value) {
        return value != null && value.matches("[0-9a-f]{64}");
    }

    /** 主动清理注解中残留的历史明文令牌，避免长期滞留在存储里（HALO-168）。 */
    static boolean scrubLegacyPlaintext(Submission submission) {
        var annotations = submission == null || submission.getMetadata() == null
            ? null : submission.getMetadata().getAnnotations();
        if (annotations == null) {
            return false;
        }
        boolean removed = false;
        if (isLegacyPlaintext(annotations.get(ANNO_TOKEN))) {
            annotations.remove(ANNO_TOKEN);
            annotations.remove(ANNO_EXPIRES);
            annotations.remove(ANNO_EPOCH);
            removed = true;
        }
        return removed;
    }

    /** 记下是谁、什么时候、从哪个 IP 点的这条链接。 */
    static void markReviewed(Submission submission, String action, String ip, Instant now) {
        var annotations = mutableAnnotationsOf(submission);
        annotations.put(ANNO_REVIEWED_BY,
            OPERATOR + "(" + StringUtils.defaultIfBlank(action, "?") + ")");
        annotations.put(ANNO_REVIEWED_AT, now.toString());
        if (StringUtils.isNotBlank(ip)) {
            annotations.put(ANNO_REVIEW_SOURCE, ip);
        }
    }

    /** 注解表可能是 null（新建实体未走 Halo 的 Metadata 初始化时），这里兜一层。 */
    private static java.util.Map<String, String> mutableAnnotationsOf(Submission submission) {
        var metadata = submission.getMetadata();
        var annotations = metadata.getAnnotations();
        if (annotations == null) {
            annotations = new java.util.HashMap<>();
            metadata.setAnnotations(annotations);
        }
        return annotations;
    }

    /** 校验结果。 */
    enum Verdict {
        /** 令牌有效且未过期。 */
        OK,
        /** 稿件上没有令牌——从没发过信，或已经被消费/作废。 */
        MISSING,
        /** 有令牌但对不上——篡改或旧链接。 */
        MISMATCH,
        /** 过期。 */
        EXPIRED,
        /** 旧版明文令牌链接（升级后已失效，需重新发信）。 */
        LEGACY
    }

    /**
     * 以常量时间比对令牌，再判有效期。
     *
     * <p>顺序是有意的：先比令牌再判过期，避免攻击者只靠响应差异就能区分
     * 「猜中了名字」和「猜中了令牌」。</p>
     */
    static Verdict verify(Submission submission, String presented, Instant now) {
        return verify(submission, presented, now, 1);
    }

    static Verdict verify(Submission submission, String presented, Instant now, int currentEpoch) {
        var annotations = submission == null || submission.getMetadata() == null
            ? null : submission.getMetadata().getAnnotations();
        var expected = annotations == null ? null : annotations.get(ANNO_TOKEN);
        if (StringUtils.isBlank(expected)) {
            return Verdict.MISSING;
        }
        if (isLegacyPlaintext(expected)) {
            // 存量明文令牌不作废提示以外的任何处理：哈希迁移后旧链接一律不可用。
            return Verdict.LEGACY;
        }
        if (StringUtils.isBlank(presented)
            || !constantTimeEquals(expected, hashOf(presented.trim()))) {
            // 只有注解本身仍是历史明文才报 LEGACY；任意 43 位错令牌一律 MISMATCH（HALO-168）
            return Verdict.MISMATCH;
        }
        var tokenEpoch = annotations.get(ANNO_EPOCH);
        if (StringUtils.isNotBlank(tokenEpoch)) {
            try {
                if (Integer.parseInt(tokenEpoch.trim()) != currentEpoch) {
                    return Verdict.EXPIRED;
                }
            } catch (NumberFormatException ex) {
                return Verdict.EXPIRED;
            }
        } else {
            // 无 epoch 的旧令牌一律失效（含 currentEpoch<=1 或 -1 读失败），
            // 与「-1 作废」口径统一，避免旧链接绕过纪元校验（HALO-095/268/308）
            return Verdict.EXPIRED;
        }
        var expires = annotations.get(ANNO_EXPIRES);
        if (StringUtils.isBlank(expires)) {
            return Verdict.EXPIRED;
        }
        try {
            if (now.toEpochMilli() > Long.parseLong(expires.trim())) {
                return Verdict.EXPIRED;
            }
        } catch (NumberFormatException ex) {
            return Verdict.EXPIRED;
        }
        return Verdict.OK;
    }

    private static String hashOf(String token) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                .digest(token.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception e) {
            throw new IllegalStateException("无法计算审核令牌摘要", e);
        }
    }

    private static boolean constantTimeEquals(String left, String right) {
        return MessageDigest.isEqual(
            left.getBytes(StandardCharsets.UTF_8),
            right.getBytes(StandardCharsets.UTF_8));
    }

    /** 有效期兜底：0 / 负数 / 超大值一律收回默认区间，避免误配成永久有效。 */
    static int clampTtlHours(Integer hours) {
        if (hours == null || hours <= 0) {
            return 168;
        }
        return Math.min(hours, 720);
    }
}
