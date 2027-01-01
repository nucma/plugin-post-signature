package run.halo.signature;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import run.halo.app.extension.Metadata;

/**
 * 快捷审核令牌的签发与校验（0.0.9）。
 *
 * <p>这里守的是整条免登录审核链路的地基：令牌能签、能验、能作废、会过期。
 * 任何一条塌掉都会变成「邮件链接变成永久后门」或「管理员点开全是链接无效」。</p>
 */
class ReviewTokensTest {

    @Test
    @DisplayName("签发后立即校验通过，且令牌是 URL 安全的定长串")
    void assignThenVerify() {
        var submission = submission("sub-1");
        var token = ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7));

        assertThat(token).hasSize(43).matches("[A-Za-z0-9_-]+");
        assertThat(ReviewTokens.verify(submission, token, Instant.now()))
            .isEqualTo(ReviewTokens.Verdict.OK);
        assertThat(submission.getMetadata().getAnnotations())
            .containsKeys(ReviewTokens.ANNO_TOKEN, ReviewTokens.ANNO_EXPIRES);
        assertThat(submission.getMetadata().getAnnotations().get(ReviewTokens.ANNO_TOKEN))
            .isNotEqualTo(token)
            .hasSize(64);
    }

    @Test
    @DisplayName("令牌对不上返回 MISMATCH，不清也不改稿件")
    void verifyMismatch() {
        var submission = submission("sub-2");
        ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7));

        assertThat(ReviewTokens.verify(submission, "forged-token", Instant.now()))
            .isEqualTo(ReviewTokens.Verdict.MISMATCH);
    }

    @Test
    @DisplayName("作废后再用同一令牌返回 MISSING——这就是「一次有效」")
    void verifyAfterClear() {
        var submission = submission("sub-3");
        var token = ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7));
        ReviewTokens.clear(submission);

        assertThat(ReviewTokens.verify(submission, token, Instant.now()))
            .isEqualTo(ReviewTokens.Verdict.MISSING);
    }

    @Test
    @DisplayName("过期后即使令牌正确也拒绝")
    void verifyExpired() {
        var submission = submission("sub-4");
        var token = ReviewTokens.assign(submission, Instant.now().minus(Duration.ofDays(8)),
            Duration.ofDays(7));

        assertThat(ReviewTokens.verify(submission, token, Instant.now()))
            .isEqualTo(ReviewTokens.Verdict.EXPIRED);
    }

    @Test
    @DisplayName("从没发过信的稿件是 MISSING，不是 MISMATCH")
    void verifyNeverSigned() {
        assertThat(ReviewTokens.verify(submission("sub-5"), "anything", Instant.now()))
            .isEqualTo(ReviewTokens.Verdict.MISSING);
        assertThat(ReviewTokens.verify(null, "anything", Instant.now()))
            .isEqualTo(ReviewTokens.Verdict.MISSING);
    }

    @Test
    @DisplayName("有效期越界一律收回默认 168 小时，不允许配成永久有效")
    void clampTtl() {
        assertThat(ReviewTokens.clampTtlHours(null)).isEqualTo(168);
        assertThat(ReviewTokens.clampTtlHours(0)).isEqualTo(168);
        assertThat(ReviewTokens.clampTtlHours(-5)).isEqualTo(168);
        assertThat(ReviewTokens.clampTtlHours(24)).isEqualTo(24);
        assertThat(ReviewTokens.clampTtlHours(99999)).isEqualTo(720);
    }

    @Test
    @DisplayName("审核痕迹写在注解上，不含令牌本身")
    void markReviewed() {
        var submission = submission("sub-6");
        ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7));
        ReviewTokens.clear(submission);
        ReviewTokens.markReviewed(submission, "accept", "203.0.113.9", Instant.now());

        assertThat(submission.getMetadata().getAnnotations())
            .containsEntry(ReviewTokens.ANNO_REVIEW_SOURCE, "203.0.113.9")
            .containsKey(ReviewTokens.ANNO_REVIEWED_AT);
        assertThat(submission.getMetadata().getAnnotations().get(ReviewTokens.ANNO_REVIEWED_BY))
            .contains("accept");
        assertThat(submission.getMetadata().getAnnotations())
            .doesNotContainKey(ReviewTokens.ANNO_TOKEN);
    }

    /** 新实体走 Halo 的 Metadata 时注解表可能为空，签令牌要能自己补上而不是 NPE。 */
    @Test
    @DisplayName("注解表为 null 时也能签发")
    void assignWhenAnnotationsNull() {
        var submission = submission("sub-7");
        submission.getMetadata().setAnnotations(null);

        var token = ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(1));

        assertThat(token).isNotBlank();
        assertThat(ReviewTokens.verify(submission, token, Instant.now()))
            .isEqualTo(ReviewTokens.Verdict.OK);
    }

    @Test
    @DisplayName("HALO-168：历史明文令牌判 LEGACY 且可清理，绝不放行旧链接")
    void legacyPlaintextTokenIsRejectedAndScrubbed() {
        var submission = submission("sub-legacy");
        var legacy = ReviewTokens.newToken(); // 43 位 base64url，与旧版明文同形态
        submission.getMetadata().setAnnotations(new java.util.HashMap<>(
            java.util.Map.of(ReviewTokens.ANNO_TOKEN, legacy,
                ReviewTokens.ANNO_EXPIRES, String.valueOf(Instant.now().plusSeconds(3600).toEpochMilli()))));

        assertThat(ReviewTokens.isLegacyPlaintext(legacy)).isTrue();
        assertThat(ReviewTokens.verify(submission, legacy, Instant.now()))
            .isEqualTo(ReviewTokens.Verdict.LEGACY);
        assertThat(ReviewTokens.scrubLegacyPlaintext(submission)).isTrue();
        assertThat(ReviewTokens.verify(submission, legacy, Instant.now()))
            .isEqualTo(ReviewTokens.Verdict.MISSING);
        assertThat(ReviewTokens.scrubLegacyPlaintext(submission)).isFalse();
    }

    @Test
    @DisplayName("HALO-168/095：任意 43 位错令牌只报 MISMATCH；开关切换纪元号递增后旧令牌永久失效")
    void arbitraryLegacyShapedTokenIsMismatchAndEpochInvalidatesOldTokens() {
        var submission = submission("sub-legacy-2");
        ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7), 1);
        assertThat(ReviewTokens.verify(submission, ReviewTokens.newToken(), Instant.now(), 1))
            .isEqualTo(ReviewTokens.Verdict.MISMATCH);
        assertThat(ReviewTokens.verify(submission, ReviewTokens.newToken(), Instant.now(), 2))
            .isEqualTo(ReviewTokens.Verdict.MISMATCH);
        var token = ReviewTokens.assign(submission, Instant.now(), Duration.ofDays(7), 2);
        assertThat(ReviewTokens.verify(submission, token, Instant.now(), 2))
            .isEqualTo(ReviewTokens.Verdict.OK);
        assertThat(ReviewTokens.verify(submission, token, Instant.now(), 3))
            .isEqualTo(ReviewTokens.Verdict.EXPIRED);
    }

    private static Submission submission(String name) {
        var metadata = new Metadata();
        metadata.setName(name);
        var spec = new Submission.SubmissionSpec();
        spec.setTitle("测试投稿");
        spec.setStatus("PENDING");
        var submission = new Submission();
        submission.setMetadata(metadata);
        submission.setSpec(spec);
        return submission;
    }
}
