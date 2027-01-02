package run.halo.signature;

import java.util.Set;

/**
 * 投稿权限角色名统一口径（HALO-091/102/255/259/265/306/342/343）。
 *
 * <p>Halo 2.27 内置超级管理员角色名是 {@code super-role}（见官方 RBAC 文档
 * AuthorityUtils.SUPER_ROLE_NAME），内置管理员角色名是 {@code admin}；
 * 角色模板通过 {@code rbac.authorization.halo.run/aggregate-to-admin: "true"}
 * 聚合进 {@code admin} 角色，因此持有 {@code admin} 的用户自动获得
 * {@code role-template-signature-submission-view} 与
 * {@code role-template-signature-submission-manage} 两套模板权限。
 * 不存在名为 {@code role-template-super-admin} / {@code role-template-admin} 的可绑定角色，
 * 旧版 AcceptService 使用那两个模板名会导致仅持有 super-role 的站长无法采纳投稿。</p>
 *
 * <p>三处（View / MCP / AcceptService）必须共用本常量，避免口径漂移。</p>
 */
final class SubmissionRoles {

    /** 投稿查看角色模板（与 roleTemplate.yaml 一致）。 */
    static final String VIEW_ROLE = "role-template-signature-submission-view";

    /** 投稿管理角色模板（与 roleTemplate.yaml 一致）。 */
    static final String MANAGE_ROLE = "role-template-signature-submission-manage";

    /** Halo 内置超级管理员角色名。 */
    static final String SUPER_ROLE = "super-role";

    /** Halo 内置管理员角色名，聚合了 view/manage 两套模板权限。 */
    static final String ADMIN_ROLE = "admin";

    /** 可查看投稿（脱敏或完整联系方式）的角色集合。 */
    static final Set<String> VIEW_ACCESS_ROLES =
        Set.of(VIEW_ROLE, MANAGE_ROLE, SUPER_ROLE, ADMIN_ROLE);

    /** 可管理投稿（含完整联系方式与写操作）的角色集合。 */
    static final Set<String> MANAGE_ACCESS_ROLES =
        Set.of(MANAGE_ROLE, SUPER_ROLE, ADMIN_ROLE);

    private SubmissionRoles() {
    }
}
