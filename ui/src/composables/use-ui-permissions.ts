import { axiosInstance } from "@halo-dev/api-client";
import { onMounted, ref, type Ref } from "vue";

const UI_PERMISSIONS_ANNOTATION = "rbac.authorization.halo.run/ui-permissions";

interface CurrentUserResponse {
  roles?: Array<{
    metadata?: { name?: string; annotations?: Record<string, string> };
  }>;
}

let cached: Promise<Set<string> | null> | null = null;

function loadPermissions(): Promise<Set<string> | null> {
  if (!cached) {
    cached = axiosInstance
      .get<CurrentUserResponse>("/apis/api.console.halo.run/v1alpha1/users/-")
      .then(({ data }) => {
        const roles = data?.roles;
        if (!roles) {
          // roles 缺失不缓存空结果，保证重试能重新拉取（HALO-231）
          cached = null;
          return null;
        }
        const granted = new Set<string>();
        for (const role of roles) {
          const raw = role.metadata?.annotations?.[UI_PERMISSIONS_ANNOTATION];
          if (!raw) {
            continue;
          }
          try {
            const parsed = JSON.parse(raw);
            if (Array.isArray(parsed)) {
              parsed.forEach((item) => granted.add(String(item)));
            }
          } catch {
            // 注解写坏不该让控制台白屏，忽略这条角色即可。
          }
        }
        return granted;
      })
      .catch(() => {
        cached = null;
        return null;
      });
  }
  return cached;
}

/**
 * 读取当前账号的 UI 权限（角色注解里的 `ui-permissions`），用于按权限显隐管理按钮。
 *
 * 读取失败或未完成时 `can()` 返回 false（后端已强制校验，前端只负责隐藏不可用操作）。
 */
export function useUiPermissions(): {
  permissions: Ref<Set<string> | null>;
  error: Ref<boolean>;
  can: (permission: string) => boolean;
  reload: () => void;
} {
  const permissions = ref<Set<string> | null>(null);
  const error = ref(false);

  function load() {
    error.value = false;
    loadPermissions().then((granted) => {
      if (granted === null) {
        error.value = true;
      }
      permissions.value = granted;
    });
  }

  onMounted(load);

  function can(permission: string) {
    if (!permissions.value) {
      return false;
    }
    return permissions.value.has("*") || permissions.value.has(permission);
  }

  return { permissions, error, can, reload: load };
}
