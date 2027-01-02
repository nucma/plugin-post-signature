import { axiosInstance } from "@halo-dev/api-client";
import { onMounted, ref, type Ref } from "vue";

const UI_PERMISSIONS_ANNOTATION = "rbac.authorization.halo.run/ui-permissions";

interface CurrentUserResponse {
  roles?: Array<{
    metadata?: { name?: string; annotations?: Record<string, string> };
  }>;
}

let cached: Promise<Set<string> | null> | null = null;
// 共享单例响应式状态：列表与详情弹窗的权限横幅始终保持同步（HALO-231）
const sharedPermissions = ref<Set<string> | null>(null);
const sharedError = ref(false);

function loadPermissions(force = false): Promise<Set<string> | null> {
  // reload() 强制清空缓存，使会话内角色变更即时生效（HALO-231）
  if (!cached || force) {
    cached = axiosInstance
      .get<CurrentUserResponse>("/apis/api.console.halo.run/v1alpha1/users/-")
      .then(({ data }) => {
        const roles = data?.roles;
        // 接口成功但无角色 = 真无角色，返回空集不报错；
        // 只有请求失败才返回 null 触发错误横幅与重试入口（HALO-231）
        const granted = new Set<string>();
        for (const role of roles || []) {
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
  function load(force = false) {
    sharedError.value = false;
    loadPermissions(force).then((granted) => {
      if (granted === null) {
        sharedError.value = true;
      }
      sharedPermissions.value = granted;
    });
  }

  onMounted(() => load(false));

  function can(permission: string) {
    if (!sharedPermissions.value) {
      return false;
    }
    return sharedPermissions.value.has("*") || sharedPermissions.value.has(permission);
  }

  return { permissions: sharedPermissions, error: sharedError, can, reload: () => load(true) };
}
