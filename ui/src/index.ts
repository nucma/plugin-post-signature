import { definePlugin } from "@halo-dev/ui-shared";
import { VDropdownItem } from "@halo-dev/components";
import type { ListedPost } from "@halo-dev/api-client";
import type { OperationItem } from "@halo-dev/ui-shared";
import { createApp, markRaw } from "vue";
import BylineDialog from "./components/BylineDialog.vue";
import SubmissionSendIcon from "./components/SubmissionSendIcon";

/**
 * 在文章列表的操作菜单里打开「设置署名」弹窗。
 *
 * 控制台没有对外开放「文章设置弹窗」的字段扩展点，所以入口放在列表操作菜单里，
 * 效果一样：每篇文章单独填文字，写进 nucma.cn/author。
 */
function openBylineDialog(post: ListedPost) {
  try {
    const mountEl = document.createElement("div");
    document.body.appendChild(mountEl);

    const app = createApp(BylineDialog, {
      post,
      onClose: () => {
        app.unmount();
        mountEl.remove();
      },
    });

    app.mount(mountEl);
  } catch (error) {
    console.error("[post-signature] 打开署名弹窗失败", error);
  }
}

export default definePlugin({
  routes: [
    {
      parentName: "Root",
      route: {
        path: "/submissions",
        name: "Submissions",
        component: () => import("./views/SubmissionList.vue"),
        meta: {
          permissions: ["plugin:signature:submission:view"],
          title: "投稿管理",
          menu: {
            name: "投稿管理",
            group: "content",
            icon: markRaw(SubmissionSendIcon),
            priority: 32,
            mobile: true,
          },
        },
      },
    },
  ],
  extensionPoints: {
    "post:list-item:operation:create": (): OperationItem<ListedPost>[] => {
      return [
        {
          priority: 21,
          component: markRaw(VDropdownItem),
          label: "设置署名",
          permissions: ["post:edit"],
          action: (post?: ListedPost) => {
            if (post) {
              openBylineDialog(post);
            }
          },
        },
      ];
    },
  },
});
