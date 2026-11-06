# plugin-post-signature

Halo 控制台插件：在文章列表里给每篇文章设置自定义署名，不绑定注册用户。

## 它解决什么

Halo 的「作者」字段（`spec.owner`）只能选注册用户。想让每篇文章署名不同、又不想为每个作者建账号时，
可以在文章元数据里写 `nucma.cn/author`，但入口藏在「文章设置 → 元数据 → 查看更多 → 添加」里，每篇都要重复填键值对。

这个插件把入口搬到文章列表：点行尾「…」→「设置署名」→ 填文字 → 保存。

## 使用

1. 后台 → 文章，点任一篇文章行尾的「…」
2. 选「设置署名」
3. 填作者文字（如「联盟编辑部」「校园观察员」），最多 40 字，保存
4. 留空保存 = 清除该篇的自定义署名，回到主题设置里的默认署名

写入的是文章元数据 `nucma.cn/author`，只影响这一篇。

## 主题侧约定

主题需要按下面的优先级渲染署名，插件写入的值才会显示：

1. `post.metadata.annotations['nucma.cn/author']`
2. 主题设置「文章署名文字」（`sidebar.author_text`）
3. 注册作者 `post.owner.displayName`

`theme-nucma` 的文章页、首页卡片、归档卡片、分享图与 SEO（`meta author`、`article:author`、JSON-LD `Person`）都已按这个顺序读取。

## 结构

- 后端只有入口 `src/main/java/run/halo/signature/PostSignaturePlugin.java`，无数据表、无自定义 API。
- `src/main/resources/plugin.yaml` 声明插件名与版本。
- 控制台扩展：`ui/src/index.ts` 注册 `post:list-item:operation:create`，给文章列表每行加「设置署名」操作项；
  `ui/src/components/BylineDialog.vue` 是弹窗（输入框 `#byline-input`），保存时写注解、留空则删注解。
  依赖 `@halo-dev/api-client` 的 `coreApiClient` 与 `@halo-dev/ui-shared` 的 `OperationItem`。
- `ui/rsbuild.config.mjs` 打包产物进 `src/main/resources/console/`：`main.*.js` / `style.*.css` / `ui-plugin.json`。

## 开发

```bash
cd ui && pnpm install && pnpm build     # 控制台前端，产物进 src/main/resources/console
./gradlew build -x test --no-daemon     # 打包 jar：build/libs/plugin-post-signature-<version>.jar
```

- 需要 JDK 21、Node ≥ 22、pnpm 10；Halo ≥ 2.27.1。
- 无 TTY 环境（CI / 脚本）跑 gradle 前先 `export CI=true`。
- 装到本地 Halo：`POST /apis/api.console.halo.run/v1alpha1/plugins/install`（multipart，字段名 `file`），
  之后 `PUT /apis/api.console.halo.run/v1alpha1/plugins/PluginPostSignature/plugin-state`，body `{"enable":true,"async":false}`。
- 同版本号无法覆盖正在运行的 jar，迭代时先删插件资源（`DELETE /apis/plugin.halo.run/v1alpha1/plugins/PluginPostSignature`）再装；
  `/upgrade` 接口会拒绝同版本，升级必须递增版本号。

## 已知坑

- `v-model:visible` 对 Halo 的 `Dialog` 组件不生效，要用 `:visible="visible"`，并在 `onMounted` 里把 `visible` 置 `true`。
- 写入后文章页、首页卡片、归档卡片与 `<meta name="author">` 应同步；清空后按三级顺序回落到主题署名文字、再回落到注册作者。

## 版本

`0.MINOR.PATCH`，tag 与版本号一致、不加 `v`。当前 `0.0.2`。
