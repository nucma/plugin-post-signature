# plugin-post-signature

Halo 插件：**文章自定义署名与投稿**（署名不绑定注册用户，访客可在线投稿并邮件通知）+ **全网划线**（跨设备共享正文划线）。

## 能力一：文章自定义署名

在文章列表里给每篇文章设置自定义署名，不绑定注册用户。

Halo 的「作者」字段（`spec.owner`）只能选注册用户。想让每篇文章署名不同、又不想为每个作者建账号时，
可以在文章元数据里写 `nucma.cn/author`，但入口藏在「文章设置 → 元数据 → 查看更多 → 添加」里，每篇都要重复填键值对。

这个插件把入口搬到文章列表：点行尾「…」→「设置署名」→ 填文字 → 保存。

## 能力二：全网划线（0.0.3 起）

提供匿名公开 API，让主题把读者在正文里划的句子持久化到后端，不同浏览器 / 设备都能看到别人划过的句子（相同文本合并计数）。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/plugins/PluginPostSignature/highlights?postName=X` | 查询某篇全部划线 |
| POST | `/plugins/PluginPostSignature/highlights` | 提交划线（`{postName, text, start, end, sign}`，相同 text 合并计数） |
| POST | `/plugins/PluginPostSignature/highlights/cancel` | 取消自己那份（`{name, sign}`，计数减到 0 删记录） |

数据存为 Highlight 扩展（`signature.plugin.halo.run/v1alpha1`），写接口匿名但有输入边界防御（文本 ≤ 4000 等）。

历史遗留的「同 `postName + text` 被写成多条记录」会在插件启动时由 `HighlightSplitCleaner` 按确定性 name 合并为一条（signers 取并集），重复执行不产生写入。

## 能力三：投稿（0.0.6 起，0.0.7 完善通知）

访客在主题的 `/submit` 页提交稿件，后台「**投稿**」菜单里审阅——采纳自动建文章草稿、驳回写明理由，两种结果都能邮件通知投稿人。

| 类型 | 说明 |
| --- | --- |
| `article` | 文章投稿，正文必填 |
| `idea` | 想法 / 选题 |
| `link` / `resource` | 链接 / 资源推荐，必须带 `http(s)://` 链接 |

通知链路要点：先 `subscribe` 再 `emit`（Halo 通知中心按订阅关系投递，只 emit 会被丢弃），收件人用内部属性 `props.receiptEmail` 匹配；投递为 fire-and-forget + 10 秒超时，SMTP 抖动不影响入库。收稿邮箱在「投稿」设置组里配，缺省 `support@nucma.cn`。

## 能力四：MCP 工具

装了 Halo MCP Server（`>=1.3.0 & <2.0.0`）后注册 5 个工具，运行态名为 `PluginPostSignature__*`：`list_submissions`（摘要列表，不含正文）、`get_submission`（全文）、`accept_submission`（采纳并建草稿）、`reject_submission`（驳回并附理由）、`send_test_mail`（发测试邮件，返回实际收件人——**派发成功不等于送达**，收不到请查 SMTP 与日志里的 `MailConnectException`）。审核类工具绑定既有 role-template 的 manage 权限；未装 MCP Server 时相关类不加载，插件功能不受影响。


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

- 署名入口 `src/main/java/run/halo/signature/PostSignaturePlugin.java`：注册 Highlight 扩展 + 索引。
- 划线 CRD `src/main/java/run/halo/signature/Highlight.java`（`signature.plugin.halo.run/v1alpha1`）。
- 划线公开 API `src/main/java/run/halo/signature/HighlightsEndpoint.java`（`CustomEndpoint`）。
- 匿名授权 `src/main/resources/extensions/roleTemplate.yaml`。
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

`0.MINOR.PATCH`，tag 与版本号一致、不加 `v`。当前 `0.0.7`。
