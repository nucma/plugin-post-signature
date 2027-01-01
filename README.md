# plugin-post-signature

Halo 插件：**文章自定义署名与投稿**（署名不绑定注册用户，访客可在线投稿并邮件通知）+ **全网划线**（跨设备共享正文划线）。后台侧栏「投稿」使用信封发送图标，插件管理页使用专属 logo。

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

## 能力三：投稿（0.0.6 起，0.0.7 完善通知，0.0.9 加邮件快捷审核）

访客在主题的 `/submit` 页提交稿件，后台「**投稿**」菜单里审阅——采纳自动建文章草稿、驳回写明理由，两种结果都能邮件通知投稿人。

| 类型 | 说明 |
| --- | --- |
| `article` | 文章投稿，正文必填 |
| `idea` | 想法 / 选题 |
| `link` / `resource` | 链接 / 资源推荐，必须带 `http(s)://` 链接 |

通知链路要点：先 `subscribe` 再 `emit`（Halo 通知中心按订阅关系投递，只 emit 会被丢弃），收件人用内部属性 `props.receiptEmail` 匹配；投递为 fire-and-forget + 10 秒超时，SMTP 抖动不影响入库。收稿邮箱在「投稿」设置组里配；历史硬编码默认值 `support@nucma.cn` / `admin@nucma.cn` 已剔除并一次性迁移，未配置时 fail-closed 不外发。

### 邮件免登录审核（0.0.9，默认关闭）

打开「投稿」设置组的 **邮件免登录审核**（`mailQuickReview`）后，新投稿通知邮件里会多出「采纳这篇投稿 / 驳回」两个按钮，点开不用登录 Halo 就能处理。有效期由 **审核链接有效期（小时）**（`mailQuickReviewTtlHours`）控制，默认 168（7 天），上限 720（30 天）。

流程是**两段式**，不是点一下就直接生效：

1. 点按钮 → `GET /plugins/PluginPostSignature/review?name=<投稿>&token=<令牌>&action=<accept|reject>` → 只渲染确认页，展示标题、署名、联系方式、类型、链接、提交时间与正文摘录（600 字）。
2. 在确认页点「确认采纳 / 确认驳回」→ `POST` 同一路径 → 这时才真正执行。

为什么要拆两段：Outlook、企业邮件网关、Defender 之类会在收信时**预取邮件里每一个链接**。如果 GET 带副作用，稿子会在邮件刚到时就被自动采纳。**GET 全程只读，一个 `client.update` 都没有**，单测里用 `verify(client, never()).update(any())` 钉住这条。

安全设计：

- **令牌不进设置项也不进 ConfigMap**：随机 32 字节存成投稿自身的 annotation `nucma.cn/review-token`，另有 `-exp`。不引入 HMAC 密钥——密钥要么落进 Setting（管理员可见），要么落进 ConfigMap（有乐观锁竞态）。
- **比对常量时间**：`MessageDigest.isEqual`，不写 `equals`。
- **一次有效**：成功后抹掉令牌，且只允许 `PENDING` 状态执行。双保险——即使抹注解失败，重复提交也会因状态不符被拒。
- **留痕**：`nucma.cn/reviewed-by`（「邮件快捷审核」）/ `-at` / `-from`（来源 IP），后台能看出这篇是从邮件点的。
- **响应头**：`no-store` / `Referrer-Policy: no-referrer`（令牌在 query 里，防漏进第三方日志）/ `X-Robots-Tag: noindex, nofollow, noarchive` / `nosniff`。
- **过期与重发**：链接过期后失效，需回后台处理或重新发信；重新发信会覆盖旧令牌，旧链接自动作废。

**这个开关默认关闭是刻意的**：邮件被转发就等于把审核权转出去。确认收稿邮箱只有编辑部自己在用时再打开。关闭时邮件内容与 0.0.8 一字不差，不生成任何令牌。

## 能力四：MCP 工具

装了 Halo MCP Server（`>=1.3.0 & <2.0.0`）后注册 7 个工具，运行态名为 `PluginPostSignature__*`：`list_submissions`（摘要列表，不含正文）、`get_submission`（全文）、`accept_submission`（采纳并建草稿）、`reject_submission`（驳回并附理由）、`mark_submission_done`（标记已处理并通知投稿人；已是已处理则幂等，已驳回则拒绝）、`restore_submission_pending`（恢复待处理，**不发通知**）、`send_test_mail`（发测试邮件，返回实际收件人——**派发成功不等于送达**，收不到请查 SMTP 与日志里的 `MailConnectException`）。审核类工具绑定既有 role-template 的 manage 权限；未装 MCP Server 时相关类不加载，插件功能不受影响。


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
- 投稿公开 API `src/main/java/run/halo/signature/SubmissionPublicEndpoint.java`；审核动作 `SubmissionAdminEndpoint.java`。
- 邮件免登录审核（0.0.9）：`ReviewTokens.java`（令牌签发 / 校验 / 消费，存投稿 annotations）、`ReviewPages.java`（HTML 确认页 / 结果页，五字符转义）、`SubmissionReviewEndpoint.java`（GET 只读渲染 / POST 才执行）。
- 通知器 `src/main/java/run/halo/signature/SubmissionMailNotifier.java`：`quickReviewAttributes()` 在发信前签发令牌并拼 `reviewUrl` / `acceptUrl` / `rejectUrl` / `reviewTtlHours`。
- 匿名授权 `src/main/resources/extensions/roleTemplate.yaml`。审核端点的安全边界不在 RBAC 上，而在「令牌 + GET 无副作用 + 一次性闸门」。
- `src/main/resources/plugin.yaml` 声明插件名与版本。
- 控制台扩展：`ui/src/index.ts` 注册 `post:list-item:operation:create`，给文章列表每行加「设置署名」操作项；
  `ui/src/components/BylineDialog.vue` 是弹窗（输入框 `#byline-input`），保存时写注解、留空则删注解。
  依赖 `@halo-dev/api-client` 的 `coreApiClient` 与 `@halo-dev/ui-shared` 的 `OperationItem`。
- `ui/rsbuild.config.mjs` 打包产物进 `src/main/resources/ui/`：`main.*.js` / `style.*.css` / `ui-plugin.json`（Halo 2.27+ 推荐目录，排除旧 `console/**`）。

## 开发

```bash
cd ui && pnpm install && pnpm build     # 控制台前端，产物进 src/main/resources/ui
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
- `Metadata.getUid()` 不存在（接口是 `MetadataOperator`）。判断实体「是否已落库」用 `getVersion() == null`——Halo 写入时置 1，测试里手搓的合成实体为 null。
- `settings.yaml` 里字段的 `help` 必须写成**单行**。换行后续行会被当成字符串拼接，得到一个带换行的怪值甚至直接解析失败。
- 邮件里的 GET 链接绝不能有副作用。Outlook / 企业邮件网关 / Defender 会预取每个链接，带写操作的 GET 等于「稿子刚投就被采纳」。
- Thymeleaf 行内表达式（`[(${...})]`）里做**两段以上**字符串拼接会整行原样输出，不报错、只在真收到信时才发现。纯文本邮件体里不要拼字符串，整句在后端拼好再当属性传进去。

## 版本

`0.MINOR.PATCH`，tag 与版本号一致、不加 `v`。当前 `0.0.24`（Halo `>=2.27.0`；`@halo-dev/ui-plugin-bundler-kit` 仅对简单 `>=x.y.z` 生成 ESM `ui-plugin.json`，故暂不加版本上界）。

**兼容说明**：`0.0.22` 起审核令牌改为哈希存储，旧版明文审核链接失效，需重新发送审核邮件；划线列表不传 `page/size` 时保持旧数组响应，传分页参数时返回 `{items,total,page,size,hasMore}` 并附 `X-Highlight-Total` / `X-Highlight-HasMore` 响应头。
