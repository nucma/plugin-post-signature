# 更新日志

规则与主题仓库一致：`0.MINOR.PATCH`，**大** → 升 `MINOR` 归零 `PATCH`，**中 / 小** → 升 `PATCH`，级别写在条目标题里。

---

## [0.0.7] - 2026-11-11

*影响面：投稿相关邮件通知全链路修复与补全。数据表结构不变，投稿/划线/署名接口契约不变；新增 2 个 ReasonType 与 2 封模板、2 个后台动作端点、1 个设置项。*

### 修复（严重）

- **投稿通知全哑（根因）**：0.0.6 重写通知器时丢掉了「先 `notificationCenter.subscribe(...)` 再 `emit(...)`」这一步，只 emit 不订阅 ⇒ Reason 建出来没有任何收件人，被通知中心无视并回收。新投稿、驳回、采纳三条链路因此全部不发信。现恢复「逐个收件人先订阅再 emit」。
- **后台「投稿」设置从未生效（根因）**：插件 ConfigMap 的 `submission` 值写成了 YAML 块，而 Halo 2.27 的 `DefaultReactiveSettingFetcher` 走 Jackson 解析、只认 **JSON**，解析失败被 `onErrorReturn` 静默吞掉 ⇒ 收稿邮箱/通知开关读到的永远是默认值。现改为 JSON，并对读取失败补 `WARN` 日志（不再无声回落）。
- **多收件人写到同一条 Reason 里会丢信**：订阅表达式按 `props.receiptEmail` 匹配，一条 Reason 只能带一个收件邮箱。现改为「一人一条 Reason」，逐个订阅。

### 新增（中）

- **管理员抄送**：新投稿通知由「只发收稿邮箱」改为「收稿邮箱 + 管理员抄送邮箱」，新增设置项 `adminEmail`（默认 `admin@nucma.cn`，支持逗号分隔多个）；两个字段任一为空都回退默认值，保证一定有人收到。
- **投稿回执**：投稿人填的是邮箱时，提交成功后立即回信「投稿已收到」（新增 `submission-received` ReasonType + 模板），受「通知投稿人」开关控制；联系方式填微信/QQ/手机则自动跳过。
- **收纳通知**：新增 `POST /submissions/{name}/done`（标记已处理并邮件通知投稿人，新增 `submission-done` ReasonType + 模板）与 `POST /submissions/{name}/pending`（恢复待处理，不发信）。后台「标记已处理/恢复为待处理」由直接 PUT 扩展资源改为调用这两个端点——PUT 改字段不触发任何服务端副作用，这也是「收纳不发信」的直接原因。
- **MCP 同源**：`reject_submission` / `accept_submission` 工具补上邮件通知，与后台按钮行为一致。

---

## [0.0.6] - 2026-11-09

*影响面：投稿类型扩展与文章关联、采纳审核机制（自动建稿）、MCP 服务接入、审查整改。既有划线/署名契约不变；投稿接口新增 type/url 字段（向后兼容，缺省按 article 处理）。*

### 新增（中）

- **投稿类型**：`spec.type` 支持 `article`（文章）/ `idea`（想法）/ `link`（链接）/ `resource`（资源）四类，新增 `spec.url` 字段（link/resource 必填、必须 http(s)，长度上限 500）；后台详情弹窗展示类型与链接。
- **采纳并生成草稿**：`POST /submissions/{name}/accept`（需 manage 权限）——校验 PENDING 状态 → 创建 Halo 文章（草稿、`sub-` 前缀 slug、署名注解 `nucma.cn/author` 与来源注解 `nucma.cn/from-submission`）→ 创建 base Snapshot（html 全文）→ 关联 post 与快照 → 状态置 APPROVED 并回填 `spec.postName`；纯文本正文按空行分段转义后包 `<p>` 入稿。重复采纳、非 PENDING 状态一律拒绝。
- **采纳通知**：投稿被采纳时邮件通知投稿者（新增 `submission-accepted` ReasonType 与模板），受「通知投稿者」开关统一控制。
- **插件设置**：新增 Setting/ConfigMap（`submission` 组：收稿邮箱、通知投稿者开关），收稿邮箱改为动态读取（原编译期常量）。
- **MCP 服务接入**：注册 4 个 MCP 工具——`list_submissions`（摘要列表，不含正文）/ `get_submission`（全文）/ `reject_submission` / `accept_submission`，经 `console.api.mcp.halo.run/v1alpha1/tools` 目录暴露为 `PluginPostSignature__*`，权限绑定既有 role-template；依赖 `mcp-server?: ">=1.3.0 & <2.0.0"`，未装 MCP 插件时自动降级不注册。
- **后台列表增强**：筛选与描述支持已采纳/草稿前缀，详情弹窗展示关联文章。

### 修复（安全，审查整改）

- **限流 IP 口径统一**（高）：公开提交的限流键由直连 IP 改为 `ClientIpUtils`（可信代理 + X-Forwarded-For 右值口径，与 members/link 两仓一致），修复反代场景全站共享限流桶的问题；`HighlightsEndpoint` 同步切换。
- **驳回守卫**（中）：驳回接口加状态守卫（仅 PENDING 可驳）+ 驳回理由长度上限 500。
- **限流器注册表泄漏**（高）：按 IP 注册的限流器无限增长，现加闲置清理（超过 500 条才触发、回收闲置 10 分钟以上的条目）。

### 修复（功能）

- **采纳链返回值修正**：`linkPostToSnapshot` 后返回文章名（原误返回快照名，导致 `postName` 回填错误、前端打开草稿 404）。QA 端到端 20 断言（类型校验/采纳链/驳回守卫/限流窗口）+ MCP 目录与 tools/call 实测全绿。

### 修复（小）

- **划线 find-or-create 幂等**（并发分裂）：并发首签同一 `postName + text` 时原用随机 name 各自 create 成功，划线记录被静默分裂计数。现新建改用由 `postName + '\0' + text` 派生的确定性 name（`hl-` + SHA-256 前 40 位 hex，且不设 `generateName`，避免 Halo 冲突时换随机名重试再造重复），create 撞唯一性冲突（`DataIntegrityViolationException`）后重查索引复用对方已建记录，不再重复创建；不引入任何锁。
- **划线 cancel 竞态守卫**：过期 cancel（sign 已不在最新记录中）明确返回 400「该划线标识不存在或已取消」，不再静默 no-op 后继续删除；清空后的记录删除改为「删除前重取最新状态、仅当 signers 仍为空才删」，修复并发 submit 刚写入的签名被旧快照无条件 delete 覆盖的竞态。验证：`gradlew cleanTest test` 全绿（新增 6 个并发正确性单测）。

---

## [0.0.5] - 2026-11-09

*影响面：新增投稿系统（Submission）全链路；公开端点安全收口。既有划线/署名契约不变。*

### 新增（中）

- **投稿系统**：`Submission` 实体（CRD `signature.plugin.halo.run/v1alpha1`，状态 `PENDING` / `ACCEPTED` / `REJECTED`），投稿者匿名提交标题/作者名/邮箱/正文等 8 字段，后台「投稿管理」列表可审阅、验收、驳回；验收后自动创建文章草稿，驳回发邮件通知投稿者，验收/驳回均记录操作时间。
- **邮件通知**：投稿收到、驳回两种邮件模板（复用站内邮件发送器），邮箱去重防重复骚扰。
- **防刷**：公开提交限流（单 IP 3 次/分，复用 resilience4j 双层限流模式）+ 邮箱去重 + 字段格式与长度校验。
- **后台管理端点**：`SubmissionAdminEndpoint` 承载 CRD 域管理动作（验收 / 驳回），需要对应角色权限。

### 修复（安全）

- **公开端点收口**（坑 114）：公开路由只保留匿名必需的 `POST createSubmission`；删除原公开可达的 `GET listSubmissions`（匿名可读全部投稿含邮箱）与 `POST rejectSubmission`（匿名可驳回），驳回动作移入管理端点并挂角色模板。已实测：匿名 POST `/submissions` 200、匿名 GET 404、匿名 reject 302 拒绝。

### 说明

- 主题侧配合 `theme-nucma` 0.0.27 的投稿页与页头 CTA（`/submit` 路由由本插件 SubmissionController 注册，主题只渲染壳）。

---

## [0.0.4] - 2026-11-08

*影响面：公开划线写接口的防滥用与并发正确性。均为审查报告（2026-11-08）整改。*

### 修复（小）

- **公开写接口限流**：`submit` / `cancel` 匿名 POST 加双层限流——单 IP 10 次/分、全局 60 次/分（resilience4j，与 plugin-link-submit-next 同模式），超限回 429；限流器注册表随插件停止时释放（`@PreDestroy`）。
- **并发提交互踢**：同一条划线并发署名时乐观锁冲突自动重取重试（最多 3 次），不再回 500。
- **存储查询走索引**：按文章查划线从谓词全表扫描改为 `ListOptions` + 已注册索引（postName），文章多时不再线性变慢。

---

## [0.0.3] - 2026-11-08

*影响面：新增「全网划线」后端能力（Highlight 扩展 + 公开 API）。署名功能不变。*

### 新增（中）

- **Highlight 扩展定义**：`Highlight.java` 定义 CRD `signature.plugin.halo.run/v1alpha1`，spec 含 `postName` / `text` / `start` / `end` / `signers` / `createdAt`。同一条 `text` 按 `postName + text` 全局合并计数，`signers` 保存匿名标识去重，数量即 `signers.size()`；`start` / `end` 只用于前端渲染定位，不参与合并键。
- **全网划线公开 API**：`HighlightsEndpoint.java` 实现 `CustomEndpoint`，暴露三个匿名接口：
  - `GET  /plugins/PluginPostSignature/highlights?postName=X` —— 查询某篇全部划线；
  - `POST /plugins/PluginPostSignature/highlights` —— 提交划线（相同文本合并计数）；
  - `POST /plugins/PluginPostSignature/highlights/cancel` —— 取消自己那份计数（减到 0 删记录）。
  - 写接口匿名，做输入边界防御：文本 ≤ 4000、sign ≤ 64、postName ≤ 200、偏移量非负且 end > start、单条计数 ≤ 50000。
- **匿名访问授权**：`extensions/roleTemplate.yaml` 新增 `role-template-post-signature-anonymous`，聚合到 anonymous，游客可读可写划线接口。
- **署名弹窗文案**：`BylineDialog.vue` 补充划线能力相关提示。

### 说明

- `build.gradle` 补 `io.freefair.lombok` 插件（此前纯前端空壳插件无此依赖，`Highlight` / `HighlightsEndpoint` 的 Lombok 注解需要）。
- `./gradlew test` 全绿。
- 主题侧配合 `theme-nucma` 0.0.16 的划线后端化（`highlight.js` 改走本 API）。

---

## [0.0.2] - 2026-11-06

*初始可安装版本：文章列表自定义署名。*

- 文章列表行尾「设置署名」，写入文章元数据 `nucma.cn/author`，不绑定注册用户。
- 留空保存即清除该篇自定义署名，回到主题默认署名。
