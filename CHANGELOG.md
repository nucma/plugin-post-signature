# 更新日志

规则与主题仓库一致：`0.MINOR.PATCH`，**大** → 升 `MINOR` 归零 `PATCH`，**中 / 小** → 升 `PATCH`，级别写在条目标题里。

---

## 0.0.25 · 2027-01-02（第六轮总表投稿侧处置）

*影响面：角色口径、审核令牌纪元、验证码冷却与 claim、采纳租约与孤儿对账、划线渲染与取消、后台 UI 权限缓存；投稿与划线数据零迁移。*
- 【高】HALO-091/255/265/306/342/343：新增 `SubmissionRoles` 统一五身份角色，删除不存在的 `role-template-super-admin`，视图、MCP 与采纳服务共用，匿名过滤一致。HALO-341/344：孤儿对账用 `hasElement` 区分，确定性快照名撞名重试；HALO-317/092/175：迁移标记乐观锁重试与缺失持久化；HALO-349/308/095：纪元损坏 -1 且绝不签发，`ReviewTokens` 无 epoch 旧令牌一律过期；HALO-351：contact 归一化逐条容错与碰撞报告，`parseClaims` 全有或全无。
- 【中】HALO-311/350/093：订阅清理按 `metadata.name` 游标分页 + 单飞 CAS；HALO-258/316/094/163/177/229：心跳在 markApproved 前 dispose、claim 版本 fencing；HALO-346/348/315/269/098：渲染长度真实解析标签、fetch/快照异常 503；HALO-276：cancel 响应增加 `removedSign`；HALO-313/099/270：代次交接转交 `rerunRequested`；HALO-267/309/310/164/165/171：验证码冷却与 release 移入邮箱锁；HALO-228/262/312：claim 被占/繁忙 429、提交超时恢复；HALO-347/314/264/226/232：前端构建任务判定与 `verifyUiArtifact` 挂载。
- 【低】HALO-231：UI 权限 reload 强制清缓存；HALO-176：resend 签发失败不假报成功；HALO-111：低熵 sign 检测；HALO-112/205/227/257/268/271：口径与条件恢复原令牌；HALO-318：README 口径同步。
- 【残留】HALO-108：requires 上界；HALO-176：Reply-To 无实机；多身份与生命周期实机未验。
- 【验证】`./gradlew test` 99 项全绿（含新增 `ResidualR7Test` 12 项）。

## 0.0.24 · 2027-01-01（第五轮复检 · 投稿侧残留收口）

*影响面：审核令牌纪元与权限、验证码桶/冷却与 claim、采纳租约与孤儿草稿、划线限流与后台 UI；投稿与划线数据零迁移。*
- 【高】审核令牌纪元与开关状态持久化到 ConfigMap，关→开原子递增、读失败 `-1` 作废，重启不再复活旧令牌；`super-role`/`admin` 显式纳入 view/status 与 MCP 鉴权；`resend-review` 授权补进 roleTemplate，manage 重发审核邮件不再 403。
- 【中】验证码校验失败达上限只清 `codes` 保留桶与冷却戳，verify/restore/prune/淘汰统一邮箱分段锁；claim 改 8 分片 ConfigMap、release 重试 3 次、繁忙 429；订阅清理单飞且不删在途订阅；启动游标归一化历史大小写 contact、动作超时 15s < claim 租约 30s。
- 【中】采纳心跳失败改 `log.warn`、fencing 校验、claim 双校验孤儿草稿与快照对账、确定性快照名、撞名后缀上限 20；划线旧数组与分页形状统一限流与真实 `X-Highlight-Total`/`X-Highlight-Truncated`，拒绝低熵 sign；`stopped` 闩锁停启复位，`build.gradle` 按请求任务名判定前端构建。
- 【中】旧默认邮箱迁移解析失败不落标记、乐观锁重试、ConfigMap 缺失置内存标记；UI 产物目录 `resources/ui` 与 README 口径同步，任务依赖与权限缓存重试修正。
- 【小】87 个单测与构建全通过。

## 0.0.23 · 2027-01-01（第四轮复检总表 · 投稿侧按总表处置）

*影响面：投稿视图与审核权限、采纳草稿与同名文章、验证码桶与 ConfigMap CAS、投稿后台 UI；投稿与划线数据零迁移。*
- 【高】`SubmissionViewEndpoint` 端点内显式 `RoleService` 鉴权，匿名/无角色 403；管理端可见完整 `contact`，公开/只读视图打码；空值构造安全。
- 【高】`SubmissionPublicEndpoint` 验证码桶级 `AtomicInteger` 仅计目标码失败、不连坐；`tryAcquire` 有界异步重试并把发信移出锁外；冷却期保留空桶并清理发信失败空桶、限制 `MAX_CODE_BUCKETS`；ConfigMap CAS claim 实现跨实例原子声明与查重。
- 【中】`SubmissionAcceptService` 孤儿清理只删未发布/未人工编辑且指纹匹配的草稿，条件删除前重取校验 claim，撞名自动加 `-2..-20` 后缀绝不覆盖已有文章。
- 【中】`HighlightsEndpoint` GET 校验错误短路 400 不再吞成空完成，正文上界只取 release 快照且缺失 fail-closed，列表返回分页对象并兼容旧数组形状。
- 【中】`SubmissionMailNotifier` 一次性迁移存量 ConfigMap 旧默认邮箱并落标记，仅当前令牌仍为本次签发哈希才恢复，configStatus 单次快照不可被 ConfigMap 伪造；`HighlightSplitCleaner` 加 `stopped` 守卫、排队补跑与有界并发。
- 【小】`SubmissionList.vue` 修复刷新按钮把事件当 `seq` 传入，单一 watcher + 请求序号守卫、空页自动回退；UI 产物迁至 `src/main/resources/ui` 并补 `verifyUiArtifact` 任务依赖；后端 87 个单测与构建全通过。

## 0.0.22 · 2027-01-01（第三轮复检总表 · 投稿侧按总表处置）

*影响面：投稿审核令牌与权限视图、验证码与邮箱校验、划线列表分页与索引、通知模板与后台 UI；投稿与划线数据零迁移。*
- 【高】审核令牌哈希化存储，「投稿查看」角色改走脱敏视图，不再返回审核令牌/IP/原始联系方式；关闭快捷邮件审核时批量清除残留令牌，旧明文审核链接失效需重新发送。
- 【中】收稿邮箱未配置或读取失败时 fail-closed，精确剔除历史硬编码默认邮箱；采纳通知不再附带后台编辑链接；采纳并发用租约与 claim 版本防重复草稿，撞名自动生成可用后缀并清理孤儿草稿。
- 【中】公开投稿验证码全站/IP 限流、多码桶重发不作废旧码、非法邮箱当场拒绝；同邮箱查重大小写归一并串行化；划线接口校验文章已公开、偏移上界与按 `spec.start` 索引分页，列表默认兼容旧数组形状。
- 【小】UI 产物迁移至 Halo 2.11+ 推荐 `resources/ui`，构建任务解耦增加产物新鲜度门禁；暗色模式样式、筛选请求竞态与权限失败重试修正。
- 【小】后端 69 个单测全部通过。

## 0.0.21 · 2027-01-01（修复总表按总表处置收尾）

*影响面：投稿审核、划线与通知；配置与既有数据不变。*
- 【中】投稿与划线接口权限、输入校验、通知模板与前端列表状态表述对齐修复总表收尾要求。
- 【小】后端测试与静态检查全部通过。

## [0.0.20] - 2027-01-01

### 安全与稳定性修复（中）

- 采纳投稿时若目标文章名已存在则明确报错并取消本次采纳，不再覆盖或误删已发布文章；采纳失败回滚时只删除本次新建的文章与快照。
- 收稿邮箱未配置时（列表中存在空值）不再卡住通知流程；后台「发送测试邮件」未配置收稿邮箱时明确返回未配置提示。
- 公开投稿接口限流顺序调整为先扣单 IP 配额再扣全站配额，单 IP 刷量不再耗尽全站投稿额度导致所有人投不了稿。
- 新增采纳服务与通知服务单元测试；版本号 `0.0.19` → `0.0.20`。

## [0.0.19] - 2027-01-01

### 安全加固（中）

- 在线投稿新增邮箱验证码：`POST /plugins/PluginPostSignature/submissions/send-code` 发送 6 位验证码（10 分钟有效、同邮箱 60 秒冷却、一次性消费，常量时间比对），提交时必须携带 `emailCode`，未验证邮箱不能提交，防止冒充他人邮箱刷稿与邮件轰炸；主题 `0.2.59` 投稿页已配套验证码输入与倒计时。
- 投稿限流补全站维度（每分钟最多 60 篇，换 IP 无法绕过），配置不可读时在线投稿按关闭返回（fail-closed）。
- 审核令牌注解只存 SHA-256 摘要，明文仅出现在审核邮件链接中；只读角色即使能读投稿实体也拿不到可用审核令牌。
- 采纳投稿改为乐观锁抢占中间态 `APPROVING`，并发双路采纳只有一路成功，失败自动删除已建草稿/快照并回滚 `PENDING`，文章名由投稿名确定性派生防重复草稿。
- 只读角色收回投稿实体 `update` 权限，状态变更一律走动作端点触发邮件（直接 PUT 改状态/联系方式/审核令牌返回 403）。
- 收稿邮箱 / 管理员抄送邮箱留空不再回退硬编码 `support@nucma.cn` / `admin@nucma.cn`，未配置则不外发；通知模板与邮件内容做转义收敛。
- 划线接口：`start/end` 与文本长度一致性校验、偏移上限 2,000,000、文章必须存在、单篇列表分页（默认 200 / 上限 500）；存量去重改 500 条分批处理避免全量入内存；插件停用时取消启动清理任务。

## [0.0.18] - 2026-12-31

### 修复（小）

- `SubmissionPublicEndpoint` 的 `listAll` 排序参数由 `null` 改为 `Sort.unsorted()`，消除 Halo 2.28 起的排序告警；接口与配置不变。版本号 `0.0.17` → `0.0.18`。

## [0.0.17] - 2026-12-09

### 优化（小）

- `plugin.yaml` 声明 `logo: logo.svg`，插件管理页显示投稿专属图标；后台侧边栏「投稿」保持信封发送图标。

## [0.0.16] - 2026-12-09

### 优化（小）

- 合入 cqxql 投稿管理 UI：列表改为晚安后台同款连续表格，状态筛选改下拉，操作收进「更多」菜单；桌面与手机端操作一致。

## [0.0.15] - 2026-11-24

### 修复（小）

- XFF 限流绕过终版修复。生产诊断确证 Halo native 策略会 `mutate()` 请求改写 remoteAddress 为可伪造的 XFF 最左值，手写反射/`setAccessible` 均拿不到被包装的原生请求。改用 Spring 官方 `ServerHttpRequestDecorator.getNativeRequest()` 递归解包，取 Reactor Netty TCP 真实对端（127.0.0.1 nginx），只读 XFF 最右真实 IP。生产实测轮换伪造 XFF 第 11 次起稳定 429。

## [0.0.14] - 2026-11-24

### 修复（小）

- 修掉 XFF 限流绕过的真正根因：Spring 7 的 `ReactorServerHttpRequest` 是 package-private 类，public `getNativeRequest()` 从插件包反射调用抛 `IllegalAccessException` 被吞掉，回落到被 Halo native 改写的 `remoteAddress`（XFF 最左可伪造值）。反射补 `setAccessible(true)`，生产轮换伪造 XFF 复测第 12 次起稳定 429。

## [0.0.13] - 2026-11-24

### 修复（小）

- 限流 IP 解析补取 Spring Reactor 请求包装内的 Netty 原生请求，确保按 TCP 层真实对端判断代理是否可信。

## [0.0.12] - 2026-11-24

### 修复（小）

- 投稿与全网划线限流的客户端 IP 改以 TCP 层真实对端判断代理是否可信；Halo 原生转发头改写 remoteAddress 后，伪造公网 XFF 不再能绕过限流 key。

## [0.0.9] - 2026-11-12

*影响面：新增「邮件免登录审核」（默认关闭）与两个 MCP 工具；既有投稿、划线、署名数据与后台流程不受影响；接口只增不改，新增端点仅在开关打开后才会出现在邮件里。*

### 新增（中）

- **邮件免登录审核**：新投稿通知邮件里多出「采纳这篇投稿 / 驳回」两个按钮，点开无需登录即可处理。新设置组字段 `mailQuickReview`（默认 **关闭**）与 `mailQuickReviewTtlHours`（默认 168 小时，上限 720）。关闭时邮件与 0.0.8 完全一致，不生成任何令牌。
- **审核令牌**：新增 `ReviewTokens`，签发 32 字节随机令牌（base64url 无填充，43 字符），只存放在投稿自身的 annotations 上——`nucma.cn/review-token` / `-exp` / `nucma.cn/reviewed-by` / `-at` / `-from`。比对走 `MessageDigest.isEqual` 常量时间；不引入 HMAC 密钥，避免密钥落进 Setting（设置项对管理员可见）或 ConfigMap（有乐观锁）。
- **审核端点**：新增公开端点 `GET|POST /apis/api.plugin.halo.run/v1alpha1/plugins/PluginPostSignature/review`。**GET 只渲染确认页、绝不改状态**（Outlook / 企业邮件网关 / Defender 会预取邮件里每个链接，GET 有副作用就会「邮件刚到就被采纳」）；**POST 才执行**。确认页展示标题、署名、联系方式、类型、链接、提交时间、状态与 600 字正文摘录，所有访客数据统一过五字符转义。
- **一次性闸门双保险**：成功后 ① `ReviewTokens.clear()` 抹掉令牌；② 只允许 `PENDING` 状态执行——即使清注解失败，重复提交也会因状态不符被拒，不会二次采纳。已处理的稿件 GET 仍返回 200（管理员点旧邮件要看到「已处理」而不是报错页），POST 返回 409。
- **端点安全头**：`Cache-Control: no-store`、`Referrer-Policy: no-referrer`（令牌在 query 里，防漏进第三方日志）、`X-Robots-Tag: noindex, nofollow, noarchive`（防搜索引擎收录）、`X-Content-Type-Options: nosniff`；响应类型显式写 `text/html;charset=UTF-8`，否则部分邮件内置浏览器按 latin-1 渲染成乱码。
- **MCP 补两个工具**：`mark_submission_done`（标记已处理并通知投稿人，已是 `DONE` 时幂等返回，`REJECTED` 拒绝）与 `restore_submission_pending`（恢复待处理，**不发任何通知**）。工具总数 5 → 7，与后台按钮能力对齐。
- **审核留痕**：审核成功后写入 `reviewed-by`（固定「邮件快捷审核」）、`reviewed-at`（ISO 时间）、`reviewed-from`（来源 IP），后台可直接看出这篇是从邮件点的而不是后台点的。

### 说明

- **纯文本邮件里的有效期文案由后端拼好**：Thymeleaf 的行内表达式 `[(${...})]` 里做两段以上字符串拼约会**整行原样输出**（不报错，只在真收到信时才看得见 `[(${...})]`）。因此新增通知属性 `reviewTtlText`，整句在 Java 侧拼好后模板只放一个变量。**关闭开关时的邮件已实测与 0.0.8 完全一致，无任何模板残留。**
- **默认关闭是刻意的**：邮件被转发就等于把审核权转出去。设置项 help 里写明了「确认收稿邮箱只有编辑部在用再打开」。打开后链接有效期默认 7 天，过期需回后台处理或重新发信；重新发信会覆盖旧令牌，旧链接自动作废。
- **匿名角色放行**：`roleTemplate.yaml` 给 anonymous 加了 `plugins/review` 的 `get` / `create`。注释里写明真正的安全边界不在 RBAC 上，而在「令牌 + GET 无副作用 + 一次性闸门」三层。
- **测试**：新增 `ReviewTokensTest`（8 例）+ `SubmissionReviewEndpointTest`（9 例），全套 40 例全绿（0.0.8 为 19 例）。关键断言是预取场景零副作用：`verify(client, never()).update(any())` / `never()).create(any())` / 两个通知器方法 `never()`。

---

## [0.0.8] - 2026-11-12

*影响面：合入 cqxql 分支的投稿通知链路改造（管理员抄送 / 多收件人 / 投稿回执 / 收纳通知 / 后台动作端点），并新增「投稿方式」开关。既有划线、署名、投稿数据不受影响；接口只增不改。*

### 新增（中）

- **管理员抄送**：新投稿通知由「只发收稿邮箱」改为「收稿邮箱 + 管理员抄送邮箱」，新增设置项 `adminEmail`（默认 `admin@nucma.cn`）。`receiveEmail` 与 `adminEmail` 均支持英文逗号分隔多个地址，逐个去重后分别投递；任一字段为空各自回退默认值，保证一定有人收到。
- **投稿回执**：投稿人联系方式是邮箱时，提交成功后立即回信「投稿已收到」（新增 `submission-received` ReasonType + 模板），受「通知投稿人」开关控制；联系方式是微信 / QQ / 手机等非邮箱形态时自动跳过。
- **收纳通知**：新增 `POST /submissions/{name}/done`（标记已处理并通知投稿人，新增 `submission-done` ReasonType + 模板）与 `POST /submissions/{name}/pending`（恢复待处理，不发信）。后台「标记已处理 / 恢复为待处理」由直接 PUT 扩展资源改为调用这两个端点——PUT 改字段不触发服务端副作用，这正是原「收纳不发信」的直接原因。
- **后台动作端点**：新增 `SubmissionAdminEndpoint`，集中承载 `/submissions/{name}/reject|accept|done|pending` 四个动作，均带 RBAC 校验。
- **投稿方式开关**：新增 `submitByEmail` / `submitByWeb` 两个设置项（默认均开启）。关闭「网站投稿」后投稿页隐藏在线表单，且 `POST /submissions` 在参数校验前直接返回 403；关闭「邮件投稿」只影响投稿页展示，已发到收稿邮箱的稿件不受影响。
- **投稿方式查询接口**：新增公开 `GET /plugins/PluginPostSignature/submit-channels`，返回 `{"email":true,"web":true}`，供主题投稿页按开关显隐两张卡片；设置读取失败时按两者都开启返回，避免投稿页因配置异常变空白。

### 修复（严重）

- **多收件人写到同一条 Reason 里会丢信**：订阅表达式按 `props.receiptEmail` 匹配，一条 Reason 只能带一个收件邮箱。现改为「一人一条 Reason」，逐个 `subscribe` 后再 `emit`。
- **通知链路阻塞提交请求**：公开提交端点对 `notifyAsync` 只发起不等待（`subscribe` 后立即返回），SMTP 抖动不再拖慢访客；失败已在通知器内部吞掉记日志，投稿照常入库。

### 修复（小）

- **MCP 与后台同源**：`reject_submission` / `accept_submission` 补上邮件通知（状态落库后 `flatMap` 到通知器），管理员用 MCP 驳回 / 采纳时投稿人同样收到信，不再出现「点按钮发信、走 MCP 不发信」的差异。单测 3 例覆盖（驳回发信 / 非法状态不发信 / 采纳发信）。
- **保留 0.0.7 的 `editUrl`**：采纳通知继续携带文章编辑器直达链接与「去编辑草稿」按钮。
- **保留 0.0.7 的 `send_test_mail`**：MCP 测试邮件工具与 `mailNotifier` 注入不受本次合并影响。

### 说明

- 合并 `origin/cqxql` 时**剔除**了它夹带的两个回退：① `extensions/settings.yaml` 末尾重新声明的同名 ConfigMap（0.0.7 已定位的插件启动 `FAILED` 根因，`OptimisticLockingFailureException (version '0')`）；② `plugin.yaml` 的 `displayName` / `description` 降级。两者均保持 main 现状。
- `SubmissionMcpToolProvider` 保持 main 版骨架（保住 0.0.7 的 `send_test_mail`），但补入了 cqxql 的驳回 / 采纳发信（见上）。测试期新增 `testImplementation 'run.halo.mcpserver:api:1.3.0'`，仅为实例化 Provider 做断言，不改变生产依赖口径（生产仍是 compileOnly）。

---

## [0.0.7] - 2026-11-11

*影响面：投稿后台命名、邮件链路修复、MCP 测试邮件语义、划线分裂去重任务、插件设置默认值修正。无接口契约变化；既有划线/署名/投稿数据不受影响。*

### 变更（小）

- **后台菜单「投稿管理」→「投稿」**：左侧菜单与子菜单名统一为「投稿」。
- **插件显示名「文章署名」→「文章署名与投稿」**：改 `plugin.yaml` 的 `displayName`。实测走正常 upgrade 时 Halo 会刷新 Plugin CR——0.0.6 → 0.0.7 后 `spec.displayName` 由「文章署名」变为「文章署名与投稿」，无需卸载重装。

### 修复（中）

- **投稿邮件一封都发不出**（合入 cqxql 分支 d0217d7）：Halo 通知中心**按订阅关系投递**，原实现只 `emit` 不 `subscribe`，Reason 建出来没有收件人，被直接丢弃。现在每次投递前先 `notificationCenter.subscribe(subscriber, interestReason)` 再 emit（与 plugin-members 同一套做法，顺序不能反）；驳回与采纳通知同样补齐订阅（原先二者也只 emit）。
- **收件人改用独立属性匹配**：订阅表达式改为 `props.receiptEmail == '<收件邮箱>'`，收稿邮箱固定取后台设置（缺省 `support@nucma.cn`），不被投稿人填写的联系方式带偏；驳回/采纳通知的 `receiptEmail` 取投稿人邮箱，缺失时回落收稿邮箱。`receiptEmail` 仅作为**内部属性**传入（订阅表达式需要），不再声明为 ReasonType 模板变量——声明后 Halo 会把它当成模板必须提供的变量做校验，而模板里并没有它的占位符。
- **通知不再阻塞请求**：通知链路改成纯响应式 + 10 秒超时（`NOTIFY_TIMEOUT`），提交与驳回接口 fire-and-forget，SMTP 抖动不再拖慢访客；失败只记日志，不影响入库。
- **采纳通知补 editUrl**：采纳邮件带上文章编辑器直达链接（`/console/posts/editor?name=<postName>`）。
- **插件启动必现 FAILED（ConfigMap 乐观锁）**：`extensions/settings.yaml` 既声明 `Setting` 又声明同名 `ConfigMap` 作默认值，Halo 启动插件时扩展加载器与 `PluginReconciler` 会同时初始化该 ConfigMap，后写者抛 `OptimisticLockingFailureException: Failed to update versioned entity ... (version '0')`，插件被置 `FAILED`，且切换一次开关仍复现（实测 2/2 必现）。同时该声明也是每次启动刷 `Failed to parse plugin [PluginPostSignature] config json` 的来源——那行错误出自扩展加载器按 JSON 解析 YAML 文本，不是 `SettingFetcher`。现移除该 ConfigMap 声明，默认值由 Setting `formSchema.value` + 代码兜底（`defaultIfEmpty` / `onErrorReturn`）提供。实测：连续 3 次重启全部 `STARTED`、零乐观锁、零解析报错；把 ConfigMap 写成可辨识值后 `/submit` 正确渲染该值，证明设置读取链路未受影响。
- **`send_test_mail` 把「派发成功」当「发送成功」**：原实现只要订阅 + emit 走完就回 `{dispatched:true}`，SMTP 连不上时后台才失败且只记日志，调用方看到 dispatched 会误以为邮件通了。现返回 `{dispatched, recipient, deliveryConfirmed:false, reasonType}`，文案明确「dispatched is not delivered」并指向日志里的 `MailConnectException`。

### 修复（小）

- **划线分裂历史数据去重**：新增 `HighlightSplitCleaner`，插件启动时按 `postName + text` 派生的确定性 name 把历史遗留的多条记录合并为一条（signers 取并集），二次执行零写。单测 3 例（旧随机名合并 / 已有 canonical 合并 / secondRunIsNoop）全绿；真机造 3 条同 `postName + text` 记录后首跑 `groups=1, created=1, deleted=3`、再跑 `groups=0, created=0, deleted=0`。

### 说明

- 与 theme-nucma 0.1.1、plugin-members 0.0.17 同批发版。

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
