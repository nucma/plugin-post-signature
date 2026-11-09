# 更新日志

规则与主题仓库一致：`0.MINOR.PATCH`，**大** → 升 `MINOR` 归零 `PATCH`，**中 / 小** → 升 `PATCH`，级别写在条目标题里。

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
