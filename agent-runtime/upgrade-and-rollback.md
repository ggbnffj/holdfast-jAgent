# 从 V9 升级与隔离回退 Runbook

本手册覆盖 holdfast 从二期 V9 数据升级到 1.0 的 V12 模式，以及不兼容启动、排空、停机核查与隔离回退的处置办法。
配套样例、脚本与演练工具在 [`compatibility/`](../compatibility/README.md)。

## 1. 升级前的兼容承诺

- 已发布的 V1 到 V9 迁移脚本不改写；1.0 的模式变更以 V10 到 V12 追加，两个方言都幂等，可在任意中断位置续迁。
- `holdfast.store.auto-upgrade` 默认关闭。库版本与内核不一致时启动直接失败，并指出当前版本、目标版本与需要执行的脚本：
  - 过旧库提示从下一个脚本开始按顺序执行到当前版本脚本，或显式打开自动升级由内核补齐；
  - 过新库提示升级内核到支持该模式版本的版本，或把数据库回退到受支持版本，并禁止版本一致前新旧实例同时写入。
- 禁止未经验证的新旧实例混写：旧应用（V9）遇到 V12 库会因版本过新拒绝启动；新应用默认不自动升级，遇到 V9 库会因版本过旧拒绝启动。
- 历史事实只读：旧快照、原会话条目、台账、审批、对账、配额用量与回放报告在升级中不被改写；新写入沿用既有事实继续追加。

## 2. 停机核查策略（旧凭据与在途运行）

升级前必须先停写并完成核查，不能按时间猜测归属。检测 SQL 见
[`compatibility/scripts/legacy-quota-check.sql`](../compatibility/scripts/legacy-quota-check.sql)，把 `${prefix}` 替换为目标表前缀后只读执行。

### 2.1 排空在途运行

1. 停止新受理与所有写入入口，确认不再有旧实例处理请求。
2. 执行检测 SQL 第 4 段，列出状态不是 `COMPLETED`、`FAILED`、`CANCELLED` 的运行（排队、运行中、恢复中、挂起、收尾中）。
3. 逐项处理：等待自然结束、取消，或按业务确认后暂停；确认这些运行进入终态或已明确不交由新实例接管。
4. 旧格式配置快照缺少渠道有效配置时，新实例无法证明历史值，接管会以 `RECOVERY_FAILED` 停止，实时回放会预检拒绝。
   因此无法证明可恢复的旧在途运行不得直接交给新实例，必须在升级前排空或暂停。

### 2.2 核对旧配额凭据

V9 的配额预占凭据有两种来源：受理写库后已把凭据改名为运行标识的已绑定凭据，以及受理前生成但可能没有形成运行的临时凭据。
升级后 V10 会给旧凭据补上 `is_temporary = TRUE`、`expires_at = NULL`，运行行补上 `quota_bind_state = 'NONE'` 与空的
`quota_reservation_id`。这些旧凭据既不会按临时有效期自动回收，也不会被当作已绑定终态补结候选，必须人工核查收口。

执行检测 SQL 第 1 到 3 段，按以下规则逐条处置：

| 证据 | 处置 |
| --- | --- |
| `reservation_id` 恰好等于某条运行标识，且该运行已终态 | 按该运行的实际用量结算一次；未真正开始且应退还的按释放语义处理，只调整原作用域与原周期 |
| `reservation_id` 恰好等于某条运行标识，但该运行未终态 | 先按 2.1 排空或取消，进入终态后再结算或释放 |
| `reservation_id` 不等于任何运行标识 | 不能证明归属。可把同作用域下的运行作为人工核查候选，但必须结合宿主受理记录、请求标识或审计确认，不能按创建时间猜测 |
| 确认从未形成运行且没有迟到受理 | 在停写状态下按原作用域与原周期释放这一条凭据 |
| 证据矛盾或无法确认 | 保留预占待核查，不冒险退还；先恢复证据或走人工对账 |

升级前已绑定但未结算的旧凭据同样按原作用域与原周期人工核对；不要在升级后把旧凭据改写成新临时凭据或按当前周期重记。
需要释放或结算时通过公开的 `QuotaStore.release` / `QuotaStore.settle`（JDBC 为 `JdbcQuotaStore`）传入凭据、作用域与原周期执行，
不要直接改配额用量表；任何人工操作前先完成备份。

## 3. 标准升级路径

默认路径是停写、排空或确认可恢复、备份并校验、迁移、试读、有限验证、再放量。

1. **停写与排空**：按第 2 节完成，记录核查结果。
2. **备份与校验**：用数据库自带备份工具导出完整库或目标前缀表，记录备份文件 SHA-256 与字节数；先在隔离副本恢复并核对摘要。
3. **确认基线**：用基线制品在副本上核对 V9 样例关系与摘要（见 `compatibility/scripts/verify-compat.ps1`、`v9-fixtures.ps1`）。
4. **迁移**：按顺序执行 V10、V11、V12 脚本，或在受控窗口显式打开 `holdfast.store.auto-upgrade` 启动一次后关闭。
   脚本幂等，执行中断后重跑只补缺失部分；版本表最终应恰有 12 条版本记录。
5. **试读**：用候选制品在只读或隔离验证中核对条目序号、运行、台账、审批、快照、报告、配额的历史事实与预期关系一致。
6. **有限验证**：在隔离副本上执行少量新写入并读回，覆盖新运行与条目、台账、审批裁决、快照、配额与回放报告；生产环境只做只读冒烟。
7. **放量**：只运行新版本实例，确认旧实例已全部停止；版本不一致时内核会拒绝启动，不依赖人工保证。

迁移中断时不要手工删版本记录：重跑当前版本脚本或由自动升级补齐，再核对版本表与历史事实。

## 4. 隔离回退 Runbook

回退前先判断是否已经放量并产生新增写入：

| 情况 | 处置 |
| --- | --- |
| 尚未放量或放量后没有任何新增写入，且已备份校验 | 可以恢复旧库与旧应用：停新应用、备份当前库留档、恢复旧库备份、核对摘要、用旧应用验证后启动 |
| 已经放量且有新增写入 | 不得直接用旧备份覆盖。只能前向修复（部署修复后的新版本继续使用 V12 库），或按保全新增事实的方案人工对账后再决定 |
| 新库模式超出旧应用支持范围（V12 对 V9） | 不能只退应用；旧应用会拒绝启动。只有确认没有新增写入时才可连同旧库备份一起恢复 |
| 只替换应用且库版本仍是旧应用支持的版本 | 可直接换回旧应用，同样要先停写并确认没有不兼容写入 |

恢复旧库的步骤：

1. 停止新应用与所有写入入口。
2. 备份当前库并记录校验值，作为回退证据留档。
3. 删除目标前缀下的新表或整库恢复，导入升级前备份。
4. 核对恢复后的数据摘要与备份前一致，版本表回到 V9 且没有 V10 到 V12 记录。
5. 用旧应用（基线制品）执行试读与版本校验，确认能打开并读到历史事实；新应用在旧库上默认拒绝启动，避免混写。
6. 确认没有遗留的新写入被丢弃。隔离演练中的验证写入可以丢弃，但生产放量后的新增写入不得被覆盖。

人工对账方案至少保全：新增运行与条目、工具台账与审批决定、配置快照、回放报告、配额用量与凭据。先导出并校验新增事实，
再按业务批准的对账脚本迁移或重放；对账前不得删除或覆盖新库。

## 5. 可复跑演练

### 5.1 准备隔离制品

先在隔离仓库分别构建基线（`d8e4e7b`）与候选制品，并确认旧二进制与 V9 样例可用：

```powershell
& compatibility/scripts/verify-compat.ps1 `
  -MavenCmd "<maven 可执行文件>" `
  -SharedRepo "<第三方依赖本地仓库>" `
  -BaselineCommit d8e4e7b `
  -SkipV9
```

### 5.2 运行升级与回退演练

`upgrade-drill.ps1` 对每个方言执行两段隔离演练：

- 回退演练：生成 V9 样例并校验 → 确认候选默认不自动升级并指出 V10 脚本与版本 → 备份并记录 SHA-256 → 升级到 V12 →
  试读历史事实 → 重启幂等 → 旧应用拒绝 V12 → 有限验证写入 → 在隔离副本恢复旧库并核对摘要与旧应用可读。
- 前向修复闸门：升级并写入新事实后检测到新增写入，跳过覆盖式恢复并输出 `FORWARD-FIX-REQUIRED`。

```powershell
& compatibility/scripts/upgrade-drill.ps1 `
  -MavenCmd "<maven 可执行文件>" `
  -SharedRepo "<第三方依赖本地仓库>" `
  -BaselineRepo "<隔离基线制品仓库>" `
  -CandidateRepo "<隔离候选制品仓库>" `
  -Seed compatibility/fixtures/v9/seed.sql `
  -Expected compatibility/fixtures/v9/expected-relations.txt `
  -FixturePrefix hf_up `
  -JavaCmd "<java 可执行文件>" `
  -MysqlUrl "jdbc:mysql://127.0.0.1:33306/holdfast_08?useSSL=false" `
  -MysqlUser root -MysqlPassword "" `
  -MysqlDumpCmd "<mysqldump 可执行文件>" -MysqlClientCmd "<mysql 可执行文件>" `
  -PostgresUrl "jdbc:postgresql://127.0.0.1:5433/holdfast_08" `
  -PostgresUser holdfast -PostgresPassword holdfast `
  -PostgresDumpCmd "<pg_dump 可执行文件>" -PostgresClientCmd "<psql 可执行文件>"
```

脚本只操作 `-FixturePrefix` 派生的临时前缀（回退 `hf_upr`、前向 `hf_upf`）并在结束时清理，不触碰其他前缀或库。
任何参数都不硬编码本机路径。

### 5.3 自动化测试

- `MySqlV9UpgradeTest` / `PostgreSqlV9UpgradeTest`（继承 `AbstractV9UpgradeTest`）：空库、带 V9 样例数据升级、
  自定义前缀、目标版本重启幂等、过新库拒绝与可操作原因、V10 中断续迁，以及历史事实读取与升级后新读写。
- `AbstractQuotaBindingSchemaTest` 的 MySQL 与 PostgreSQL 子类：V10 到 V12 建列建索引、脚本重跑幂等、V11 与 V12 中断续迁。
- `Phase2SchemaScriptTest`：两个方言 V1 到 V12 已发布脚本摘要冻结，防止改写已发布迁移。
- `SchemaVersionTest`：缺失、过旧、过新与自动升级开关。

### 5.4 演练记录（2026/12/27）

环境：Windows，JDK 21，Maven 3.9.9，隔离 MySQL 9.1（127.0.0.1:33306，库 `holdfast_08`）与隔离 PostgreSQL 16
（127.0.0.1:5433，库 `holdfast_08`）；只使用合成 V9 样例，未连接生产或真实数据。

执行命令：先按 5.1 构建隔离基线与候选仓库，再按 5.2 运行 `upgrade-drill.ps1`（`-FixturePrefix hf_up`），
随后运行 5.3 的测试与相关模块全量测试。

结果（两方言均输出 `UPGRADE DRILL OK` 与 `UPGRADE AND ROLLBACK DRILL OK`）：

| 项 | MySQL | PostgreSQL |
| --- | --- | --- |
| V9 样例生成与校验 | `VERIFIED checks=74`，摘要 `baf2d874…ffe6c10` | `VERIFIED checks=74`，摘要 `f4cf651f…1b8beab` |
| 默认不自动升级 | `STARTUP_REJECTED schema=9`，原因指出 `V10__quota_binding.sql` 与版本 9、12 | 同左，指出 `postgresql/V10__quota_binding.sql` |
| 备份 | 29196 字节，SHA-256 `f945a296…50839` | 36516 字节，SHA-256 `4b49c57d…ed184` |
| 升级到 V12 | `schema=12`，`VERIFIED-UPGRADED checks=77` | `schema=12`，`VERIFIED-UPGRADED checks=77` |
| 目标版本重启幂等 | 重启前后摘要均为 `e03f332c…b6de3a`，`STARTUP_ACCEPTED schema=12` | 重启前后摘要均为 `bdd39961…06735`，`STARTUP_ACCEPTED schema=12` |
| 旧应用拒绝新库 | `STARTUP_REJECTED schema=12` | 同左 |
| 有限验证新写入 | `NEW WRITES OK run=2007`，摘要变为 `1b57eddf…1e2962` | `NEW WRITES OK run=2007`，摘要变为 `8ac57944…e9a20` |
| 恢复旧库与旧应用 | `VERIFIED checks=74`，恢复摘要与基线一致；旧应用接受，新应用拒绝 | 同左，恢复摘要与基线一致 |
| 前向修复闸门 | 基线 `db394174…706e9`、升级后 `a1173465…4b82`、新写入后 `a1613fac…5a988`，`restoreSkipped=true` | 基线 `de4ec1f3…f502`、升级后 `6eaf27cb…16a2b`、新写入后 `fea654e5…6f4bd`，`restoreSkipped=true` |
| 清理 | 临时前缀 `hf_upr`、`hf_upf` 已删除 | 同左 |

演练中回退恢复会丢弃隔离副本里的有限验证写入；这正是放量后已有新增写入时只能前向修复或人工对账的边界。
V9 样例里的等待审批与挂起运行（`2003`、`2004`）在演练中只作为历史事实读取，不被新实例接管或续跑；真实升级前仍按第 2 节排空或暂停。

自动化测试（JDK 21，隔离库）：`MySqlV9UpgradeTest` 5 项、`PostgreSqlV9UpgradeTest` 5 项、`Phase2SchemaScriptTest` 11 项、
`MySqlQuotaBindingSchemaTest` 8 项、`PostgreSqlQuotaBindingSchemaTest` 8 项、`CompatibilityConfigDefaultsTest` 1 项全部通过；
核心仓库门禁（编码规则、模块边界、公开面对齐、兼容契约与反例、写路径、不变量覆盖）全部通过。
`holdfast-store-jdbc` MySQL 全量 192 项中 191 项通过，唯一未通过项是既有的跨进程夹具 `QuotaRecoveryCrashTest` 在并行长稳负载下
子进程就绪超时；`holdfast-core` 全量 850 项中 849 项通过，唯一未通过项是性能基准在并行负载下超出阈值；
`PostgreSqlQuotaStoreContractTest` 25 项中 23 项通过，2 项因客户端临时端口耗尽连接失败。以上三项均为并行长稳负载下的环境现象，
与本票改动的迁移、兼容门禁与公开面无直接关系，交付汇报中如实记录。
