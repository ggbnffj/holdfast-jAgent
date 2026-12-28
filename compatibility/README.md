# 二期兼容基线

本目录冻结 holdfast 二期交付后的客户端契约与 V9 历史数据基线，供 1.0 升级、回退与发布判定复用。
基线提交为 `d8e4e7b`，制品版本 `0.1.0-SNAPSHOT`，JDBC 模式 V9。

本目录不在根反应堆里，也不进入七个发布制品。脚本参数使用相对路径或命令行传入的路径，不写入本机绝对路径。

## 1. 目录

| 路径 | 用途 |
| --- | --- |
| `baseline/manifest.txt` | 基线提交、版本与各制品 SHA-256 指纹 |
| `baseline/public-surface.txt` | 冻结的二期公开面清单（类型、配置键、端点、条目） |
| `baseline/signatures/<制品>.txt` | 各制品公开类型的公开签名快照 |
| `baseline/config-defaults.txt` | 配置键与生效默认值 |
| `baseline/endpoints.txt` | REST 方法与路径 |
| `baseline/errors.txt` | 错误与状态枚举取值 |
| `baseline/http-errors.txt` | HTTP 错误映射与错误体代码 |
| `baseline/entry-types.txt` | 条目类型枚举名到落库代码的对照 |
| `baseline/sse-frames.txt` | SSE 帧格式与事件类型覆盖 |
| `baseline/increments/` | 后续票登记的兼容增量，目录结构与基线文件对应 |
| `client/` | 用二期 BOM 编译的最小客户端与自定义扩展工程 |
| `v9-tool/` | 用 holdfast 制品生成与校验 V9 历史样例的独立工程 |
| `fixtures/v9/` | V9 历史数据样例 SQL、PostgreSQL 序列推进脚本与预期关系清单 |
| `scripts/` | 隔离构建、旧二进制与新源码验证、双库样例复跑、升级回退演练与停机核查 SQL |

## 2. 正常构建里的兼容门禁

以下测试随 `mvn test` 与 `mvn verify` 自动执行，不需要数据库：

- `CompatibilityContractTest`：公开面清单、条目类型对照、错误与状态枚举与冻结基线比较。
- `CompatibilityCounterexampleTest`：用被篡改的冻结文本验证比较器能抓住删除公开类型、修改签名、修改默认值、修改端点、删除错误原因、修改条目类型、改写 SSE 帧与未登记新增。
- 各制品 `PublicSurfaceTest`：新增 `publicSignaturesShouldMatchTheFrozenBaseline`，比较公开签名快照。
- `CompatibilityConfigDefaultsTest`：配置键与生效默认值比较。
- `CompatibilityWebContractTest`：控制器注解推导的端点、错误映射与 SSE 帧格式比较。

比较规则：冻结基线里的条目不能删除或改写；当前多出的条目必须登记进 `compatibility/baseline/increments` 对应文件。
登记兼容增量时只做加法，在对应增量文件里追加一行或一块即可，不修改基线文件。

初始冻结或基线维护时可用显式开关写出基线文件：

```powershell
mvn -B -pl holdfast-core test -Dtest=CompatibilityContractTest -Dholdfast.compat.write=true
mvn -B -pl holdfast-core test -Dtest=PublicSurfaceTest -Dholdfast.compat.write=true
mvn -B -pl holdfast-spring-boot-starter test -Dtest=CompatibilityConfigDefaultsTest -Dholdfast.compat.write=true
mvn -B -pl holdfast-web test -Dtest=CompatibilityWebContractTest -Dholdfast.compat.write=true
```

注意：写出模式只用于初始冻结或基线维护；后续票只在 `compatibility/baseline/increments` 对应文件里登记兼容增量，不重写基线文件。

## 3. 隔离构建与兼容复跑

脚本不接受本机路径硬编码。`-MavenCmd` 传入 Maven 可执行文件；`-SharedRepo` 是第三方依赖来源（本地仓库布局），缺省时尝试读取当前用户 Maven 设置里的本地仓库。
基线与候选制品分别安装到隔离仓库，禁止安装进共享本地仓库，避免同名 `0.1.0-SNAPSHOT` 污染。

```powershell
& compatibility/scripts/verify-compat.ps1 `
  -MavenCmd "<maven 可执行文件>" `
  -SharedRepo "<第三方依赖本地仓库>" `
  -BaselineCommit d8e4e7b `
  -FixturePrefix hf_v9 `
  -MysqlUrl "jdbc:mysql://127.0.0.1:33306/holdfast_01?useSSL=false&allowPublicKeyRetrieval=true" `
  -MysqlUser root `
  -PostgresUrl "jdbc:postgresql://127.0.0.1:5433/holdfast_01" `
  -PostgresUser holdfast -PostgresPassword holdfast
```

脚本依次执行：

1. 用 `git archive` 导出基线提交到 `.scratch/compat-work/baseline-src`，在隔离仓库 `.scratch/compat-repo-baseline` 构建并安装基线制品；按 `baseline/manifest.txt` 核对每个制品的 SHA-256。
2. 在当前工作树构建候选制品到隔离仓库 `.scratch/compat-repo-candidate`，把候选指纹写到 `.scratch/compat-work/candidate-fingerprint.txt`。
3. 用基线 BOM 编译 `compatibility/client`，产出旧二进制 `client-baseline.jar`。
4. 用候选隔离仓库解析运行期类路径，直接运行旧二进制而不重编，确认加载的是候选制品；运行前后校验旧二进制哈希不变。
5. 用候选 BOM 重编同一份客户端源码并运行。
6. 调用 `v9-fixtures.ps1`，用基线制品在 MySQL 与 PostgreSQL 上生成、校验并比对两次生成摘要。

首次冻结基线指纹时加 `-UpdateManifest` 写出 `baseline/manifest.txt`；日常复核不加，脚本会核对基线制品指纹。

## 4. V9 历史样例

`fixtures/v9/seed.sql` 是 MySQL 与 PostgreSQL 共用的固定数据，`${prefix}` 由加载器替换。
`fixtures/v9/postgresql-sequences.sql` 在 PostgreSQL 上把标识序列推进到样例最大标识之后。
`fixtures/v9/expected-relations.txt` 记录预期关系：条目顺序号与类型、受理幂等键、工具台账状态、审批与对账状态、配额用量与预占、回放报告赢家。

样例覆盖：

- 完成运行 `2001`：条目序号 1 到 7，工具台账 `call-1` 已结束，配置快照哈希与请求哈希固定。
- 失败运行 `2002`：结束原因 `CALL_FAILED`，工具台账 `call-f1` 已结束，运行尝试 1 条。
- 等待审批运行 `2003`：状态 `WAITING`，等待原因 `APPROVAL`，审批记录待确认，台账 `call-w1` 待派发。
- 挂起检查点运行 `2004`：状态 `WAITING`，等待原因 `USER_INPUT`，检查点 `{"phase":"await_input","nextSeq":4}`。
- 对账与后继运行 `2005`/`2006`：原运行 `RECONCILIATION_REQUIRED`，台账 `call-r1` 派发中，对账裁决成功，后继运行续跑游标 5 并从序号 6 继续。
- 配额用量与预占：作用域 `tenant-a` 周期内 6 次运行、877 token；预占凭据 `2003` 与 `res-2026-12-01-orphan` 各 256 token。
- 回放报告：`replay-9001` 对应原运行 `2002`，幂等键 `replay-key-1`；同键写入返回先写入的赢家。

单独复用样例：

```powershell
# 生成并校验（生成两次并比对摘要）
& compatibility/scripts/v9-fixtures.ps1 `
  -MavenCmd "<maven 可执行文件>" `
  -HoldfastRepo "<隔离的 holdfast 制品仓库>" `
  -Seed compatibility/fixtures/v9/seed.sql `
  -Expected compatibility/fixtures/v9/expected-relations.txt `
  -FixturePrefix hf_v9 `
  -MysqlUrl "jdbc:mysql://127.0.0.1:33306/holdfast_01?useSSL=false&allowPublicKeyRetrieval=true" `
  -MysqlUser root `
  -PostgresUrl "jdbc:postgresql://127.0.0.1:5433/holdfast_01" `
  -PostgresUser holdfast -PostgresPassword holdfast

# 只校验已有 V9 样例（用基线制品仓库；候选制品默认不自动升级，会拒绝 V9 库）
& compatibility/scripts/v9-fixtures.ps1 `
  -MavenCmd "<maven 可执行文件>" `
  -HoldfastRepo "<隔离的基线制品仓库>" `
  -Seed compatibility/fixtures/v9/seed.sql `
  -Expected compatibility/fixtures/v9/expected-relations.txt `
  -FixturePrefix hf_v9 `
  -MysqlUrl "<隔离 MySQL 地址>" -MysqlUser "<用户>" `
  -PostgresUrl "<隔离 PostgreSQL 地址>" -PostgresUser "<用户>" -PostgresPassword "<密码>" `
  -VerifyOnly
```

工具只操作 `-FixturePrefix` 指定前缀下的表，并在生成前删除这些表；不要指向共享库或其他票的库。
直接加载 `seed.sql` 时，先由目标版本的 JDBC 存储完成 V9 建表，再替换 `${prefix}` 执行 `seed.sql`；PostgreSQL 还需执行 `postgresql-sequences.sql`。

## 5. 从 V9 升级与隔离回退

`scripts/upgrade-drill.ps1` 复用基线与候选隔离仓库，对 MySQL 与 PostgreSQL 分别执行升级与回退演练，并在结束时清理临时前缀。
脚本参数不接受本机路径硬编码；`-MysqlDumpCmd`、`-MysqlClientCmd`、`-PostgresDumpCmd`、`-PostgresClientCmd` 传入数据库备份恢复工具。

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

`v9-tool` 额外提供 `upgrade`、`startup-check`、`verify-upgraded`、`new-writes`、`list-tables` 与 `drop` 模式；
这些模式只使用基线已有的公开端口，因此同一份源码既能对基线编译也能对候选编译。`upgrade-drill.ps1` 依次验证：
V9 样例生成与校验、默认不自动升级并指出 V10 脚本与版本、备份与 SHA-256、迁移到 V12、历史事实试读、重启幂等、
旧应用拒绝 V12、升级后有限写入，以及恢复旧库后摘要一致与旧应用可读；另用独立前缀验证检测到新增写入后跳过覆盖式恢复的
前向修复闸门。完整 Runbook 与停机核查策略见 [`agent-runtime/upgrade-and-rollback.md`](../agent-runtime/upgrade-and-rollback.md)，
旧配额凭据的只读检测 SQL 见 [`scripts/legacy-quota-check.sql`](scripts/legacy-quota-check.sql)。
