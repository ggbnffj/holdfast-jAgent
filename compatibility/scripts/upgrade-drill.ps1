param(
    [Parameter(Mandatory = $true)][string]$MavenCmd,
    [string]$SharedRepo = "",
    [Parameter(Mandatory = $true)][string]$BaselineRepo,
    [Parameter(Mandatory = $true)][string]$CandidateRepo,
    [Parameter(Mandatory = $true)][string]$Seed,
    [Parameter(Mandatory = $true)][string]$Expected,
    [string]$FixturePrefix = "hf_up",
    [string]$JavaCmd = "",
    [string]$WorkDir = "",
    [string]$MysqlUrl = "",
    [string]$MysqlUser = "",
    [string]$MysqlPassword = "",
    [string]$MysqlDumpCmd = "",
    [string]$MysqlClientCmd = "",
    [string]$PostgresUrl = "",
    [string]$PostgresUser = "",
    [string]$PostgresPassword = "",
    [string]$PostgresDumpCmd = "",
    [string]$PostgresClientCmd = ""
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$currentDir = (Get-Location).Path
function Resolve-InputPath {
    param([string]$PathValue)
    if ([System.IO.Path]::IsPathRooted($PathValue)) { return [System.IO.Path]::GetFullPath($PathValue) }
    return [System.IO.Path]::GetFullPath((Join-Path $currentDir $PathValue))
}
if (-not $WorkDir) { $WorkDir = Join-Path $repoRoot ".scratch\upgrade-drill-work" }
$WorkDir = Resolve-InputPath $WorkDir
New-Item -ItemType Directory -Force -Path $WorkDir | Out-Null
$BaselineRepo = Resolve-InputPath $BaselineRepo
$CandidateRepo = Resolve-InputPath $CandidateRepo
$Seed = Resolve-InputPath $Seed
$Expected = Resolve-InputPath $Expected
if ($SharedRepo) { $SharedRepo = Resolve-InputPath $SharedRepo }

if (-not $SharedRepo) {
    $userHome = $env:USERPROFILE
    $settingsFile = Join-Path $userHome ".m2\settings.xml"
    if (Test-Path $settingsFile) {
        $match = [regex]::Match((Get-Content $settingsFile -Raw), "<localRepository>([^<]+)</localRepository>")
        if ($match.Success) { $SharedRepo = $match.Groups[1].Value.Trim() }
    }
    if (-not $SharedRepo) { $SharedRepo = Join-Path $userHome ".m2\repository" }
}
$settings = Join-Path $WorkDir "settings-shared-repo.xml"
$sharedUri = ([System.Uri]$SharedRepo).AbsoluteUri
if (-not $sharedUri.EndsWith("/")) { $sharedUri = $sharedUri + "/" }
$escapedUri = [System.Security.SecurityElement]::Escape($sharedUri)
$settingsXml = @"
<settings>
  <mirrors>
    <mirror>
      <id>compat-shared-repo</id>
      <url>$escapedUri</url>
      <mirrorOf>*</mirrorOf>
    </mirror>
  </mirrors>
</settings>
"@
Set-Content -Path $settings -Value $settingsXml -Encoding UTF8

function Invoke-Maven {
    param([string[]]$MavenArgs)
    & $MavenCmd @MavenArgs
    if ($LASTEXITCODE -ne 0) { throw "maven failed with exit code $LASTEXITCODE" }
}

if (-not $JavaCmd) {
    if ($env:JAVA_HOME) { $JavaCmd = Join-Path $env:JAVA_HOME "bin\java.exe" } else { $JavaCmd = "java" }
}

$toolDir = Join-Path $repoRoot "compatibility\v9-tool"
$toolPom = Join-Path $toolDir "pom.xml"
Write-Host "=== Build v9 tool against baseline artifacts ==="
Invoke-Maven @("-B", "-f", $toolPom, "-s", $settings, "-Dmaven.repo.local=$BaselineRepo", "-DskipTests", "package")
$jar = Get-ChildItem (Join-Path $toolDir "target") -Filter "holdfast-v9-fixture-tool-*.jar" |
    Where-Object { $_.Name -notmatch "original|sources|javadoc" } | Select-Object -First 1
if (-not $jar) { throw "v9 fixture tool jar not found" }
$baselineClasspathFile = Join-Path $WorkDir "v9-classpath-baseline.txt"
$candidateClasspathFile = Join-Path $WorkDir "v9-classpath-candidate.txt"
Invoke-Maven @("-B", "-f", $toolPom, "-s", $settings, "-Dmaven.repo.local=$BaselineRepo",
    "dependency:build-classpath", "-Dmdep.outputFile=$baselineClasspathFile")
Invoke-Maven @("-B", "-f", $toolPom, "-s", $settings, "-Dmaven.repo.local=$CandidateRepo",
    "dependency:build-classpath", "-Dmdep.outputFile=$candidateClasspathFile")
$baselineClasspath = (Get-Content $baselineClasspathFile -Raw).Trim()
$candidateClasspath = (Get-Content $candidateClasspathFile -Raw).Trim()
if (-not $baselineClasspath) { throw "baseline classpath is empty" }
if (-not $candidateClasspath) { throw "candidate classpath is empty" }

function Invoke-Tool {
    param([string]$Classpath, [string[]]$ToolArgs)
    $previousEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $output = & $JavaCmd -cp "$($jar.FullName);$Classpath" io.github.ggbnffj.compatibility.v9.V9FixtureMain @ToolArgs 2>&1
    $code = $LASTEXITCODE
    $ErrorActionPreference = $previousEap
    $text = ($output | Out-String)
    if ($code -ne 0) {
        Write-Host $text
        throw "v9 fixture tool failed with exit code $code"
    }
    Write-Host $text.Trim()
    return $text
}

function Get-ToolArgs {
    param([string]$Dialect, [string]$Url, [string]$User, [string]$Password, [string]$Prefix)
    $values = @("--dialect", $Dialect, "--url", $Url, "--prefix", $Prefix)
    if ($User) { $values += @("--user", $User) }
    if ($Password) { $values += @("--password", $Password) }
    return $values
}

function Get-Digest {
    param([string]$Classpath, [string]$Dialect, [string]$Url, [string]$User, [string]$Password, [string]$Prefix)
    $argsList = (Get-ToolArgs $Dialect $Url $User $Password $Prefix) + @("--mode", "digest")
    $text = Invoke-Tool $Classpath $argsList
    $match = [regex]::Match($text, "digest=([0-9a-f]+)")
    if (-not $match.Success) { throw "digest not found for $Dialect/$Prefix" }
    return $match.Groups[1].Value
}

function Parse-JdbcUrl {
    param([string]$Url, [string]$Kind)
    if ($Kind -eq "mysql") {
        $pattern = '^jdbc:mysql://([^/:?]+)(?::(\d+))?/([^?]+)'
        $defaultPort = "3306"
    } else {
        $pattern = '^jdbc:postgresql://([^/:?]+)(?::(\d+))?/([^?]+)'
        $defaultPort = "5432"
    }
    $match = [regex]::Match($Url, $pattern)
    if (-not $match.Success) { throw "无法从 JDBC 地址解析主机、端口与库名：$Kind" }
    $port = $defaultPort
    if ($match.Groups[2].Success) { $port = $match.Groups[2].Value }
    return @{ Host = $match.Groups[1].Value; Port = $port; Database = $match.Groups[3].Value }
}

function Invoke-MySqlDump {
    param([string]$Url, [string]$User, [string]$Password, [string]$Prefix, [string]$File)
    if (-not $MysqlDumpCmd) { throw "缺少 -MysqlDumpCmd" }
    $conn = Parse-JdbcUrl $Url "mysql"
    $tablesText = Invoke-Tool $baselineClasspath ((Get-ToolArgs "mysql" $Url $User $Password $Prefix) + @("--mode", "list-tables"))
    $tables = @()
    foreach ($line in ($tablesText -split "`r?`n")) {
        $match = [regex]::Match($line.Trim(), "^TABLE\s+(.+)$")
        if ($match.Success) { $tables += $match.Groups[1].Value.Trim() }
    }
    if ($tables.Count -eq 0) { throw "没有可备份的表：$Prefix" }
    $dumpArgs = @("--host=$($conn.Host)", "--port=$($conn.Port)", "--user=$User", "--password=$Password",
        "--skip-comments", "--no-tablespaces", "--default-character-set=utf8mb4", "--result-file=$File",
        $conn.Database) + $tables
    $previousEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    & $MysqlDumpCmd @dumpArgs 2>&1 | Out-Null
    $code = $LASTEXITCODE
    $ErrorActionPreference = $previousEap
    if ($code -ne 0) { throw "mysqldump failed with exit code $code" }
}

function Restore-MySql {
    param([string]$Url, [string]$User, [string]$Password, [string]$File)
    if (-not $MysqlClientCmd) { throw "缺少 -MysqlClientCmd" }
    $conn = Parse-JdbcUrl $Url "mysql"
    $outLog = Join-Path $WorkDir "mysql-restore.out.log"
    $errLog = Join-Path $WorkDir "mysql-restore.err.log"
    $clientArgs = @("--host=$($conn.Host)", "--port=$($conn.Port)", "--user=$User", "--password=$Password",
        "--default-character-set=utf8mb4", $conn.Database)
    $process = Start-Process -FilePath $MysqlClientCmd -ArgumentList $clientArgs -RedirectStandardInput $File `
        -RedirectStandardOutput $outLog -RedirectStandardError $errLog -NoNewWindow -Wait -PassThru
    if ($process.ExitCode -ne 0) {
        Write-Host (Get-Content $errLog -Raw -ErrorAction SilentlyContinue)
        throw "mysql restore failed with exit code $($process.ExitCode)"
    }
}

function Invoke-PostgresDump {
    param([string]$Url, [string]$User, [string]$Password, [string]$Prefix, [string]$File)
    if (-not $PostgresDumpCmd) { throw "缺少 -PostgresDumpCmd" }
    $conn = Parse-JdbcUrl $Url "postgresql"
    $env:PGPASSWORD = $Password
    $previousEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $output = & $PostgresDumpCmd "--host=$($conn.Host)" "--port=$($conn.Port)" "--username=$User" `
        "--dbname=$($conn.Database)" "--no-owner" "--no-privileges" "--file=$File" "--table=$Prefix*" 2>&1
    $code = $LASTEXITCODE
    $ErrorActionPreference = $previousEap
    if ($code -ne 0) {
        Write-Host ($output | Out-String)
        throw "pg_dump failed with exit code $code"
    }
}

function Restore-Postgres {
    param([string]$Url, [string]$User, [string]$Password, [string]$File)
    if (-not $PostgresClientCmd) { throw "缺少 -PostgresClientCmd" }
    $conn = Parse-JdbcUrl $Url "postgresql"
    $env:PGPASSWORD = $Password
    $previousEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $output = & $PostgresClientCmd "--host=$($conn.Host)" "--port=$($conn.Port)" "--username=$User" `
        "--dbname=$($conn.Database)" "--no-password" "--set=ON_ERROR_STOP=1" "--file=$File" 2>&1
    $code = $LASTEXITCODE
    $ErrorActionPreference = $previousEap
    if ($code -ne 0) {
        Write-Host ($output | Out-String)
        throw "psql restore failed with exit code $code"
    }
}

function Backup-Database {
    param([string]$Dialect, [string]$Url, [string]$User, [string]$Password, [string]$Prefix, [string]$File)
    if ($Dialect -eq "mysql") {
        Invoke-MySqlDump $Url $User $Password $Prefix $File
    } else {
        Invoke-PostgresDump $Url $User $Password $Prefix $File
    }
    if (-not (Test-Path $File)) { throw "备份文件未生成：$File" }
    $bytes = (Get-Item $File).Length
    if ($bytes -le 0) { throw "备份文件为空：$File" }
    $hash = (Get-FileHash -Algorithm SHA256 -Path $File).Hash.ToLowerInvariant()
    Write-Host "BACKUP dialect=$Dialect prefix=$Prefix bytes=$bytes"
    Write-Host "BACKUP-SHA256 dialect=$Dialect sha256=$hash"
    return $hash
}

function Restore-Database {
    param([string]$Dialect, [string]$Url, [string]$User, [string]$Password, [string]$Prefix, [string]$File)
    $dropArgs = (Get-ToolArgs $Dialect $Url $User $Password $Prefix) + @("--mode", "drop")
    Invoke-Tool $candidateClasspath $dropArgs | Out-Null
    if ($Dialect -eq "mysql") {
        Restore-MySql $Url $User $Password $File
    } else {
        Restore-Postgres $Url $User $Password $File
    }
    Write-Host "RESTORED dialect=$Dialect prefix=$Prefix file=$File"
}

function Invoke-DatabaseDrill {
    param([string]$Dialect, [string]$Url, [string]$User, [string]$Password)
    if (-not $Url) { return }
    $rollbackPrefix = $FixturePrefix + "r"
    $forwardPrefix = $FixturePrefix + "f"
    Write-Host "=== $Dialect rollback drill prefix=$rollbackPrefix ==="

    $baseArgs = Get-ToolArgs $Dialect $Url $User $Password $rollbackPrefix
    $generated = Invoke-Tool $baselineClasspath ($baseArgs + @("--mode", "generate", "--seed", $Seed,
        "--expected", $Expected))
    if ($generated -notmatch "VERIFIED prefix=") { throw "V9 基线校验失败：$Dialect" }
    $digestBefore = Get-Digest $baselineClasspath $Dialect $Url $User $Password $rollbackPrefix
    Write-Host "STAGE verify-baseline dialect=$Dialect prefix=$rollbackPrefix"
    Write-Host "DIGEST baseline dialect=$Dialect sha256=$digestBefore"
    Write-Host "STAGE stop-writes dialect=$Dialect prefix=$rollbackPrefix note=isolated-drill-prefix-no-writers"

    $candidateArgs = Get-ToolArgs $Dialect $Url $User $Password $rollbackPrefix
    $startup = Invoke-Tool $candidateClasspath ($candidateArgs + @("--mode", "startup-check"))
    if ($startup -notmatch "STARTUP_REJECTED") { throw "候选在 V9 库上应拒绝启动：$Dialect" }
    if ($startup -notmatch "V10__quota_binding.sql") { throw "拒绝原因未指出 V10 脚本：$Dialect" }
    if ($startup -notmatch "schema=9") { throw "拒绝原因未读出 V9 版本：$Dialect" }
    Write-Host "STAGE default-no-auto-upgrade dialect=$Dialect prefix=$rollbackPrefix rejected=true"

    $backupFile = Join-Path $WorkDir "$Dialect-$rollbackPrefix.sql"
    if (Test-Path $backupFile) { Remove-Item -Force $backupFile }
    $backupHash = Backup-Database $Dialect $Url $User $Password $rollbackPrefix $backupFile

    $upgraded = Invoke-Tool $candidateClasspath ($candidateArgs + @("--mode", "upgrade"))
    if ($upgraded -notmatch "schema=12") { throw "升级后模式版本不是 12：$Dialect" }
    Write-Host "STAGE migrate dialect=$Dialect prefix=$rollbackPrefix schema=12"

    $verified = Invoke-Tool $candidateClasspath ($candidateArgs + @("--mode", "verify-upgraded", "--expected", $Expected))
    if ($verified -notmatch "VERIFIED-UPGRADED") { throw "升级后历史事实校验失败：$Dialect" }
    Write-Host "STAGE trial-reads dialect=$Dialect prefix=$rollbackPrefix ok=true"

    $digestUpgraded = Get-Digest $candidateClasspath $Dialect $Url $User $Password $rollbackPrefix
    $restarted = Invoke-Tool $candidateClasspath ($candidateArgs + @("--mode", "upgrade"))
    if ($restarted -notmatch "schema=12") { throw "目标版本重启失败：$Dialect" }
    $digestRestarted = Get-Digest $candidateClasspath $Dialect $Url $User $Password $rollbackPrefix
    if ($digestRestarted -ne $digestUpgraded) { throw "目标版本重启改动了数据：$Dialect" }
    $accepted = Invoke-Tool $candidateClasspath ($candidateArgs + @("--mode", "startup-check"))
    if ($accepted -notmatch "STARTUP_ACCEPTED") { throw "目标版本重启应能打开：$Dialect" }
    Write-Host "STAGE restart-idempotent dialect=$Dialect prefix=$rollbackPrefix"
    Write-Host "DIGEST restarted dialect=$Dialect sha256=$digestRestarted"

    $oldOnNew = Invoke-Tool $baselineClasspath ($baseArgs + @("--mode", "startup-check"))
    if ($oldOnNew -notmatch "STARTUP_REJECTED") { throw "旧应用应拒绝在 V12 库上启动：$Dialect" }
    Write-Host "STAGE mixed-write-blocked dialect=$Dialect prefix=$rollbackPrefix oldAppRejected=true"

    $writes = Invoke-Tool $candidateClasspath ($candidateArgs + @("--mode", "new-writes"))
    if ($writes -notmatch "NEW WRITES OK") { throw "升级后新写入校验失败：$Dialect" }
    $digestAfterWrites = Get-Digest $candidateClasspath $Dialect $Url $User $Password $rollbackPrefix
    if ($digestAfterWrites -eq $digestUpgraded) { throw "有限验证写入没有留下可观察变化：$Dialect" }
    Write-Host "STAGE limited-verification dialect=$Dialect prefix=$rollbackPrefix"
    Write-Host "DIGEST after-writes dialect=$Dialect sha256=$digestAfterWrites"

    Write-Host "STAGE rollback-isolated-copy dialect=$Dialect prefix=$rollbackPrefix note=drill-writes-discarded"
    Restore-Database $Dialect $Url $User $Password $rollbackPrefix $backupFile
    $restoreVerify = Invoke-Tool $baselineClasspath ($baseArgs + @("--mode", "verify", "--expected", $Expected))
    if ($restoreVerify -notmatch "VERIFIED prefix=") { throw "恢复后旧应用校验失败：$Dialect" }
    $digestRestored = Get-Digest $baselineClasspath $Dialect $Url $User $Password $rollbackPrefix
    if ($digestRestored -ne $digestBefore) { throw "恢复后数据摘要与备份前不一致：$Dialect" }
    $oldAccepted = Invoke-Tool $baselineClasspath ($baseArgs + @("--mode", "startup-check"))
    if ($oldAccepted -notmatch "STARTUP_ACCEPTED") { throw "恢复后旧应用应能打开：$Dialect" }
    $newOnOld = Invoke-Tool $candidateClasspath ($candidateArgs + @("--mode", "startup-check"))
    if ($newOnOld -notmatch "STARTUP_REJECTED") { throw "恢复后新应用应拒绝旧库：$Dialect" }
    Write-Host "ROLLBACK OK dialect=$Dialect prefix=$rollbackPrefix"
    Write-Host "ROLLBACK-DIGEST dialect=$Dialect backupSha256=$backupHash"
    Write-Host "ROLLBACK-DIGEST dialect=$Dialect restoredSha256=$digestRestored"

    Write-Host "=== $Dialect forward-fix gate prefix=$forwardPrefix ==="
    $forwardArgs = Get-ToolArgs $Dialect $Url $User $Password $forwardPrefix
    $forwardBase = Invoke-Tool $baselineClasspath ($forwardArgs + @("--mode", "generate", "--seed", $Seed,
        "--expected", $Expected))
    if ($forwardBase -notmatch "VERIFIED prefix=") { throw "前向修复场景 V9 基线校验失败：$Dialect" }
    $forwardBefore = Get-Digest $baselineClasspath $Dialect $Url $User $Password $forwardPrefix
    $forwardUpgrade = Invoke-Tool $candidateClasspath ($forwardArgs + @("--mode", "upgrade"))
    if ($forwardUpgrade -notmatch "schema=12") { throw "前向修复场景升级失败：$Dialect" }
    $forwardVerified = Invoke-Tool $candidateClasspath ($forwardArgs + @("--mode", "verify-upgraded",
        "--expected", $Expected))
    if ($forwardVerified -notmatch "VERIFIED-UPGRADED") { throw "前向修复场景历史事实校验失败：$Dialect" }
    $forwardUpgraded = Get-Digest $candidateClasspath $Dialect $Url $User $Password $forwardPrefix
    $forwardWrites = Invoke-Tool $candidateClasspath ($forwardArgs + @("--mode", "new-writes"))
    if ($forwardWrites -notmatch "NEW WRITES OK") { throw "前向修复场景新写入失败：$Dialect" }
    $forwardAfter = Get-Digest $candidateClasspath $Dialect $Url $User $Password $forwardPrefix
    if ($forwardAfter -eq $forwardUpgraded) { throw "前向修复场景没有观察到新增写入：$Dialect" }
    $forwardAccepted = Invoke-Tool $candidateClasspath ($forwardArgs + @("--mode", "startup-check"))
    if ($forwardAccepted -notmatch "STARTUP_ACCEPTED") { throw "前向修复场景新应用应能打开：$Dialect" }
    Write-Host "FORWARD-FIX-REQUIRED dialect=$Dialect prefix=$forwardPrefix newWritesDetected=true restoreSkipped=true"
    Write-Host "FF-DIGEST dialect=$Dialect stage=base sha256=$forwardBefore"
    Write-Host "FF-DIGEST dialect=$Dialect stage=up sha256=$forwardUpgraded"
    Write-Host "FF-DIGEST dialect=$Dialect stage=writes sha256=$forwardAfter"

    $dropRollback = (Get-ToolArgs $Dialect $Url $User $Password $rollbackPrefix) + @("--mode", "drop")
    Invoke-Tool $candidateClasspath $dropRollback | Out-Null
    $dropForward = (Get-ToolArgs $Dialect $Url $User $Password $forwardPrefix) + @("--mode", "drop")
    Invoke-Tool $candidateClasspath $dropForward | Out-Null
    Write-Host "CLEANUP dialect=$Dialect prefixes=$rollbackPrefix,$forwardPrefix dropped=true"
    Write-Host "UPGRADE DRILL OK dialect=$Dialect rollbackPrefix=$rollbackPrefix forwardPrefix=$forwardPrefix"
}

if (-not $MysqlUrl -and -not $PostgresUrl) { throw "至少提供 -MysqlUrl 或 -PostgresUrl" }
if ($MysqlUrl -and ((-not $MysqlDumpCmd) -or (-not $MysqlClientCmd))) {
    throw "MySQL 演练需要 -MysqlDumpCmd 与 -MysqlClientCmd"
}
if ($PostgresUrl -and ((-not $PostgresDumpCmd) -or (-not $PostgresClientCmd))) {
    throw "PostgreSQL 演练需要 -PostgresDumpCmd 与 -PostgresClientCmd"
}

Invoke-DatabaseDrill "mysql" $MysqlUrl $MysqlUser $MysqlPassword
Invoke-DatabaseDrill "postgresql" $PostgresUrl $PostgresUser $PostgresPassword
Write-Host "UPGRADE AND ROLLBACK DRILL OK"
