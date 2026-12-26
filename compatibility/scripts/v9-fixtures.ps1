param(
    [Parameter(Mandatory = $true)][string]$MavenCmd,
    [string]$SharedRepo = "",
    [Parameter(Mandatory = $true)][string]$HoldfastRepo,
    [Parameter(Mandatory = $true)][string]$Seed,
    [Parameter(Mandatory = $true)][string]$Expected,
    [string]$FixturePrefix = "hf_v9",
    [string]$MysqlUrl = "",
    [string]$MysqlUser = "",
    [string]$MysqlPassword = "",
    [string]$PostgresUrl = "",
    [string]$PostgresUser = "",
    [string]$PostgresPassword = "",
    [switch]$VerifyOnly
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
if (-not $SharedRepo) {
    $userHome = $env:USERPROFILE
    $settingsFile = Join-Path $userHome ".m2\settings.xml"
    if (Test-Path $settingsFile) {
        $match = [regex]::Match((Get-Content $settingsFile -Raw), "<localRepository>([^<]+)</localRepository>")
        if ($match.Success) { $SharedRepo = $match.Groups[1].Value.Trim() }
    }
    if (-not $SharedRepo) { $SharedRepo = Join-Path $userHome ".m2\repository" }
}
$workDir = Join-Path $repoRoot ".scratch\compat-work"
New-Item -ItemType Directory -Force -Path $workDir | Out-Null
$settings = Join-Path $workDir "settings-shared-repo.xml"
$sharedUri = ([System.Uri]$SharedRepo).AbsoluteUri
if (-not $sharedUri.EndsWith("/")) { $sharedUri = $sharedUri + "/" }
$settingsXml = @"
<settings>
  <mirrors>
    <mirror>
      <id>compat-shared-repo</id>
      <url>$sharedUri</url>
      <mirrorOf>*</mirrorOf>
    </mirror>
  </mirrors>
</settings>
"@
Set-Content -Path $settings -Value $settingsXml -Encoding UTF8

$toolDir = Join-Path $repoRoot "compatibility\v9-tool"
$toolPom = Join-Path $toolDir "pom.xml"
$toolRepo = $HoldfastRepo
Write-Host "Building v9 fixture tool against isolated repo: $HoldfastRepo"
& $MavenCmd -B -f $toolPom -s $settings "-Dmaven.repo.local=$toolRepo" -DskipTests package
if ($LASTEXITCODE -ne 0) { throw "v9 fixture tool build failed" }
$classpathFile = Join-Path $workDir "v9-classpath.txt"
& $MavenCmd -B -f $toolPom -s $settings "-Dmaven.repo.local=$toolRepo" "dependency:build-classpath" "-Dmdep.outputFile=$classpathFile"
if ($LASTEXITCODE -ne 0) { throw "v9 fixture tool classpath failed" }
$classpath = (Get-Content $classpathFile -Raw).Trim()
$jar = Get-ChildItem (Join-Path $toolDir "target") -Filter "holdfast-v9-fixture-tool-*.jar" |
    Where-Object { $_.Name -notmatch "original|sources|javadoc" } | Select-Object -First 1
if (-not $jar) { throw "v9 fixture tool jar not found" }
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME "bin\java.exe" } else { "java" }

function Invoke-V9Tool {
    param([string[]]$ToolArgs)
    $previousEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $output = & $java -cp "$($jar.FullName);$classpath" io.github.ggbnffj.compatibility.v9.V9FixtureMain @ToolArgs 2>&1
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

$databases = @()
if ($MysqlUrl) {
    $databases += @{ Name = "mysql"; Url = $MysqlUrl; User = $MysqlUser; Password = $MysqlPassword }
}
if ($PostgresUrl) {
    $databases += @{ Name = "postgresql"; Url = $PostgresUrl; User = $PostgresUser; Password = $PostgresPassword }
}
if ($databases.Count -eq 0) { throw "provide -MysqlUrl or -PostgresUrl" }

foreach ($database in $databases) {
    $common = @("--dialect", $database.Name, "--url", $database.Url, "--prefix", $FixturePrefix)
    if ($database.User) { $common += @("--user", $database.User) }
    if ($database.Password) { $common += @("--password", $database.Password) }
    if (-not $VerifyOnly) {
        $first = Invoke-V9Tool ($common + @("--mode", "generate", "--seed", $Seed, "--expected", $Expected))
        $digestOne = [regex]::Match($first, "digest=([0-9a-f]+)")
        $digestOneText = (Invoke-V9Tool ($common + @("--mode", "digest")))
        $digestOneValue = [regex]::Match($digestOneText, "digest=([0-9a-f]+)").Groups[1].Value
        $second = Invoke-V9Tool ($common + @("--mode", "generate", "--seed", $Seed, "--expected", $Expected))
        $digestTwoText = (Invoke-V9Tool ($common + @("--mode", "digest")))
        $digestTwoValue = [regex]::Match($digestTwoText, "digest=([0-9a-f]+)").Groups[1].Value
        if (-not $digestOneValue -or $digestOneValue -ne $digestTwoValue) {
            throw "fixture digest mismatch for $($database.Name): $digestOneValue vs $digestTwoValue"
        }
        Write-Host "REPEATABLE dialect=$($database.Name) prefix=$FixturePrefix digest=$digestOneValue"
    } else {
        Invoke-V9Tool ($common + @("--mode", "verify", "--expected", $Expected)) | Out-Null
    }
}
Write-Host "V9 FIXTURES OK"
