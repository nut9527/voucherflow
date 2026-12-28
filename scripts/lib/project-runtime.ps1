# 始终从当前脚本定位仓库，避免在调用者的工作目录或 scripts 下生成数据。
function Get-VfProjectRoot {
    $root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
    foreach ($marker in 'pom.xml', 'compose.yaml') {
        if (!(Test-Path -LiteralPath (Join-Path $root $marker) -PathType Leaf)) {
            throw "Missing project file: $marker"
        }
    }
    return $root
}

# 读取项目 .env 中的 VF_ 配置项，供脚本显式传递给目标进程。
function Get-LocalSettings {
    $envPath = Join-Path (Get-VfProjectRoot) '.env'
    if (!(Test-Path -LiteralPath $envPath)) { throw 'Run scripts/ops/setup-local.ps1 first.' }
    $settings = @{}
    foreach ($line in [IO.File]::ReadAllLines($envPath)) {
        $line = $line.Trim()
        if (!$line -or $line.StartsWith('#')) { continue }
        if ($line -notmatch '^(VF_[A-Z0-9_]+)=(.*)$') { throw 'Invalid .env entry; expected VF_KEY=value.' }
        $settings[$Matches[1]] = $Matches[2]
    }
    return $settings
}

# 构造项目内 Compose 调用参数，统一环境文件、配置路径和项目名称。
function Get-ProjectComposeArguments {
    param(
        [string[]]$ComposeFiles = @('compose.yaml'),
        [ValidatePattern('^[a-z0-9][a-z0-9_-]{0,62}$')][string]$Project = 'voucherflow-local'
    )
    $root = Get-VfProjectRoot
    $arguments = @('compose', '--project-directory', $root, '--env-file', (Join-Path $root '.env'), '-p', $Project)
    foreach ($file in $ComposeFiles) {
        $path = [IO.Path]::GetFullPath([IO.Path]::Combine($root, $file))
        if (!$path.StartsWith($root + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase) -or
                !(Test-Path -LiteralPath $path -PathType Leaf)) {
            throw 'Compose files must exist inside this project.'
        }
        $arguments += @('-f', $path)
    }
    return $arguments
}

# 将 Maven 仓库和临时目录限定在项目内，并统一校验测试报告。
function Invoke-ProjectMaven {
    param(
        [Parameter(Mandatory)][string[]]$MavenArguments,
        [hashtable]$Environment = @{}
    )

    $projectRoot = Get-VfProjectRoot
    $localRoot = Join-Path $projectRoot '.local'
    $runtime = @{
        MAVEN_USER_HOME = Join-Path $localRoot 'maven-user'
        TEMP = Join-Path $localRoot 'tmp'
        TMP = Join-Path $localRoot 'tmp'
    }
    $repository = Join-Path $localRoot 'm2'
    $javaHome = Join-Path $localRoot 'java-user'
    New-Item -ItemType Directory -Force -Path $repository, $runtime.MAVEN_USER_HOME, $runtime.TEMP, $javaHome | Out-Null
    $runtime.MAVEN_OPTS = (@($env:MAVEN_OPTS, ('-Djava.io.tmpdir="{0}"' -f $runtime.TEMP)) | Where-Object { $_ }) -join ' '
    # 先清除继承的业务配置，再注入本次调用明确指定的环境变量。
    foreach ($entry in Get-ChildItem Env:VF_*) { $runtime[$entry.Name] = $null }
    foreach ($name in $Environment.Keys) { $runtime[$name] = $Environment[$name] }

    # 只临时调整当前进程环境，Maven 退出后恢复调用前的值。
    $original = @{}
    foreach ($name in $runtime.Keys) {
        $original[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
    }
    $setProcessVariable = {
        param([string]$VariableName, $Value)
        if ($null -eq $Value) {
            # PowerShell 可将传入 .NET 的 null 转成空字符串，Spring 会将空值当作显式配置。
            Remove-Item -LiteralPath "Env:$VariableName" -ErrorAction SilentlyContinue
        } else {
            [Environment]::SetEnvironmentVariable($VariableName, $Value, 'Process')
        }
    }

    Push-Location $projectRoot
    try {
        foreach ($name in $runtime.Keys) {
            & $setProcessVariable $name $runtime[$name]
        }
        & (Join-Path $projectRoot 'mvnw.cmd') --batch-mode --no-transfer-progress "-Dmaven.repo.local=$repository" @MavenArguments | Out-Host
        $exitCode = $LASTEXITCODE
    }
    finally {
        Pop-Location
        foreach ($name in $original.Keys) {
            & $setProcessVariable $name $original[$name]
        }
    }

    return $exitCode
}

# P0 和 P1 单独编译 GatewayHttpTransport，编译和运行均需主项目选定的 Jackson 版本。
function Get-VfGatewayClasspath {
    param([Parameter(Mandatory)][string]$WorkDirectory)
    $file = Join-Path $WorkDirectory 'gateway-classpath.txt'
    $code = Invoke-ProjectMaven -MavenArguments @(
        '-o', 'dependency:build-classpath', '-DincludeArtifactIds=jackson-core,jackson-databind,jackson-annotations',
        "-Dmdep.outputFile=$file"
    )
    if ($code -ne 0) { throw 'Cannot resolve gateway dependencies from the project Maven cache.' }
    return [IO.File]::ReadAllText($file).Trim()
}

# 检查报告生成时间、执行数量及失败与跳过计数，避免旧报告掩盖本轮结果。
function Assert-ProjectTestReports {
    param(
        [Parameter(Mandatory)][string]$Directory,
        [string]$Pattern = 'TEST-*.xml',
        [datetime]$NotBeforeUtc = [datetime]::MinValue
    )
    $reports = @(Get-ChildItem -LiteralPath $Directory -Filter $Pattern -File -ErrorAction Stop)
    if (!$reports.Count) { throw "No test reports in $Directory matching $Pattern" }
    $total = 0
    foreach ($report in $reports) {
        if ($report.LastWriteTimeUtc -lt $NotBeforeUtc) { throw "Stale test report: $($report.Name)" }
        [xml]$result = Get-Content -LiteralPath $report.FullName -Raw
        $suite = $result.testsuite
        if (!$suite -or [int]$suite.tests -eq 0 -or
                [int]$suite.failures + [int]$suite.errors + [int]$suite.skipped -ne 0) {
            throw "Incomplete or failed tests: $($report.Name)"
        }
        $total += [int]$suite.tests
    }
    Write-Host "Verified $total tests: $Directory"
    return $total
}
