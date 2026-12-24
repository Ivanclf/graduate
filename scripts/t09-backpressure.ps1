param(
    [string]$OutputDirectory = "",
    [switch]$SkipPackage
)

$ErrorActionPreference = "Stop"
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
if ([string]::IsNullOrWhiteSpace($OutputDirectory)) {
    $OutputDirectory = Join-Path $projectRoot "experiments/T09-evidence/acceptance"
}
$resultDir = [System.IO.Path]::GetFullPath($OutputDirectory)
[System.IO.Directory]::CreateDirectory($resultDir) | Out-Null
$runId = [Guid]::NewGuid().ToString("N")
$derivedFiles = @(
    "summary.txt", "samples-memory.csv", "samples-storage.csv", "progress-memory.csv",
    "progress-storage.csv", "broker-memory.log", "broker-storage.log", "driver.log",
    "driver.exit.txt", "package.log", "package.exit.txt", "invocation.txt"
)
foreach ($name in $derivedFiles) {
    $candidate = Join-Path $resultDir $name
    if (Test-Path -LiteralPath $candidate -PathType Leaf) {
        Remove-Item -LiteralPath $candidate -Force
    }
}
$resultDirForMaven = $resultDir.Replace('\', '/')
$jar = Join-Path $projectRoot "mq/target/mq-0.0.1-SNAPSHOT.jar"
$driverLog = Join-Path $resultDir "driver.log"
$packageLog = Join-Path $resultDir "package.log"
$maven = (Get-Command mvn -ErrorAction Stop).Source

function Write-ExitCode([string]$Path, [int]$Code) {
    [System.IO.File]::WriteAllText($Path, [string]$Code)
}

if (-not $SkipPackage) {
    & $maven -o -B -ntp -f (Join-Path $projectRoot "mq/pom.xml") -DskipTests package *> $packageLog
    $packageExit = $LASTEXITCODE
    Write-ExitCode (Join-Path $resultDir "package.exit.txt") $packageExit
    if ($packageExit -ne 0) {
        [Console]::Error.WriteLine("mq packaging failed with exit $packageExit; see $packageLog")
        exit $packageExit
    }
}
if (-not (Test-Path -LiteralPath $jar -PathType Leaf)) {
    throw "packaged broker jar not found: $jar (omit -SkipPackage or build mq first)"
}
$commit = (& git -C $projectRoot rev-parse HEAD 2>$null | Out-String).Trim()
$dirty = (& git -C $projectRoot status --porcelain --untracked-files=no 2>$null | Out-String).Trim()
$jarDigest = (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash.ToLowerInvariant()
$previousPreference = $ErrorActionPreference
$ErrorActionPreference = "Continue"
$javaVersionLine = (& java --version | Select-Object -First 1 | Out-String).Trim()
$mavenVersionLine = (& $maven --version | Select-Object -First 1 | Out-String).Trim()
$ErrorActionPreference = $previousPreference

[System.IO.File]::WriteAllText((Join-Path $resultDir "invocation.txt"), @"
started_utc=$([DateTime]::UtcNow.ToString('o'))
run_id=$runId
commit=$commit
working_tree_dirty=$([bool]($dirty.Length -gt 0))
jar_sha256=$jarDigest
java_version=$javaVersionLine
maven_version=$mavenVersionLine
scenarios=memory (slow manual-ack prefetch=1, non-durable 256 KiB messages); storage (durable persistent 64 KiB messages, small segments)
broker_jar=mq/target/mq-0.0.1-SNAPSHOT.jar
broker_xmx=-Xmx128m
note=Real RabbitMQ Java client against separately packaged broker JVM; no simulated confirms or deliveries.
"@)
& $maven -o -B -ntp -f (Join-Path $projectRoot "client/pom.xml") `
    "-Dtest=T09BackpressureAcceptanceTest" `
    "-Dmq.t09.acceptance=true" `
    "-Dmq.t09.run.id=$runId" `
    "-Dmq.t09.result.dir=$resultDirForMaven" `
    "-Dmq.t09.broker.jar=$jar" `
    test *> $driverLog
$driverExit = $LASTEXITCODE
Write-ExitCode (Join-Path $resultDir "driver.exit.txt") $driverExit
if ($driverExit -ne 0) {
    [Console]::Error.WriteLine("T09 acceptance driver failed with exit $driverExit; see $driverLog")
    if (Test-Path -LiteralPath $driverLog -PathType Leaf) {
        Get-Content -LiteralPath $driverLog -Tail 35 | ForEach-Object { [Console]::Error.WriteLine($_) }
    }
    exit $driverExit
}
$summaryPath = Join-Path $resultDir "summary.txt"
if (-not (Test-Path -LiteralPath $summaryPath -PathType Leaf)) {
    [Console]::Error.WriteLine("driver exited 0 but wrote no summary.txt for run $runId")
    exit 1
}
$summary = Get-Content -LiteralPath $summaryPath -Raw
$hasRunId = $summary -match ("(?m)^run_id=" + [regex]::Escape($runId) + "($|\r?$)")
$hasJar = $summary -match ("(?m)^jar_sha256=" + [regex]::Escape($jarDigest) + "($|\r?$)")
$hasPassed = $summary -match "(?m)^all_scenarios_passed=true($|\r?$)"
if (-not ($hasRunId -and $hasJar -and $hasPassed)) {
    [Console]::Error.WriteLine("summary.txt does not bind this run/jar or does not report all scenarios passed")
    exit 1
}
Get-Content -LiteralPath $summaryPath
exit 0
