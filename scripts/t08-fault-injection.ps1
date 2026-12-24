param(
    [ValidateRange(1, 1000)]
    [int]$Cycles = 100,
    [long]$Seed = 20261224,
    [string]$OutputDirectory = "",
    [switch]$SkipPackage
)

$ErrorActionPreference = "Stop"
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
if ([string]::IsNullOrWhiteSpace($OutputDirectory)) {
    $OutputDirectory = Join-Path $projectRoot "experiments/T08-evidence/fault-injection-$Cycles"
}
$resultDir = [System.IO.Path]::GetFullPath($OutputDirectory)
[System.IO.Directory]::CreateDirectory($resultDir) | Out-Null
$runId = [Guid]::NewGuid().ToString("N")
$derivedFiles = @(
    "cycles.csv", "deliveries.csv", "confirms.csv", "summary.txt", "broker.log",
    "fault-driver.log", "fault-driver.exit.txt", "package.log", "package.exit.txt", "invocation.txt"
)
foreach ($name in $derivedFiles) {
    $candidate = Join-Path $resultDir $name
    if (Test-Path -LiteralPath $candidate -PathType Leaf) {
        Remove-Item -LiteralPath $candidate -Force
    }
}
$resultDirForMaven = $resultDir.Replace('\', '/')
$jar = Join-Path $projectRoot "mq/target/mq-0.0.1-SNAPSHOT.jar"
$driverLog = Join-Path $resultDir "fault-driver.log"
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
jar_sha256=$jarDigest
java_version=$javaVersionLine
maven_version=$mavenVersionLine
cycles=$Cycles
seed=$Seed
broker_jar=mq/target/mq-0.0.1-SNAPSHOT.jar
note=One fresh broker JVM per verification and one real OS force-kill per completed cycle.
"@)
& $maven -o -B -ntp -f (Join-Path $projectRoot "client/pom.xml") `
    "-Dtest=T08CrashRecoveryFaultInjectionTest" `
    "-Dmq.t08.fault.cycles=$Cycles" `
    "-Dmq.t08.seed=$Seed" `
    "-Dmq.t08.run.id=$runId" `
    "-Dmq.t08.result.dir=$resultDirForMaven" `
    "-Dmq.t08.broker.jar=$jar" `
    test *> $driverLog
$driverExit = $LASTEXITCODE
Write-ExitCode (Join-Path $resultDir "fault-driver.exit.txt") $driverExit
if ($driverExit -ne 0) {
    [Console]::Error.WriteLine("fault-injection driver failed with exit $driverExit; see $driverLog")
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
Get-Content -LiteralPath $summaryPath
exit 0
