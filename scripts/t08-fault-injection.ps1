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
        Write-Error "mq packaging failed with exit $packageExit; see $packageLog"
        exit $packageExit
    }
}
if (-not (Test-Path -LiteralPath $jar -PathType Leaf)) {
    throw "packaged broker jar not found: $jar (omit -SkipPackage or build mq first)"
}

[System.IO.File]::WriteAllText((Join-Path $resultDir "invocation.txt"), @"
started_utc=$([DateTime]::UtcNow.ToString('o'))
cycles=$Cycles
seed=$Seed
broker_jar=$jar
note=One fresh broker JVM per verification and one real OS force-kill per completed cycle.
"@)
& $maven -o -B -ntp -f (Join-Path $projectRoot "client/pom.xml") `
    "-Dtest=T08CrashRecoveryFaultInjectionTest" `
    "-Dmq.t08.fault.cycles=$Cycles" `
    "-Dmq.t08.seed=$Seed" `
    "-Dmq.t08.result.dir=$resultDirForMaven" `
    "-Dmq.t08.broker.jar=$jar" `
    test *> $driverLog
$driverExit = $LASTEXITCODE
Write-ExitCode (Join-Path $resultDir "fault-driver.exit.txt") $driverExit
Get-Content -LiteralPath (Join-Path $resultDir "summary.txt") -ErrorAction SilentlyContinue
if ($driverExit -ne 0) {
    Write-Error "fault-injection driver failed with exit $driverExit; see $driverLog"
}
exit $driverExit
