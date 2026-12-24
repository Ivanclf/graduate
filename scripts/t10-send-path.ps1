param(
    [string]$OutputDirectory = "",
    [string]$DataDirectory = "",
    [string]$Label = "windows",
    [string]$RunId = "",
    [int]$Rounds = 5,
    [switch]$SkipPackage
)

$ErrorActionPreference = "Stop"
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
if ([string]::IsNullOrWhiteSpace($OutputDirectory)) {
    $OutputDirectory = Join-Path $projectRoot "experiments/T10-evidence/windows"
}
if ([string]::IsNullOrWhiteSpace($DataDirectory)) {
    $DataDirectory = Join-Path $projectRoot "experiments/T10-work/windows-data"
}
if ([string]::IsNullOrWhiteSpace($RunId)) {
    $RunId = [Guid]::NewGuid().ToString("N")
}
$resultDir = [System.IO.Path]::GetFullPath($OutputDirectory)
$dataDir = [System.IO.Path]::GetFullPath($DataDirectory)
[System.IO.Directory]::CreateDirectory($resultDir) | Out-Null
[System.IO.Directory]::CreateDirectory($dataDir) | Out-Null

$derivedFiles = @(
    "summary.txt", "raw-rounds.csv", "summary.csv", "latency-samples.csv", "metadata.txt",
    "run.log", "package.log", "classpath.log", "invocation.txt", "package.exit.txt", "run.exit.txt"
)
foreach ($name in $derivedFiles) {
    $candidate = Join-Path $resultDir $name
    if (Test-Path -LiteralPath $candidate -PathType Leaf) {
        Remove-Item -LiteralPath $candidate -Force
    }
}

$maven = (Get-Command mvn -ErrorAction Stop).Source
$classes = Join-Path $projectRoot "mq/target/classes"
$classpathFile = Join-Path $projectRoot "mq/target/t10-runtime-classpath.txt"
$packageLog = Join-Path $resultDir "package.log"
$classpathLog = Join-Path $resultDir "classpath.log"
$runLog = Join-Path $resultDir "run.log"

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
if (-not (Test-Path -LiteralPath $classes -PathType Container)) {
    throw "compiled classes not found: $classes (omit -SkipPackage or build mq first)"
}

$classpathFileForMaven = $classpathFile.Replace('\', '/')
& $maven -o -B -ntp -f (Join-Path $projectRoot "mq/pom.xml") `
    "-DincludeScope=runtime" "-Dmdep.outputFile=$classpathFileForMaven" `
    dependency:build-classpath *> $classpathLog
if ($LASTEXITCODE -ne 0) {
    [Console]::Error.WriteLine("dependency classpath resolution failed; see $classpathLog")
    exit $LASTEXITCODE
}
$dependencies = (Get-Content -LiteralPath $classpathFile -Raw).Trim()
if ([string]::IsNullOrWhiteSpace($dependencies)) {
    throw "dependency classpath is empty: $classpathFile"
}
$classpath = $classes + ";" + $dependencies

$commit = (& git -C $projectRoot rev-parse HEAD 2>$null | Out-String).Trim()
$trackedDirty = (& git -C $projectRoot status --porcelain --untracked-files=no 2>$null | Out-String).Trim()
$allDirty = (& git -C $projectRoot status --porcelain --untracked-files=all 2>$null | Out-String).Trim()
$jar = Join-Path $projectRoot "mq/target/mq-0.0.1-SNAPSHOT.jar"
$jarDigest = if (Test-Path -LiteralPath $jar -PathType Leaf) {
    (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash.ToLowerInvariant()
} else { "unavailable" }
$previousPreference = $ErrorActionPreference
$ErrorActionPreference = "Continue"
$javaVersionLine = (& java --version | Select-Object -First 1 | Out-String).Trim()
$mavenVersionLine = (& $maven --version | Select-Object -First 1 | Out-String).Trim()
$ErrorActionPreference = $previousPreference

[System.IO.File]::WriteAllText((Join-Path $resultDir "invocation.txt"), @"
started_utc=$([DateTime]::UtcNow.ToString('o'))
run_id=$RunId
label=$Label
rounds=$Rounds
commit=$commit
working_tree_tracked_dirty=$([bool]($trackedDirty.Length -gt 0))
working_tree_any_nonignored_dirty=$([bool]($allDirty.Length -gt 0))
jar_sha256=$jarDigest
java_version=$javaVersionLine
maven_version=$mavenVersionLine
entrypoint=com.project.mq.benchmark.SendPathBenchmark
classpath=compiled classes from this working tree plus Maven-resolved runtime dependencies
data_directory=$dataDir
note=Real loopback TCP with Netty; copy and FileRegion frame paths; process and server-thread CPU measured for each timed round.
"@)

& java -Xms256m -Xmx1g -cp $classpath com.project.mq.benchmark.SendPathBenchmark `
    --output $resultDir --data $dataDir --label $Label --run-id $RunId --rounds $Rounds *> $runLog
$runExit = $LASTEXITCODE
Write-ExitCode (Join-Path $resultDir "run.exit.txt") $runExit
if ($runExit -ne 0) {
    [Console]::Error.WriteLine("T10 benchmark failed with exit $runExit; see $runLog")
    if (Test-Path -LiteralPath $runLog -PathType Leaf) {
        Get-Content -LiteralPath $runLog -Tail 45 | ForEach-Object { [Console]::Error.WriteLine($_) }
    }
    exit $runExit
}
$summaryPath = Join-Path $resultDir "summary.txt"
if (-not (Test-Path -LiteralPath $summaryPath -PathType Leaf)) {
    [Console]::Error.WriteLine("benchmark exited 0 but wrote no summary.txt for run $RunId")
    exit 1
}
$summary = Get-Content -LiteralPath $summaryPath -Raw
$hasRunId = $summary -match ("(?m)^run_id=" + [regex]::Escape($RunId) + "($|\r?$)")
$hasCompleted = $summary -match "(?m)^all_configurations_completed=true($|\r?$)"
if (-not ($hasRunId -and $hasCompleted)) {
    [Console]::Error.WriteLine("summary.txt does not bind this run or does not report all configurations completed")
    exit 1
}
Get-Content -LiteralPath $summaryPath
exit 0
