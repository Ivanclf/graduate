param(
    [string]$OutputDirectory = "",
    [string]$DataDirectory = "",
    [string]$Label = "windows",
    [string]$RunId = "",
    [int]$Rounds = 7,
    [switch]$AllowDirty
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

$commit = (& git -C $projectRoot rev-parse HEAD 2>$null | Out-String).Trim()
$trackedDirty = (& git -C $projectRoot status --porcelain --untracked-files=no 2>$null | Out-String).Trim()
$allDirty = (& git -C $projectRoot status --porcelain --untracked-files=all 2>$null | Out-String).Trim()
if ($allDirty.Length -gt 0 -and -not $AllowDirty) {
    [Console]::Error.WriteLine("T10 final evidence requires a clean nonignored working tree. " +
        "Commit the tracked inputs or pass -AllowDirty only for exploratory runs.")
    exit 2
}

$derivedFiles = @(
    "summary.txt", "raw-rounds.csv", "summary.csv", "latency-samples.csv", "metadata.txt",
    "run.log", "package.log", "invocation.txt", "package.exit.txt", "run.exit.txt"
)
foreach ($name in $derivedFiles) {
    $candidate = Join-Path $resultDir $name
    if (Test-Path -LiteralPath $candidate -PathType Leaf) {
        Remove-Item -LiteralPath $candidate -Force
    }
}

$maven = (Get-Command mvn -ErrorAction Stop).Source
$jar = Join-Path $projectRoot "mq/target/mq-0.0.1-SNAPSHOT.jar"
$packageLog = Join-Path $resultDir "package.log"
$runLog = Join-Path $resultDir "run.log"

function Write-ExitCode([string]$Path, [int]$Code) {
    [System.IO.File]::WriteAllText($Path, [string]$Code)
}

& $maven -o -B -ntp -f (Join-Path $projectRoot "mq/pom.xml") -DskipTests package *> $packageLog
$packageExit = $LASTEXITCODE
Write-ExitCode (Join-Path $resultDir "package.exit.txt") $packageExit
if ($packageExit -ne 0) {
    [Console]::Error.WriteLine("mq packaging failed with exit $packageExit; see $packageLog")
    exit $packageExit
}
if (-not (Test-Path -LiteralPath $jar -PathType Leaf)) {
    throw "packaged benchmark jar not found after packaging: $jar"
}
$jarDigest = (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash.ToLowerInvariant()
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
executed_jar_sha256=$jarDigest
java_options=-Xms1g -Xmx1g
java_version=$javaVersionLine
maven_version=$mavenVersionLine
entrypoint=com.project.mq.benchmark.SendPathBenchmark
launcher=org.springframework.boot.loader.launch.PropertiesLauncher via -Dloader.main
executed_artifact=mq/target/mq-0.0.1-SNAPSHOT.jar (packaged in this invocation)
data_directory=$dataDir
note=Real loopback TCP with Netty; copy and FileRegion frame paths; process and server-thread CPU measured for each timed round.
"@)

$benchmarkArgs = @(
    "-Xms1g", "-Xmx1g",
    "-Dloader.main=com.project.mq.benchmark.SendPathBenchmark",
    "-cp", $jar,
    "org.springframework.boot.loader.launch.PropertiesLauncher",
    "--output", $resultDir,
    "--data", $dataDir,
    "--label", $Label,
    "--run-id", $RunId,
    "--rounds", [string]$Rounds
)
if ($AllowDirty) {
    $benchmarkArgs += "--allow-dirty"
}
& java @benchmarkArgs *> $runLog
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
$metadataPath = Join-Path $resultDir "metadata.txt"
foreach ($required in @("summary.txt", "metadata.txt", "raw-rounds.csv", "summary.csv", "latency-samples.csv")) {
    if (-not (Test-Path -LiteralPath (Join-Path $resultDir $required) -PathType Leaf)) {
        [Console]::Error.WriteLine("benchmark exited 0 but did not write $required")
        exit 1
    }
}
$summary = Get-Content -LiteralPath $summaryPath -Raw
$metadata = Get-Content -LiteralPath $metadataPath -Raw
$hasRunId = $summary -match ("(?m)^run_id=" + [regex]::Escape($RunId) + "($|\r?$)")
$hasCompleted = $summary -match "(?m)^all_configurations_completed=true($|\r?$)"
if (-not ($hasRunId -and $hasCompleted)) {
    [Console]::Error.WriteLine("summary.txt does not bind this run or does not report all configurations completed")
    exit 1
}
if ($metadata -notmatch ("(?m)^run_id=" + [regex]::Escape($RunId) + "($|\r?$)")) {
    [Console]::Error.WriteLine("metadata.txt does not bind run_id=$RunId")
    exit 1
}
if ($metadata -notmatch ("(?m)^gitCommit=" + [regex]::Escape($commit) + "($|\r?$)")) {
    [Console]::Error.WriteLine("metadata.txt does not bind the current commit")
    exit 1
}
if (($metadata -notmatch "(?m)^runtimeArtifactKind=jar($|\r?$)") -or
    ($metadata -notmatch ("(?m)^runtimeArtifactSha256=" + [regex]::Escape($jarDigest) + "($|\r?$)"))) {
    [Console]::Error.WriteLine("metadata.txt does not bind the executed jar SHA-256")
    exit 1
}
if ($metadata -notmatch "(?m)^process_cpu_available=true($|\r?$)") {
    [Console]::Error.WriteLine("metadata does not confirm available process CPU evidence")
    exit 1
}
if ((-not $AllowDirty) -and ($metadata -match "(?m)^gitWorkingTreeDirty=(true|unavailable)($|\r?$)")) {
    [Console]::Error.WriteLine("metadata reports unclean or unavailable working-tree provenance")
    exit 1
}

function Read-Counter([string]$Text, [string]$Name) {
    $match = [regex]::Match($Text, "(?m)^" + [regex]::Escape($Name) + "=(\d+)\r?$")
    if (-not $match.Success) { return -1L }
    return [long]$match.Groups[1].Value
}
$expectedRoundRows = Read-Counter $summary "expected_round_rows"
$observedRoundRows = Read-Counter $summary "observed_round_rows"
$expectedSummaryRows = Read-Counter $summary "expected_summary_rows"
$observedSummaryRows = Read-Counter $summary "observed_summary_rows"
$expectedMessages = Read-Counter $summary "expected_validated_messages"
$observedMessages = Read-Counter $summary "observed_validated_messages"
$rawRows = ([System.IO.File]::ReadAllLines((Join-Path $resultDir "raw-rounds.csv"))).Length - 1
$summaryRows = ([System.IO.File]::ReadAllLines((Join-Path $resultDir "summary.csv"))).Length - 1
$sampleRows = ([System.IO.File]::ReadAllLines((Join-Path $resultDir "latency-samples.csv"))).Length - 1
if ($expectedRoundRows -le 0 -or $expectedRoundRows -ne $observedRoundRows -or $rawRows -ne $expectedRoundRows) {
    [Console]::Error.WriteLine("raw-rounds.csv row count does not match the expected measured matrix")
    exit 1
}
if ($expectedSummaryRows -le 0 -or $expectedSummaryRows -ne $observedSummaryRows -or $summaryRows -ne $expectedSummaryRows) {
    [Console]::Error.WriteLine("summary.csv row count does not match the expected configuration matrix")
    exit 1
}
if ($expectedMessages -le 0 -or $expectedMessages -ne $observedMessages -or $sampleRows -ne $expectedMessages) {
    [Console]::Error.WriteLine("latency-samples.csv row count does not match validated messages")
    exit 1
}
Get-Content -LiteralPath $summaryPath
exit 0
