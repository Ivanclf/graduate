param(
    [string]$OutputDirectory = "",
    [string]$DataDirectory = "",
    [string]$Label = "windows",
    [string]$RunId = "",
    [int]$Rounds = 7,
    [switch]$AllowDirty
)

# OutputDirectory is the evidence base: every invocation writes a fresh run-* child and
# atomically updates latest.txt in the base only after the run's validation succeeds.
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
$invariant = [Globalization.CultureInfo]::InvariantCulture
$outputBase = [System.IO.Path]::GetFullPath($OutputDirectory)
$dataDir = [System.IO.Path]::GetFullPath($DataDirectory)

function Invoke-NativeLogged {
    param([Parameter(Mandatory)][string]$FilePath, [Parameter(Mandatory)][string[]]$ArgumentList,
        [Parameter(Mandatory)][string]$LogPath)
    # Windows PowerShell 5.1 turns redirected native stderr into a terminating error while
    # ErrorActionPreference is Stop. Redirect under Continue and return the real exit code.
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & $FilePath @ArgumentList 2>&1 | ForEach-Object { [string]$_ } |
            Set-Content -LiteralPath $LogPath -Encoding UTF8
        return $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previous
    }
}

function Invoke-NativeCaptured {
    param([Parameter(Mandatory)][string]$FilePath, [Parameter(Mandatory)][string[]]$ArgumentList)
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $output = ((& $FilePath @ArgumentList 2>$null | Out-String).Trim())
        $code = $LASTEXITCODE
        if ($code -ne 0) {
            throw "native command failed with exit $code`: $FilePath $($ArgumentList -join ' ')"
        }
        return $output
    } finally {
        $ErrorActionPreference = $previous
    }
}

$commit = Invoke-NativeCaptured -FilePath "git" -ArgumentList @("-C", $projectRoot, "rev-parse", "HEAD")
$trackedDirty = Invoke-NativeCaptured -FilePath "git" -ArgumentList @(
    "-C", $projectRoot, "status", "--porcelain", "--untracked-files=no")
$allDirty = Invoke-NativeCaptured -FilePath "git" -ArgumentList @(
    "-C", $projectRoot, "status", "--porcelain", "--untracked-files=all")
if ($allDirty.Length -gt 0 -and -not $AllowDirty) {
    [Console]::Error.WriteLine("T10 final evidence requires a clean nonignored working tree. " +
        "Commit the tracked inputs or pass -AllowDirty only for exploratory runs.")
    exit 2
}

function Assert-IgnoredOrOutsideRepository([string]$Path, [string]$Name) {
    $full = [System.IO.Path]::GetFullPath($Path)
    if (-not $full.StartsWith($projectRoot + [System.IO.Path]::DirectorySeparatorChar,
            [StringComparison]::OrdinalIgnoreCase)) {
        return
    }
    $relative = $full.Substring($projectRoot.Length + 1).Replace('\', '/')
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & git -C $projectRoot check-ignore -q -- $relative
        $code = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previous
    }
    if ($code -ne 0) {
        throw "$Name must be outside the repository or git-ignored, otherwise the benchmark's own output makes the working tree dirty: $full"
    }
}

# The Java benchmark re-checks git cleanliness after this script creates its run
# directories, so output/data inside the repository must be ignored up front.
Assert-IgnoredOrOutsideRepository $outputBase "OutputDirectory"
Assert-IgnoredOrOutsideRepository $dataDir "DataDirectory"

if ([System.IO.File]::Exists($outputBase)) {
    throw "OutputDirectory is a file, not a directory: $outputBase"
}

function New-EvidenceRunDirectory([string]$BaseDirectory) {
    for ($attempt = 0; $attempt -lt 32; $attempt++) {
        $name = "run-" + [DateTime]::UtcNow.ToString("yyyyMMddTHHmmssfffZ", $invariant) + "-" + ([Guid]::NewGuid().ToString("N")).Substring(0, 8)
        $candidate = Join-Path $BaseDirectory $name
        if (-not (Test-Path -LiteralPath $candidate)) {
            [void][System.IO.Directory]::CreateDirectory($candidate)
            return @{ BaseDirectory = $BaseDirectory; RunDirectoryName = $name; RunDirectory = $candidate }
        }
    }
    throw "could not allocate a unique run directory below $BaseDirectory"
}

function Set-LatestEvidencePointer([string]$BaseDirectory, [string]$RunDirectoryName) {
    $latestPath = Join-Path $BaseDirectory "latest.txt"
    $temporaryPath = Join-Path $BaseDirectory (".latest.txt." + [Guid]::NewGuid().ToString("N") + ".tmp")
    if ([System.IO.Directory]::Exists($latestPath)) {
        throw "latest.txt is a directory, refusing to replace it: $latestPath"
    }
    $bytes = ([System.Text.UTF8Encoding]::new($false)).GetBytes($RunDirectoryName + "`n")
    $stream = [System.IO.File]::Open($temporaryPath, [System.IO.FileMode]::CreateNew,
        [System.IO.FileAccess]::Write, [System.IO.FileShare]::None)
    try {
        $stream.Write($bytes, 0, $bytes.Length)
        $stream.Flush($true)
    } finally {
        $stream.Dispose()
    }
    try {
        if ([System.IO.File]::Exists($latestPath)) {
            # File.Replace is atomic and never unlinks the old pointer before installing
            # the new one. Move-Item -Force on PowerShell 5.1 deletes the destination first.
            [System.IO.File]::Replace($temporaryPath, $latestPath, [NullString]::Value, $true)
        } else {
            try {
                [System.IO.File]::Move($temporaryPath, $latestPath)
            } catch [System.IO.IOException] {
                if (-not [System.IO.File]::Exists($latestPath)) { throw }
                [System.IO.File]::Replace($temporaryPath, $latestPath, [NullString]::Value, $true)
            }
        }
    } finally {
        if ([System.IO.File]::Exists($temporaryPath)) {
            [System.IO.File]::Delete($temporaryPath)
        }
    }
}

[void][System.IO.Directory]::CreateDirectory($outputBase)
$runInfo = New-EvidenceRunDirectory $outputBase
$resultDir = $runInfo.RunDirectory
$runDirectoryName = $runInfo.RunDirectoryName
[void][System.IO.Directory]::CreateDirectory($dataDir)

$maven = (Get-Command mvn -ErrorAction Stop).Source
$sourceJar = Join-Path $projectRoot "mq/target/mq-0.0.1-SNAPSHOT.jar"
$jar = Join-Path $resultDir "executed-mq-t10.jar"
$packageLog = Join-Path $resultDir "package.log"
$runLog = Join-Path $resultDir "run.log"

function Write-ExitCode([string]$Path, [int]$Code) {
    [System.IO.File]::WriteAllText($Path, [string]$Code)
}

function Enter-MqBuildLock {
    $lockDirectory = Join-Path $projectRoot "experiments"
    [void][System.IO.Directory]::CreateDirectory($lockDirectory)
    $lockPath = Join-Path $lockDirectory ".mq-build.lock"
    $deadline = [DateTime]::UtcNow.AddMinutes(10)
    while ($true) {
        try {
            return [System.IO.File]::Open($lockPath, [System.IO.FileMode]::OpenOrCreate,
                [System.IO.FileAccess]::ReadWrite, [System.IO.FileShare]::None)
        } catch [System.IO.IOException] {
            if ([DateTime]::UtcNow -ge $deadline) {
                throw "timed out waiting for the shared MQ build lock: $lockPath"
            }
            Start-Sleep -Milliseconds 100
        }
    }
}

$packageExit = 0
$buildLock = Enter-MqBuildLock
try {
    $packageExit = Invoke-NativeLogged -FilePath $maven -ArgumentList @(
        "-o", "-B", "-ntp", "-f", (Join-Path $projectRoot "mq/pom.xml"),
        "-DskipTests", "clean", "package") -LogPath $packageLog
    Write-ExitCode (Join-Path $resultDir "package.exit.txt") $packageExit
    if ($packageExit -eq 0) {
        if (-not (Test-Path -LiteralPath $sourceJar -PathType Leaf)) {
            throw "packaged benchmark jar not found after packaging: $sourceJar"
        }
        $sourceHashBefore = (Get-FileHash -LiteralPath $sourceJar -Algorithm SHA256).Hash.ToLowerInvariant()
        [System.IO.File]::Copy($sourceJar, $jar, $true)
        $sourceHashAfter = (Get-FileHash -LiteralPath $sourceJar -Algorithm SHA256).Hash.ToLowerInvariant()
        $archivedHash = (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($sourceHashBefore -ne $sourceHashAfter -or $archivedHash -ne $sourceHashAfter) {
            throw "mq jar changed while being archived for T10; refusing mixed-version evidence"
        }
    }
} finally {
    $buildLock.Dispose()
}
if ($packageExit -ne 0) {
    [Console]::Error.WriteLine("mq packaging failed with exit $packageExit; see $packageLog")
    exit $packageExit
}
if (-not (Test-Path -LiteralPath $jar -PathType Leaf)) {
    throw "archived benchmark jar not found after packaging: $jar"
}
$jarDigest = (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash.ToLowerInvariant()
$javaVersionLine = ((Invoke-NativeCaptured -FilePath "java" -ArgumentList @("--version")) -split "`r?`n")[0]
$mavenVersionLine = ((Invoke-NativeCaptured -FilePath $maven -ArgumentList @("--version")) -split "`r?`n")[0]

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
executed_artifact=executed-mq-t10.jar (archived from mq/target/mq-0.0.1-SNAPSHOT.jar in this invocation)
source_broker_jar=mq/target/mq-0.0.1-SNAPSHOT.jar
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
$runExit = Invoke-NativeLogged -FilePath "java" -ArgumentList $benchmarkArgs -LogPath $runLog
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
Set-LatestEvidencePointer $outputBase $runDirectoryName
Get-Content -LiteralPath $summaryPath
exit 0
