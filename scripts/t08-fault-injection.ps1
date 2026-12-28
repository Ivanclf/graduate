param(
# The client test uses a fixed 15-minute timeout; 300 cycles is the largest budget
# that reliably fits (observed ~2 s/cycle including JVM start and recovery checks).
[ValidateRange(5, 300)]
[int]$Cycles = 100,
    [long]$Seed = 20261224,
    [string]$OutputDirectory = "",
    [switch]$SkipPackage
)

# OutputDirectory is the evidence base: every invocation writes a fresh run-* child and
# atomically updates latest.txt in the base only after the run's validation succeeds.
$ErrorActionPreference = "Stop"
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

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
if ([string]::IsNullOrWhiteSpace($OutputDirectory)) {
    $OutputDirectory = Join-Path $projectRoot "experiments/T08-evidence/fault-injection-$Cycles"
}
$invariant = [Globalization.CultureInfo]::InvariantCulture
$outputBase = [System.IO.Path]::GetFullPath($OutputDirectory)
if ([System.IO.File]::Exists($outputBase)) {
    throw "OutputDirectory is a file, not a directory: $outputBase"
}
$commit = Invoke-NativeCaptured -FilePath "git" -ArgumentList @("-C", $projectRoot, "rev-parse", "HEAD")
$dirtyTracked = Invoke-NativeCaptured -FilePath "git" -ArgumentList @(
    "-C", $projectRoot, "status", "--porcelain", "--untracked-files=no")
$dirtyAll = Invoke-NativeCaptured -FilePath "git" -ArgumentList @(
    "-C", $projectRoot, "status", "--porcelain", "--untracked-files=all")
[void][System.IO.Directory]::CreateDirectory($outputBase)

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

$runInfo = New-EvidenceRunDirectory $outputBase
$resultDir = $runInfo.RunDirectory
$runDirectoryName = $runInfo.RunDirectoryName
$runId = [Guid]::NewGuid().ToString("N")
$resultDirForMaven = $resultDir.Replace('\', '/')
$sourceJar = Join-Path $projectRoot "mq/target/mq-0.0.1-SNAPSHOT.jar"
$jar = Join-Path $resultDir "executed-mq-t08.jar"
$driverLog = Join-Path $resultDir "fault-driver.log"
$packageLog = Join-Path $resultDir "package.log"
$maven = (Get-Command mvn -ErrorAction Stop).Source

function Write-ExitCode([string]$Path, [int]$Code) {
    [System.IO.File]::WriteAllText($Path, [string]$Code)
}

function Enter-MqBuildLock([string]$LockName = ".mq-build.lock") {
    $lockDirectory = Join-Path $projectRoot "experiments"
    [void][System.IO.Directory]::CreateDirectory($lockDirectory)
    $lockPath = Join-Path $lockDirectory $LockName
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
    if (-not $SkipPackage) {
        $packageExit = Invoke-NativeLogged -FilePath $maven -ArgumentList @(
            "-o", "-B", "-ntp", "-f", (Join-Path $projectRoot "mq/pom.xml"),
            "-DskipTests", "clean", "package") -LogPath $packageLog
        Write-ExitCode (Join-Path $resultDir "package.exit.txt") $packageExit
    }
    if ($packageExit -eq 0) {
        if (-not (Test-Path -LiteralPath $sourceJar -PathType Leaf)) {
            throw "packaged broker jar not found: $sourceJar (omit -SkipPackage or build mq first)"
        }
        $sourceHashBefore = (Get-FileHash -LiteralPath $sourceJar -Algorithm SHA256).Hash.ToLowerInvariant()
        [System.IO.File]::Copy($sourceJar, $jar, $true)
        $sourceHashAfter = (Get-FileHash -LiteralPath $sourceJar -Algorithm SHA256).Hash.ToLowerInvariant()
        $archivedHash = (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($sourceHashBefore -ne $sourceHashAfter -or $archivedHash -ne $sourceHashAfter) {
            throw "mq jar changed while being archived for T08; refusing mixed-version evidence"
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
    throw "archived broker jar not found: $jar"
}
$jarDigest = (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash.ToLowerInvariant()
$javaVersionLine = ((Invoke-NativeCaptured -FilePath "java" -ArgumentList @("--version")) -split "`r?`n")[0]
$mavenVersionLine = ((Invoke-NativeCaptured -FilePath $maven -ArgumentList @("--version")) -split "`r?`n")[0]

[System.IO.File]::WriteAllText((Join-Path $resultDir "invocation.txt"), @"
started_utc=$([DateTime]::UtcNow.ToString('o'))
run_id=$runId
commit=$commit
working_tree_tracked_dirty=$([bool]($dirtyTracked.Length -gt 0))
working_tree_any_nonignored_dirty=$([bool]($dirtyAll.Length -gt 0))
jar_sha256=$jarDigest
java_version=$javaVersionLine
maven_version=$mavenVersionLine
cycles=$Cycles
seed=$Seed
broker_jar=executed-mq-t08.jar
source_broker_jar=mq/target/mq-0.0.1-SNAPSHOT.jar
note=One fresh broker JVM per verification and one real OS force-kill per completed cycle.
"@)
$clientTestLock = Enter-MqBuildLock ".mq-client-test.lock"
try {
    $driverExit = Invoke-NativeLogged -FilePath $maven -ArgumentList @(
        "-o", "-B", "-ntp", "-f", (Join-Path $projectRoot "client/pom.xml"),
        "-Dtest=T08CrashRecoveryFaultInjectionTest",
        "-Dmq.t08.fault.cycles=$Cycles",
        "-Dmq.t08.seed=$Seed",
        "-Dmq.t08.run.id=$runId",
        "-Dmq.t08.result.dir=$resultDirForMaven",
        "-Dmq.t08.broker.jar=$jar",
        "clean", "test") -LogPath $driverLog
} finally {
    $clientTestLock.Dispose()
}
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
$summaryText = Get-Content -LiteralPath $summaryPath -Raw
$hasRunId = $summaryText -match ("(?m)^run_id=" + [regex]::Escape($runId) + "($|\r?$)")
$hasJar = $summaryText -match ("(?m)^jar_sha256=" + [regex]::Escape($jarDigest) + "($|\r?$)")
$hasPassed = $summaryText -match "(?m)^all_cycles_passed=true($|\r?$)"
$hasRequestedCycles = $summaryText -match ("(?m)^requested_cycles=" + $Cycles + "($|\r?$)")
$hasCompletedCycles = $summaryText -match ("(?m)^completed_cycles=" + $Cycles + "($|\r?$)")
$hasForcedKills = $summaryText -match ("(?m)^experimental_forced_kills=" + $Cycles + "($|\r?$)")
$hasInflightCycles = $summaryText -match "(?m)^inflight_publish_cycles=[1-9][0-9]*($|\r?$)"
$hasInflightUnconfirmed = $summaryText -match "(?m)^inflight_unconfirmed_cycles=[1-9][0-9]*($|\r?$)"
if (-not ($hasRunId -and $hasJar -and $hasPassed -and $hasRequestedCycles -and $hasCompletedCycles -and $hasForcedKills -and $hasInflightCycles -and $hasInflightUnconfirmed)) {
    [Console]::Error.WriteLine("summary.txt does not bind this run/jar or does not report every cycle passed with a real forced kill")
    exit 1
}
Set-LatestEvidencePointer $outputBase $runDirectoryName
Get-Content -LiteralPath $summaryPath
exit 0
