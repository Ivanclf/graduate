# Static and isolated behavioural checks for the T08-T11 evidence/cleanup changes.
# It never starts Docker, Maven, Java acceptance drivers or touches experiments/.
$ErrorActionPreference = "Stop"
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$invariant = [Globalization.CultureInfo]::InvariantCulture
$checks = 0

function Assert-True([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw "ASSERTION FAILED: $Message" }
    $script:checks++
}

function Assert-Throws([scriptblock]$Action, [string]$Message) {
    $threw = $false
    try { & $Action } catch { $threw = $true }
    if (-not $threw) { throw "ASSERTION FAILED: expected an exception: $Message" }
    $script:checks++
}

function Get-ScriptAst([string]$Path) {
    $tokens = $null
    $errors = $null
    $ast = [System.Management.Automation.Language.Parser]::ParseFile($Path, [ref]$tokens, [ref]$errors)
    if ($errors.Count -gt 0) {
        throw "PowerShell parser errors in ${Path}: $($errors | ForEach-Object { $_.Message })"
    }
    $script:checks++
    return $ast
}

function Get-FunctionText([System.Management.Automation.Language.Ast]$Ast, [string]$Name) {
    $found = @($Ast.FindAll({ param($node) $node -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -eq $Name }, $true))
    if ($found.Count -ne 1) { throw "expected exactly one function $Name, found $($found.Count)" }
    return $found[0].Extent.Text
}

$scriptFiles = @(
    (Join-Path $PSScriptRoot "t08-fault-injection.ps1"),
    (Join-Path $PSScriptRoot "t09-backpressure.ps1"),
    (Join-Path $PSScriptRoot "t10-send-path.ps1"),
    (Join-Path $PSScriptRoot "t11-benchmark.ps1")
)
$asts = @{}
foreach ($scriptFile in $scriptFiles) {
    $asts[$scriptFile] = Get-ScriptAst $scriptFile
}

Write-Output "[1/4] Static checks"
foreach ($name in @("t08-fault-injection.ps1", "t09-backpressure.ps1", "t10-send-path.ps1")) {
    $path = Join-Path $PSScriptRoot $name
    $ast = $asts[$path]
    $removes = @($ast.FindAll({ param($node) $node -is [System.Management.Automation.Language.CommandAst] -and $node.GetCommandName() -eq "Remove-Item" }, $true))
    Assert-True ($removes.Count -eq 0) "$name must not pre-delete existing evidence with Remove-Item"
    $text = [IO.File]::ReadAllText($path)
    Assert-True ($text -match "latest\.txt") "$name must write a latest pointer"
    Assert-True ($text -match "Set-LatestEvidencePointer") "$name must use the atomic latest helper"
}
foreach ($name in @("t08-fault-injection.ps1", "t09-backpressure.ps1")) {
    $text = [IO.File]::ReadAllText((Join-Path $PSScriptRoot $name))
    Assert-True ($text -match "\.mq-client-test\.lock") "$name must serialize client Maven target access across runs"
}
foreach ($javaName in @("T08CrashRecoveryFaultInjectionTest.java", "T09BackpressureAcceptanceTest.java")) {
    $javaPath = Join-Path $projectRoot ("client/src/test/java/com/project/client/" + $javaName)
    $javaText = [IO.File]::ReadAllText($javaPath)
    Assert-True ($javaText -notmatch "deleteIfExists") "$javaName must not delete existing driver evidence"
    Assert-True ($javaText -match "prepareResultDirectory") "$javaName must prepare a fresh directory"
    Assert-True ($javaText -match "does not bind the current run") "$javaName must reject non-empty runner directories that do not bind this run_id"
}
$t11Text = [IO.File]::ReadAllText((Join-Path $PSScriptRoot "t11-benchmark.ps1"))
Assert-True ($t11Text -notmatch "rm\s+-f\s+\`$(Name|brokerName)\b") "T11 must not remove a container by bare name"
Assert-True ($t11Text -notmatch "network rm\s+\`$networkName") "T11 must not remove a network by bare name"
Assert-True ($t11Text -match "t11-extract-\`$runId") "T11 extraction container must use a per-run unique name"
Assert-True ($t11Text -notmatch "\{\{index") "T11 Docker format arguments must not rely on embedded double quotes"
Assert-True ($t11Text -match "executed-mq-t11\.jar") "T11 must archive and hash the executed mq jar"
Assert-True ($t11Text -notmatch '"-jar",\s*"/work/mq/target/') "T11 must not execute the mutable target jar"
Assert-True ($t11Text -match "t11-probe-\`$runId-") "T11 recovery probes must have per-run container names"
Assert-True ($t11Text -match "Stop-T11RecoveryProbe") "T11 must stop failed recovery probes"
Assert-True ($t11Text -match "Enter-T11Lock") "T11 must serialize shared build/tool preparation"
Assert-True ($t11Text -match "\.run-claim") "T11 must atomically claim the unique run directory"

Write-Output "[2/4] T08-T10 unique run directories and atomic latest pointer"
$latestHelperScripts = @("t08-fault-injection.ps1", "t09-backpressure.ps1", "t10-send-path.ps1")
foreach ($name in $latestHelperScripts) {
    $ast = $asts[(Join-Path $PSScriptRoot $name)]
    $defs = (Get-FunctionText $ast "New-EvidenceRunDirectory") + "`n`n" + (Get-FunctionText $ast "Set-LatestEvidencePointer")
    Invoke-Expression $defs
    Assert-True ($defs -notmatch "Move-Item\s+-LiteralPath") "$name latest pointer must not use Move-Item -Force (non-atomic on PowerShell 5.1)"
    Assert-True ($defs -match "\[System\.IO\.File\]::Replace") "$name latest pointer must atomically replace an existing pointer"
    $base = Join-Path ([IO.Path]::GetTempPath()) ("t08-t10-toolchain-" + [Guid]::NewGuid().ToString("N"))
    [void][IO.Directory]::CreateDirectory($base)
    try {
        $run1 = New-EvidenceRunDirectory $base
        Assert-True ($run1.RunDirectoryName -match "^run-[0-9]{8}T[0-9]{9}Z-[0-9a-f]{8}$") "$name run directory name must be unique and filesystem-safe"
        [IO.File]::WriteAllText((Join-Path $run1.RunDirectory "cycles.csv"), "run1`n")
        Set-LatestEvidencePointer $base $run1.RunDirectoryName
        Assert-True ((([IO.File]::ReadAllText((Join-Path $base "latest.txt"))).Trim()) -eq $run1.RunDirectoryName) "$name latest.txt must point to the completed run"

        $run2 = New-EvidenceRunDirectory $base
        Assert-True ($run2.RunDirectory -ne $run1.RunDirectory) "$name must allocate a new run directory on every invocation"
        Assert-True (Test-Path -LiteralPath (Join-Path $run1.RunDirectory "cycles.csv")) "$name must keep the previous run intact"
        Assert-True ((([IO.File]::ReadAllText((Join-Path $base "latest.txt"))).Trim()) -eq $run1.RunDirectoryName) "$name latest.txt must stay unchanged before a successful run"

        [IO.File]::WriteAllText((Join-Path $run2.RunDirectory "cycles.csv"), "run2`n")
        Set-LatestEvidencePointer $base $run2.RunDirectoryName
        Assert-True ((([IO.File]::ReadAllText((Join-Path $base "latest.txt"))).Trim()) -eq $run2.RunDirectoryName) "$name latest.txt must be replaced atomically after success"
        Assert-True (Test-Path -LiteralPath (Join-Path $run1.RunDirectory "cycles.csv")) "$name must not delete the old run when latest advances"

        $latestPath = Join-Path $base "latest.txt"
        $held = [IO.File]::Open($latestPath, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::Read)
        try {
            Assert-Throws { Set-LatestEvidencePointer $base "blocked-by-open-handle" } "$name must propagate a failed atomic replace"
        } finally {
            $held.Dispose()
        }
        Assert-True ((([IO.File]::ReadAllText($latestPath)).Trim()) -eq $run2.RunDirectoryName) "$name must keep the old latest pointer when replacement fails"
        Assert-True (@(Get-ChildItem -LiteralPath $base -Force -Filter ".latest.txt.*.tmp").Count -eq 0) "$name must clean the temporary pointer after a failed replace"
        Set-LatestEvidencePointer $base $run2.RunDirectoryName

        $failedRun = New-EvidenceRunDirectory $base
        [IO.File]::WriteAllText((Join-Path $failedRun.RunDirectory "partial.txt"), "incomplete`n")
        Assert-True ((([IO.File]::ReadAllText((Join-Path $base "latest.txt"))).Trim()) -eq $run2.RunDirectoryName) "$name failed run must not update latest.txt"
        Assert-True (Test-Path -LiteralPath (Join-Path $run2.RunDirectory "cycles.csv")) "$name failed run must not delete the previous evidence"
        Assert-True (@(Get-ChildItem -LiteralPath $base -Force -Filter ".latest.txt.*.tmp").Count -eq 0) "$name must not leave temporary latest files behind"
    } finally {
        if (Test-Path -LiteralPath $base) { Remove-Item -LiteralPath $base -Recurse -Force }
    }
}

Write-Output "[3/4] T11 mock-Docker ownership and preflight checks"
$t11Ast = $asts[(Join-Path $PSScriptRoot "t11-benchmark.ps1")]
$t11FunctionNames = @(
    "Parse-ProbeOutput", "Parse-KafkaProducerLog", "ConvertTo-DoubleInvariant",
    "Test-DockerResourceExists",
    "Get-T11OwnerFromLabelsJson",
    "Get-T11OwnerLabel",
    "Get-T11ContainerIdentityAndOwner",
    "Register-T11RecoveryProbe",
    "Stop-T11RecoveryProbe",
    "Assert-T11NameUnused",
    "Assert-T11CreatePreconditions",
    "New-T11OwnedVolume",
    "New-T11OwnedContainer",
    "New-T11OwnedNetwork",
    "Add-CleanupFailure",
    "Remove-T11OwnedContainer",
    "Remove-T11OwnedVolume",
    "Remove-T11OwnedNetwork",
    "Remove-T11Broker",
    "Invoke-T11FinalCleanup"
)
$t11Defs = ($t11FunctionNames | ForEach-Object { Get-FunctionText $t11Ast $_ }) -join "`n`n"

$runId = "t11-selftest-" + [Guid]::NewGuid().ToString("N")
$RunTag = "selftest"
$networkName = "t11net-$RunTag"
$extractName = "t11-extract-$runId"
$Systems = @("mq", "rabbitmq", "kafka")
$MessageSizes = @(1024)
$Rounds = 1
$rootForward = "C:/mock"
$script:OwnedContainers = [ordered]@{}
$script:OwnedVolumes = [ordered]@{}
$script:OwnedNetworkId = $null
$script:CleanupFailures = [Collections.Generic.List[string]]::new()
$script:MockContainers = @{}
$script:MockVolumes = @{}
$script:MockNetworks = @{}
$script:MockCalls = [Collections.Generic.List[string]]::new()
$script:MockLogs = [Collections.Generic.List[string]]::new()
$script:MockIdCounter = 0
$script:MockForcedOwner = $null
$script:MockCpShouldFail = $false
$script:MockCpOwner = $null
$script:MockContainerRemoveShouldFail = $false

function New-MockId([int]$Number) {
    return ("a" * 56) + ("{0:x8}" -f $Number)
}

function Reset-MockState {
    $script:OwnedContainers = [ordered]@{}
    $script:OwnedVolumes = [ordered]@{}
    $script:OwnedNetworkId = $null
    $script:CleanupFailures = [Collections.Generic.List[string]]::new()
    $script:MockContainers = @{}
    $script:MockVolumes = @{}
    $script:MockNetworks = @{}
    $script:MockCalls = [Collections.Generic.List[string]]::new()
    $script:MockLogs = [Collections.Generic.List[string]]::new()
    $script:MockIdCounter = 0
    $script:MockForcedOwner = $null
    $script:MockCpShouldFail = $false
    $script:MockCpOwner = $null
    $script:MockContainerRemoveShouldFail = $false
}

function Add-MockContainer([string]$Id, [string]$Name, [string]$Owner) {
    $script:MockContainers[$Id] = @{ Id = $Id; Name = $Name; Owner = $Owner }
}

function Add-MockVolume([string]$Name, [string]$Owner) {
    $script:MockVolumes[$Name] = @{ Name = $Name; Owner = $Owner }
}

function Add-MockNetwork([string]$Id, [string]$Name, [string]$Owner) {
    $script:MockNetworks[$Id] = @{ Id = $Id; Name = $Name; Owner = $Owner }
}

function Write-Log([string]$Message) {
    [void]$script:MockLogs.Add($Message)
}

function Invoke-DockerRaw {
    param([string[]]$Arguments)
    [void]$script:MockCalls.Add(($Arguments -join " "))
    $kind = $Arguments[0]
    if ($kind -eq "create") {
        $label = $null
        $objectName = $null
        for ($index = 0; $index -lt $Arguments.Length; $index++) {
            if ($Arguments[$index] -eq "--label" -and $index + 1 -lt $Arguments.Length) { $label = [string]$Arguments[$index + 1] }
            if ($Arguments[$index] -eq "--name" -and $index + 1 -lt $Arguments.Length) { $objectName = [string]$Arguments[$index + 1] }
        }
        $owner = if ($label -and $label.StartsWith("t11.owner=")) { $label.Substring("t11.owner=".Length) } else { "" }
        if ($script:MockForcedOwner) { $owner = $script:MockForcedOwner }
        $script:MockIdCounter++
        $newId = New-MockId $script:MockIdCounter
        Add-MockContainer $newId $objectName $owner
        return @{ ExitCode = 0; Output = $newId }
    }
    if ($kind -eq "container" -or $kind -eq "volume" -or $kind -eq "network") {
        $action = $Arguments[1]
        if ($action -eq "inspect") {
            $template = ""
            $formatIndex = [Array]::IndexOf($Arguments, "--format")
            if ($formatIndex -ge 0) { $template = [string]$Arguments[$formatIndex + 1] }
            $reference = [string]$Arguments[$Arguments.Length - 1]
            if ($kind -eq "container") {
                $found = $null
                foreach ($item in $script:MockContainers.Values) {
                    if ($item.Id -eq $reference -or $item.Name -eq $reference) { $found = $item; break }
                }
                if (-not $found) { return @{ ExitCode = 1; Output = "Error response from daemon: No such container: $reference" } }
                $output = ""
                if ($template -match "\.Id" -and $template -match "json") { $output = $found.Id + '|{"t11.owner":"' + $found.Owner + '"}' }
                elseif ($template -match "json") { $output = '{"t11.owner":"' + $found.Owner + '"}' }
                elseif ($template -match "\.Id") { $output = $found.Id }
                elseif ($template -match "\.Name") { $output = "/" + $found.Name }
                return @{ ExitCode = 0; Output = $output }
            }
            if ($kind -eq "volume") {
                if (-not $script:MockVolumes.ContainsKey($reference)) {
                    return @{ ExitCode = 1; Output = "Error response from daemon: get $reference`: no such volume" }
                }
                $found = $script:MockVolumes[$reference]
                $output = ""
                if ($template -match "json") { $output = '{"t11.owner":"' + $found.Owner + '"}' }
                elseif ($template -match "\.Name") { $output = $found.Name }
                return @{ ExitCode = 0; Output = $output }
            }
            $network = $null
            foreach ($item in $script:MockNetworks.Values) {
                if ($item.Id -eq $reference -or $item.Name -eq $reference) { $network = $item; break }
            }
            if (-not $network) { return @{ ExitCode = 1; Output = "Error response from daemon: network $reference not found" } }
            $output = ""
            if ($template -match "json") { $output = '{"t11.owner":"' + $network.Owner + '"}' }
            elseif ($template -match "\.Id") { $output = $network.Id }
            elseif ($template -match "\.Name") { $output = $network.Name }
            return @{ ExitCode = 0; Output = $output }
        }
        if ($action -eq "create") {
            $label = $null
            $objectName = $null
            for ($index = 0; $index -lt $Arguments.Length; $index++) {
                if ($Arguments[$index] -eq "--label" -and $index + 1 -lt $Arguments.Length) { $label = [string]$Arguments[$index + 1] }
                if ($Arguments[$index] -eq "--name" -and $index + 1 -lt $Arguments.Length) { $objectName = [string]$Arguments[$index + 1] }
            }
            $owner = if ($label -and $label.StartsWith("t11.owner=")) { $label.Substring("t11.owner=".Length) } else { "" }
            if ($script:MockForcedOwner) { $owner = $script:MockForcedOwner }
            if ($kind -eq "volume") {
                $objectName = [string]$Arguments[$Arguments.Length - 1]
                Add-MockVolume $objectName $owner
                return @{ ExitCode = 0; Output = $objectName }
            }
            $script:MockIdCounter++
            $newId = New-MockId $script:MockIdCounter
            if ($kind -eq "container") {
                Add-MockContainer $newId $objectName $owner
            } else {
                $objectName = [string]$Arguments[$Arguments.Length - 1]
                Add-MockNetwork $newId $objectName $owner
            }
            return @{ ExitCode = 0; Output = $newId }
        }
    }
    if ($kind -eq "rm") {
        $id = [string]$Arguments[$Arguments.Length - 1]
        if ($script:MockContainerRemoveShouldFail) {
            return @{ ExitCode = 1; Output = "mock container remove failure" }
        }
        if ($script:MockContainers.ContainsKey($id)) {
            $script:MockContainers.Remove($id)
            return @{ ExitCode = 0; Output = $id }
        }
        return @{ ExitCode = 1; Output = "Error response from daemon: No such container: $id" }
    }
    if ($kind -eq "volume" -and $Arguments[1] -eq "rm") {
        $volume = [string]$Arguments[2]
        if ($script:MockVolumes.ContainsKey($volume)) {
            $script:MockVolumes.Remove($volume)
            return @{ ExitCode = 0; Output = $volume }
        }
        return @{ ExitCode = 1; Output = "Error response from daemon: get $volume`: no such volume" }
    }
    if ($kind -eq "network" -and $Arguments[1] -eq "rm") {
        $id = [string]$Arguments[2]
        if ($script:MockNetworks.ContainsKey($id)) {
            $script:MockNetworks.Remove($id)
            return @{ ExitCode = 0; Output = $id }
        }
        return @{ ExitCode = 1; Output = "Error response from daemon: network $id not found" }
    }
    if ($kind -eq "cp") {
        if ($script:MockCpOwner) {
            $containerId = ([string]$Arguments[1]).Split(":")[0]
            if ($script:MockContainers.ContainsKey($containerId)) { $script:MockContainers[$containerId].Owner = $script:MockCpOwner }
        }
        if ($script:MockCpShouldFail) { return @{ ExitCode = 1; Output = "mock docker cp failure" } }
        return @{ ExitCode = 0; Output = "" }
    }
    return @{ ExitCode = 0; Output = "" }
}

function Invoke-DockerText {
    param([Parameter(Mandatory = $true)][string[]]$Arguments)
    $result = Invoke-DockerRaw $Arguments
    if ($result.ExitCode -ne 0) { throw "docker $($Arguments -join ' ') exited $($result.ExitCode)`n$($result.Output)" }
    return $result.Output
}

Invoke-Expression $t11Defs

$probeLine = "status=ready expected=4 observed=4 attempts=1 elapsed_probe_ms=5"
Assert-True ((Parse-ProbeOutput $probeLine 4).observed -eq 4) "accept one complete probe"
Assert-Throws { Parse-ProbeOutput "$probeLine`nstatus=ready" 4 } "reject merged probes"
Assert-Throws { Parse-ProbeOutput "$probeLine attempts=2" 4 } "reject duplicate probe fields"
Assert-Throws { Parse-ProbeOutput "status=ready expected=4 observed=4" 4 } "reject missing probe counters"
Assert-Throws { Parse-ProbeOutput "$probeLine beginning=1 end=4" 4 } "reject inconsistent Kafka offsets"
Assert-Throws { Parse-ProbeOutput "PROBE_KIND=amqp`n$probeLine" 4 "kafka" } "reject wrong probe kind"
Assert-Throws { Parse-ProbeOutput "PROBE_KIND=kafka`n$probeLine" 4 "kafka" } "require Kafka offsets"
Assert-True ((Parse-ProbeOutput "PROBE_KIND=kafka`r`n$probeLine beginning=0 end=4" 4 "kafka").observed -eq 4) "accept Kafka probe"
$kafkaLine = "4 records sent, 4.0 records/sec (0.01 MB/sec), 4.00 ms avg latency, 7.00 ms max latency, 4 ms 50th, 5 ms 95th, 7 ms 99th, 7 ms 99.9th."
$kafkaMetricLines = @("records-per-request-avg", "record-queue-time-avg", "request-latency-avg", "batch-size-avg") | ForEach-Object {
    "producer-metrics:${_}:{client-id=perf-producer-client} : 1.000"
}
$kafkaText = (@($kafkaLine) + $kafkaMetricLines) -join "`r`n"
Assert-True ((Parse-KafkaProducerLog $kafkaText).records -eq 4) "parse CRLF Kafka output"
Assert-Throws { Parse-KafkaProducerLog ($kafkaText.Replace("5 ms 95th", "3 ms 95th")) } "reject reversed Kafka percentiles"
Assert-Throws { Parse-KafkaProducerLog ($kafkaText + "`n" + $kafkaMetricLines[0]) } "reject duplicate Kafka metrics"

$plannedContainer = "t11-$RunTag-mq-s1024-r1"
$plannedVolume = "$plannedContainer-data"

foreach ($case in @(
    @{ Kind = "network"; Name = $networkName },
    @{ Kind = "container"; Name = $extractName },
    @{ Kind = "container"; Name = $plannedContainer },
    @{ Kind = "volume"; Name = $plannedVolume }
)) {
    Reset-MockState
    if ($case.Kind -eq "network") {
        Add-MockNetwork (New-MockId 1) $case.Name "previous-run"
    } elseif ($case.Kind -eq "container") {
        Add-MockContainer (New-MockId 1) $case.Name "previous-run"
    } else {
        Add-MockVolume $case.Name "previous-run"
    }
    $script:MockCalls.Clear()
    Assert-Throws { Assert-T11CreatePreconditions } "pre-existing $($case.Kind) $($case.Name) must be refused"
    Assert-True (@($script:MockCalls | Where-Object { $_ -match "(^| )(create|rm|start) " }).Count -eq 0) "preflight must not create or delete $($case.Kind) $($case.Name)"
    if ($case.Kind -eq "container") {
        Assert-True ($script:MockContainers.Count -eq 1) "pre-existing container $($case.Name) must remain"
    } elseif ($case.Kind -eq "volume") {
        Assert-True ($script:MockVolumes.ContainsKey($case.Name)) "pre-existing volume $($case.Name) must remain"
    } else {
        Assert-True ($script:MockNetworks.Count -eq 1) "pre-existing network $($case.Name) must remain"
    }
}

Reset-MockState
Add-MockVolume "existing-volume" "previous-run"
$script:MockCalls.Clear()
Assert-Throws { New-T11OwnedVolume "existing-volume" } "existing volume must be refused"
Assert-True ($script:MockVolumes["existing-volume"].Owner -eq "previous-run") "existing volume must not be relabelled or removed"
Assert-True ($script:OwnedVolumes.Count -eq 0) "existing volume must not be recorded as owned"

Reset-MockState
$script:MockForcedOwner = "previous-run"
$script:MockCalls.Clear()
Assert-Throws { New-T11OwnedVolume "mismatched-volume" } "a created volume with a foreign owner must not be recorded"
$script:MockForcedOwner = $null
Assert-True ($script:OwnedVolumes.Count -eq 0) "foreign-owner volume must not be recorded"
Assert-True ($script:MockVolumes.ContainsKey("mismatched-volume")) "foreign-owner volume must not be deleted"
Assert-True (@($script:MockCalls | Where-Object { $_ -like "volume rm *" }).Count -eq 0) "foreign-owner volume must not be removed"

Reset-MockState
New-T11OwnedVolume "owned-volume"
Assert-True ($script:OwnedVolumes.Contains("owned-volume")) "verified new volume must be recorded"
Assert-True ($script:MockVolumes["owned-volume"].Owner -eq $runId) "new volume must carry this run's owner label"
$script:MockCalls.Clear()
Remove-T11OwnedVolume "owned-volume"
Assert-True (-not $script:MockVolumes.ContainsKey("owned-volume")) "owned volume must be removed only after owner verification"
Assert-True (-not $script:OwnedVolumes.Contains("owned-volume")) "owned volume record must be cleared"

Reset-MockState
$script:MockForcedOwner = "previous-run"
$script:MockCalls.Clear()
Assert-Throws { New-T11OwnedContainer "mismatched-container" @("create", "--name", "mismatched-container", "--label", "t11.owner=$runId", "mock-image") "extract" } "a created container with a foreign owner must not be recorded"
$script:MockForcedOwner = $null
Assert-True ($script:OwnedContainers.Count -eq 0) "foreign-owner container must not be recorded"
Assert-True ($script:MockContainers.Count -eq 1) "foreign-owner container must not be deleted (count=$($script:MockContainers.Count), calls=$($script:MockCalls -join ';'))"
Assert-True (@($script:MockCalls | Where-Object { $_ -like "rm -f *" }).Count -eq 0) "foreign-owner container must not be removed"

Reset-MockState
$extractContainerId = New-T11OwnedContainer $extractName @("create", "--name", $extractName, "--label", "t11.owner=$runId", "mock-image") "extract"
Assert-True ($extractContainerId -match "^[0-9a-f]{64}$") "container ID must be the created ID, not the name"
Assert-True ($script:OwnedContainers.Contains($extractContainerId)) "created container ID must be recorded"
Assert-True ($script:MockContainers[$extractContainerId].Owner -eq $runId) "mock container must carry this run's owner label"
$script:MockCalls.Clear()
Remove-T11OwnedContainer $extractContainerId
Assert-True (-not $script:MockContainers.ContainsKey($extractContainerId)) "owned container must be removed by ID"
Assert-True (@($script:MockCalls | Where-Object { $_ -eq "rm -f $extractContainerId" }).Count -eq 1) "container removal must use the recorded ID"

Reset-MockState
$foreignContainerId = New-MockId 50
Add-MockContainer $foreignContainerId "foreign-container" "other-run"
$script:OwnedContainers[$foreignContainerId] = @{ Id = $foreignContainerId; Name = "foreign-container"; Role = "broker"; Owner = $runId }
$script:MockCalls.Clear()
Remove-T11OwnedContainer $foreignContainerId
Assert-True ($script:MockContainers.ContainsKey($foreignContainerId)) "a recorded ID whose current label is foreign must not be deleted"
Assert-True ($script:OwnedContainers.Contains($foreignContainerId)) "refused container stays recorded for inspection"
Assert-True (@($script:MockCalls | Where-Object { $_ -like "rm -f *" }).Count -eq 0) "foreign-label container must not get rm"

Reset-MockState
Add-MockVolume "foreign-volume" "other-run"
$script:OwnedVolumes["foreign-volume"] = "other-run"
$script:MockCalls.Clear()
Remove-T11OwnedVolume "foreign-volume"
Assert-True ($script:MockVolumes.ContainsKey("foreign-volume")) "a volume whose current label is foreign must not be deleted"
Assert-True (@($script:MockCalls | Where-Object { $_ -like "volume rm *" }).Count -eq 0) "foreign-label volume must not get volume rm"

Reset-MockState
$ownedBrokerId = New-MockId 60
Add-MockContainer $ownedBrokerId "owned-broker" $runId
Add-MockVolume "owned-broker-data" $runId
$script:OwnedContainers[$ownedBrokerId] = @{ Id = $ownedBrokerId; Name = "owned-broker"; Role = "broker"; Owner = $runId }
$script:OwnedVolumes["owned-broker-data"] = $runId
$script:MockCalls.Clear()
Remove-T11Broker "owned-broker" "mq"
Assert-True (-not $script:MockContainers.ContainsKey($ownedBrokerId)) "owned broker container must be removed"
Assert-True (-not $script:MockVolumes.ContainsKey("owned-broker-data")) "owned broker volume must be removed"
Assert-True ($script:OwnedContainers.Count -eq 0 -and $script:OwnedVolumes.Count -eq 0) "owned records must be cleared after successful cleanup"
Assert-True (@($script:MockCalls | Where-Object { $_ -eq "rm -f $ownedBrokerId" }).Count -eq 1) "broker cleanup must use the recorded container ID"
Assert-True (@($script:MockCalls | Where-Object { $_ -like "rm -f owned-broker*" }).Count -eq 0) "broker cleanup must not use the bare container name"

Reset-MockState
$unownedId = New-MockId 70
Add-MockContainer $unownedId "unowned-broker" "other-run"
Add-MockVolume "unowned-broker-data" "other-run"
$script:MockCalls.Clear()
Remove-T11Broker "unowned-broker" "mq"
Assert-True ($script:MockContainers.ContainsKey($unownedId)) "same-name container with no recorded creation must remain"
Assert-True ($script:MockVolumes.ContainsKey("unowned-broker-data")) "same-name volume with no recorded creation must remain"
Assert-True ($script:MockCalls.Count -eq 0) "unowned resources must not even be inspected/deleted by Remove-T11Broker"

Reset-MockState
$script:MockCpShouldFail = $true
$script:MockCalls.Clear()
$failedExtractId = $null
$copyFailed = $false
try {
    $failedExtractId = New-T11OwnedContainer $extractName @("create", "--name", $extractName, "--label", "t11.owner=$runId", "mock-image") "extract"
    try {
        [void](Invoke-DockerText @("cp", "${failedExtractId}:/opt/kafka/libs/kafka-clients-4.0.0.jar", "target.jar"))
    } finally {
        Remove-T11OwnedContainer $failedExtractId
    }
} catch {
    $copyFailed = $true
}
Assert-True $copyFailed "mock docker cp must fail"
Assert-True (-not $script:MockContainers.ContainsKey($failedExtractId)) "orphan extraction container after cp failure must be removed through its recorded ID"
Assert-True ($script:OwnedContainers.Count -eq 0) "extraction cleanup must clear the owned record"
Assert-True (@($script:MockCalls | Where-Object { $_ -eq "rm -f $failedExtractId" }).Count -eq 1) "extraction cleanup must target the recorded ID"

Reset-MockState
$script:MockCpShouldFail = $true
$script:MockCpOwner = "other-run"
$script:MockCalls.Clear()
$changedOwnerExtractId = $null
$copyFailed = $false
try {
    $changedOwnerExtractId = New-T11OwnedContainer $extractName @("create", "--name", $extractName, "--label", "t11.owner=$runId", "mock-image") "extract"
    try {
        [void](Invoke-DockerText @("cp", "${changedOwnerExtractId}:/opt/kafka/libs/kafka-clients-4.0.0.jar", "target.jar"))
    } finally {
        Remove-T11OwnedContainer $changedOwnerExtractId
    }
} catch {
    $copyFailed = $true
}
Assert-True $copyFailed "second mock docker cp must fail"
Assert-True ($script:MockContainers.ContainsKey($changedOwnerExtractId)) "container relabelled to a foreign owner must not be removed"
Assert-True (@($script:MockCalls | Where-Object { $_ -like "rm -f *" }).Count -eq 0) "foreign-owner orphan must not get rm"

Reset-MockState
$networkId = New-MockId 80
Add-MockNetwork $networkId $networkName $runId
$script:OwnedNetworkId = $networkId
$script:MockCalls.Clear()
Remove-T11OwnedNetwork $networkId
Assert-True (-not $script:MockNetworks.ContainsKey($networkId)) "owned network must be removed by ID"
Assert-True ($null -eq $script:OwnedNetworkId) "owned network record must be cleared"
Assert-True (@($script:MockCalls | Where-Object { $_ -eq "network rm $networkId" }).Count -eq 1) "network removal must use the recorded ID"

Reset-MockState
New-T11OwnedNetwork
Assert-True ($null -ne $script:OwnedNetworkId) "verified new network ID must be recorded"
Assert-True ($script:MockNetworks[$script:OwnedNetworkId].Owner -eq $runId) "new network must carry this run's owner label"
$newNetworkId = $script:OwnedNetworkId
$script:MockCalls.Clear()
Remove-T11OwnedNetwork $newNetworkId
Assert-True (-not $script:MockNetworks.ContainsKey($newNetworkId)) "owned network must be removed after owner verification"
Assert-True ($null -eq $script:OwnedNetworkId) "owned network record must be cleared after removal"

Reset-MockState
$stuckId = New-MockId 90
Add-MockContainer $stuckId "stuck-container" $runId
$script:OwnedContainers[$stuckId] = @{ Id = $stuckId; Name = "stuck-container"; Role = "broker"; Owner = $runId }
$script:MockContainerRemoveShouldFail = $true
Remove-T11OwnedContainer $stuckId
Assert-True ($script:OwnedContainers.Contains($stuckId)) "a failed removal must keep ownership for retry"
Assert-True ($script:CleanupFailures.Count -gt 0) "a failed removal must be recorded as a cleanup failure"
$script:MockContainerRemoveShouldFail = $false
Invoke-T11FinalCleanup
Assert-True (-not $script:OwnedContainers.Contains($stuckId)) "final cleanup must retry recorded leftover resources"

Reset-MockState
$probeName = "t11-probe-$runId-selftest"
$probeContainerId = New-MockId 91
Add-MockContainer $probeContainerId $probeName $runId
$probe = @{ Process = @{ HasExited = $true }; ContainerName = $probeName }
Register-T11RecoveryProbe $probe
Assert-True ($script:OwnedContainers.Contains($probeContainerId)) "recovery probe must enter the owned cleanup set"
$script:MockCalls.Clear()
Stop-T11RecoveryProbe $probe
Assert-True (-not $script:MockContainers.ContainsKey($probeContainerId)) "owned recovery probe must be removed"
Assert-True (-not $script:OwnedContainers.Contains($probeContainerId)) "successful probe cleanup must clear its record"
Assert-True (@($script:MockCalls | Where-Object { $_ -like "container inspect *" }).Count -eq 1) "probe cleanup must read identity and labels in one inspect call"

Reset-MockState
$vanishedName = "t11-probe-$runId-vanished"
$vanishedId = New-MockId 92
$script:OwnedContainers[$vanishedId] = @{ Id = $vanishedId; Name = $vanishedName; Role = "probe"; Owner = $runId }
$vanished = @{ Process = @{ HasExited = $true }; ContainerName = $vanishedName }
Stop-T11RecoveryProbe $vanished
Assert-True (-not $script:OwnedContainers.Contains($vanishedId)) "an already auto-removed probe is success and clears its record"

Reset-MockState
$stuckProbeName = "t11-probe-$runId-stuck"
$stuckProbeId = New-MockId 93
Add-MockContainer $stuckProbeId $stuckProbeName $runId
$stuckProbe = @{ Process = @{ HasExited = $true }; ContainerName = $stuckProbeName }
Register-T11RecoveryProbe $stuckProbe
$script:MockContainerRemoveShouldFail = $true
Assert-Throws { Stop-T11RecoveryProbe $stuckProbe } "probe removal failure must propagate to fail the round"
Assert-True ($script:OwnedContainers.Contains($stuckProbeId)) "failed probe removal must remain recorded for final cleanup"
$script:MockContainerRemoveShouldFail = $false
Invoke-T11FinalCleanup
Assert-True (-not $script:OwnedContainers.Contains($stuckProbeId)) "final cleanup must retry and remove a leaked probe"

Write-Output "[4/4] Summary"
Write-Output "PASS: $checks checks (parser, static pre-delete guards, T08-T10 latest pointer, T11 mock-Docker ownership/cleanup/preflight)"
exit 0
