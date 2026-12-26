[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Results,
    [Parameter(Mandatory)][ValidatePattern('^[0-9a-f]{40}$')][string]$TestedRevision,
    [Parameter(Mandatory)][ValidateSet('uniform', 'tagged')][string]$Workload,
    [Parameter(Mandatory)][string]$OutputPath
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$invariant = [Globalization.CultureInfo]::InvariantCulture

function Read-BenchmarkRun([string]$Name, [int[]]$Clients, [bool]$Resp, [bool]$Candidate) {
    $reports = @(Get-ChildItem -LiteralPath (Join-Path $Results "$Name/results") -Filter '*-report-full.json' -File)
    if ($reports.Count -ne 1) {
        throw "Expected exactly one full BenchmarkDotNet report for $Name."
    }
    $report = Get-Content -LiteralPath $reports[0].FullName -Raw | ConvertFrom-Json -AsHashtable
    $log = @(Get-Content -LiteralPath (Join-Path $Results "$Name.log"))
    $benchmarks = @{}
    $type = if ($Resp) { 'RespReplicatedRoutingBenchmarks' } else { 'ReplicatedWriteThroughputBenchmarks' }
    $method = if ($Resp) { 'ReadAndWriteAsync' } else { 'MixedReplicatedWorkloadAsync' }
    foreach ($row in $report.Benchmarks) {
        $shape = if ($Resp) { '^Clients=(\d+)$' } else { '^Clients=(\d+)&Eviction=default$' }
        if ($row.Type -cne $type -or $row.Method -cne $method -or $row.Parameters -cnotmatch $shape) {
            throw "Unexpected workload case in ${Name}: $($row.Type) $($row.Method) $($row.Parameters)."
        }
        $clientCount = [int]$Matches[1]
        if ($clientCount -notin $Clients -or $benchmarks.ContainsKey($clientCount)) {
            throw "Unexpected or duplicate client count $clientCount in $Name."
        }
        $stats = $row['Statistics']
        if ($null -eq $stats -or $null -eq $stats['Mean']) {
            $failure = $log | Where-Object { $_ -match '^\s*(?:---> |// ERROR:|\S+Exception:)' } | Select-Object -Last 1
            throw "Missing benchmark statistics for $Name with $clientCount clients. See $Name.log. $failure"
        }
        $mean = [double]$stats.Mean
        $allocated = [double]$row.Memory.BytesAllocatedPerOperation
        $values = @($stats.OriginalValues)
        if ($stats.N -ne 3 -or $values.Count -ne 3 -or ![double]::IsFinite($mean) -or $mean -le 0 -or
            ![double]::IsFinite($allocated) -or $allocated -le 0 -or
            @($values | Where-Object { ![double]::IsFinite([double]$_) -or [double]$_ -le 0 }).Count -gt 0) {
            throw "Invalid samples or allocation measurements for $Name with $clientCount clients."
        }
        $benchmarks[$clientCount] = @{ job = $row.DisplayInfo; meanNs = $mean; bytesPerOperation = $allocated }
    }

    if (@($log | Where-Object { $_.Contains('// ERROR:') }).Count -gt 0) {
        throw "BenchmarkDotNet reported an error for $Name."
    }

    $reportsByClient = @{}
    $label = if ($Resp) { 'RESP' } else { 'write' }
    foreach ($line in $log) {
        if ($line -cnotmatch "^// Replicated $label throughput \(Clients=(\d+)\): (.*)$") { continue }
        $clientCount = [int]$Matches[1]
        $values = $Matches[2]
        if ($clientCount -notin $Clients -or $reportsByClient.ContainsKey($clientCount)) {
            throw "Unexpected or duplicate log sample in $Name for $clientCount clients."
        }
        $counters = @{}
        foreach ($counter in [regex]::Matches($values, '(?:^| )(?<key>[A-Za-z][A-Za-z0-9]*)=(?<value>\d+(?:\.\d+)?)(?= |$)')) {
            $key = $counter.Groups['key'].Value
            if ($counters.ContainsKey($key)) { throw "Duplicate counter $key in $Name." }
            $counters[$key] = [double]::Parse($counter.Groups['value'].Value, $invariant)
        }
        foreach ($percentile in 'p50', 'p95', 'p99') {
            if (!$counters.ContainsKey($percentile)) { throw "Missing $percentile in $Name." }
        }
        if ($counters.p50 -gt $counters.p95 -or $counters.p95 -gt $counters.p99 -or $counters.p99 -le 0) {
            throw "Invalid latency percentiles in $Name."
        }
        if ($Resp) {
            if ($counters.reads -le 0 -or $counters.reads -ne $counters.writes -or
                $counters.operations -ne ($counters.reads + $counters.writes) -or $counters.operations % 1024 -ne 0) {
                throw "Invalid RESP read and write totals in $Name."
            }
        } elseif ($counters.latencySamples -le 0 -or $counters.writes -le 0 -or $counters.flushes -le 0) {
            throw "Missing Native latency, write or durability evidence in $Name."
        }
        if ($Candidate) {
            $requests = if ($Resp) { 'requests' } else { 'directRequests' }
            if (!$counters.ContainsKey('forwards') -or $counters.forwards -ne 0 -or
                ($Resp -and (!$counters.ContainsKey('redirects') -or $counters.redirects -ne 0)) -or
                $counters.operations -le 0 -or $counters[$requests] -ne $counters.operations) {
                throw "Rerouting or missing direct request counters in $Name for $clientCount clients."
            }
        }
        $reportsByClient[$clientCount] = $counters
    }

    if ($benchmarks.Count -ne $Clients.Count -or $reportsByClient.Count -ne $Clients.Count) {
        throw "Incomplete workload cases or log samples for $Name."
    }
    return @{ host = $report.HostEnvironmentInfo; benchmarks = $benchmarks; counters = $reportsByClient }
}

function Compare-Runs([string]$Protocol, [int[]]$Clients, [bool]$Resp) {
    $prefix = if ($Resp) { 'resp-' } else { '' }
    $baseline = Read-BenchmarkRun ($prefix + 'baseline') $Clients $Resp $false
    $candidate = Read-BenchmarkRun ($prefix + 'candidate') $Clients $Resp $true
    foreach ($field in 'BenchmarkDotNetVersion', 'OsVersion', 'ProcessorName', 'PhysicalCoreCount', 'LogicalCoreCount',
                       'RuntimeVersion', 'DotNetCliVersion', 'Architecture', 'HasRyuJit', 'Configuration') {
        if ([string]::IsNullOrWhiteSpace([string]$baseline.host[$field]) -or $baseline.host[$field] -cne $candidate.host[$field]) {
            throw "Incomparable $Protocol reports: host field $field differs or is absent."
        }
    }
    if ($baseline.host.RuntimeVersion -notmatch '^\.NET 10\.') {
        throw "The $Protocol benchmark did not run on .NET 10."
    }
    foreach ($clientCount in $Clients) {
        $left = $baseline.benchmarks[$clientCount]
        $right = $candidate.benchmarks[$clientCount]
        $before = $baseline.counters[$clientCount]
        $after = $candidate.counters[$clientCount]
        if ([string]::IsNullOrWhiteSpace($left.job) -or $left.job -cne $right.job -or
            ($Resp -and $before.operations -ne $after.operations) -or
            (!$Resp -and ($before.latencySamples -ne $after.latencySamples -or $before.writes -ne $after.writes))) {
            throw "Incomparable $Protocol workload for $clientCount clients."
        }
        [ordered]@{
            protocol = $Protocol
            clients = $clientCount
            runtime = $candidate.host.RuntimeVersion
            baseline = @{ meanNs = $left.meanNs; bytesPerOperation = $left.bytesPerOperation; counters = $before }
            candidate = @{ meanNs = $right.meanNs; bytesPerOperation = $right.bytesPerOperation; counters = $after }
        }
    }
}

$revision = Get-Content -LiteralPath (Join-Path $Results 'revision.json') -Raw | ConvertFrom-Json -AsHashtable
if ($revision.workflow -notmatch '^[0-9a-f]{40}$' -or $revision.tested -cne $TestedRevision -or $revision.workload -cne $Workload -or
    $revision.baselineMode -cne 'quorum-static' -or $revision.candidateMode -cne 'dynamic') {
    throw 'Routing benchmark revision, workload, or modes do not match this run.'
}
$cases = @(Compare-Runs 'Native' @(1, 48, 256) $false; Compare-Runs 'RESP' @(1, 48) $true)
[ordered]@{ revision = $revision; scope = 'steady-state-routing'; cases = $cases } |
    ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $OutputPath -Encoding utf8
"Validated $($cases.Count) matched $Workload Native and RESP benchmark cases."
