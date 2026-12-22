param(
    [Parameter(Mandatory)] [string] $Results,
    [Parameter(Mandatory)] [ValidatePattern('^[a-f0-9]{40}$')] [string] $Revision,
    [Parameter(Mandatory)] [ValidateSet('uniform', 'tagged', 'skewed', 'large', 'hot')] [string] $Workload
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$run = Get-Content -Raw (Join-Path $Results 'rebalance.json') | ConvertFrom-Json -AsHashtable
$batches = Get-Content -Raw (Join-Path $Results 'rebalance.batches.json') | ConvertFrom-Json -AsHashtable

function Test-RangeIdentity($Value) {
    return $Value -is [string] -and $Value -cmatch '^[0-9a-f]{32}$' -and $Value -cne [guid]::Empty.ToString('N')
}

if ($run.revision -cne $Revision -or $run.workload -cne $Workload -or $run.joinToCutoverMs -le 0 -or
    $run.replicas -ne 3 -or !(Test-RangeIdentity $run.sourceGroup) -or !(Test-RangeIdentity $run.targetGroup) -or
    $run.sourceGroup -ceq $run.targetGroup -or $batches.sourceGroup -cne $run.sourceGroup -or $batches.targetGroup -cne $run.targetGroup) {
    throw 'Invalid revision, workload, replication, range owners or timing.'
}

function Format-Metric($Value) {
    if ($null -eq $Value) { return 'n/a' }
    return ([double] $Value).ToString('0.###', [cultureinfo]::InvariantCulture)
}

$attempts = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
foreach ($batch in $batches.attempts) {
    if (!(Test-RangeIdentity $batch.attempt) -or !$attempts.Add($batch.attempt) -or
        !(Test-RangeIdentity $batch.sourceGroup) -or !(Test-RangeIdentity $batch.targetGroup) -or
        $batch.sourceGroup -ceq $batch.targetGroup) {
        throw 'Duplicate or invalid range handoff attempt.'
    }
}
$completed = @($batches.attempts | Where-Object {
    $_.sourceGroup -ceq $run.sourceGroup -and $_.targetGroup -ceq $run.targetGroup -and
        $_.activatedAt -gt $_.frozenAt -and $_.frozenAt -gt 0 -and $_.stallMs -gt 0
})
$populated = @($completed | Where-Object { $_.bytes -gt 0 -and $_.keys -gt 0 })
if ($populated.Count -eq 0) { throw 'No completed populated handoff.' }
$begun = ($completed | ForEach-Object { $_.boundaries.begun } | Measure-Object -Minimum).Minimum
$activated = ($completed.activatedAt | Measure-Object -Maximum).Maximum
if ($begun -le 0 -or $activated -le $begun -or $batches.ticksPerSecond -le 0) { throw 'Missing handoff timestamps.' }
$handoff = [ordered]@{
    completedBatches = $completed.Count
    logicalImageBytes = ($completed.bytes | Measure-Object -Sum).Sum
    firstBatchToActivationMs = ($activated - $begun) * 1000.0 / $batches.ticksPerSecond
    maxFenceMs = ($completed.stallMs | Measure-Object -Maximum).Maximum
}
$lines = @(
    "### Rebalance $Workload ($Revision)"
    ''
    "Join to cutover $(Format-Metric $run.joinToCutoverMs) ms. First batch to last activation $(Format-Metric $handoff.firstBatchToActivationMs) ms."
    "Completed batches $($completed.Count). Longest fence $(Format-Metric $handoff.maxFenceMs) ms. Image bytes $($handoff.logicalImageBytes)."
    ''
    '| Phase | Successful ops/s | Transport failures | Unknown commits | Read count | Read p50/p95/p99 ms | Write count | Write p50/p95/p99 ms |'
    '| --- | ---: | ---: | ---: | ---: | --- | ---: | --- |'
)
foreach ($phase in 'beforeJoin', 'duringJoin', 'duringFence', 'afterCutover') {
    $sample = $run[$phase]
    if ($sample.seconds -le 0 -or $sample.transportFailures -lt 0 -or $sample.unknownCommits -lt 0 -or $sample.successfulPerSecond -lt 0) {
        throw "Invalid foreground interval $phase."
    }
    $row = @($phase, (Format-Metric $sample.successfulPerSecond), $sample.transportFailures, $sample.unknownCommits)
    foreach ($type in 'reads', 'writes') {
        $d = $sample[$type]
        if ($d.count -lt 0 -or ($phase -ne 'duringFence' -and $d.count -eq 0)) {
            throw "Insufficient successful $type for $phase."
        }
        $previous = 0
        $values = foreach ($limit in 1, 20, 100) {
            $field = @{1='p50Ms'; 20='p95Ms'; 100='p99Ms'}[$limit]
            $value = $d[$field]
            if (!$d.Contains($field) -or (($d.count -ge $limit) -ne ($null -ne $value)) -or
                ($null -ne $value -and $value -lt $previous)) {
                throw "Invalid $field for $type in $phase."
            }
            $previous = $value
            Format-Metric $value
        }
        $row += @($d.count, ($values -join ' / '))
    }
    $lines += '| ' + ($row -join ' | ') + ' |'
}
$lines += @('', 'Calls are grouped by start time. Fence windows overlap the join interval. Missing percentiles have too few successful calls.', '')
foreach ($phase in 'beforeJoin', 'joined', 'afterCutover') {
    $nodes = $run.serverMemory[$phase]
    $expected = if ($phase -eq 'beforeJoin') { $run.replicas } else { $run.replicas + 1 }
    if ($nodes.Count -ne $expected -or @($nodes | Where-Object { $_.workingSetBytes -le 0 -or $_.peakWorkingSetBytes -le 0 }).Count) {
        throw "Missing server memory readings for $phase."
    }
    $total = ($nodes.workingSetBytes | Measure-Object -Sum).Sum
    $lines += "- $phase working set across $expected servers $(Format-Metric ($total / 1MB)) MiB"
}
foreach ($snapshot in 'before', 'after') {
    $expected = if ($snapshot -eq 'before') { $run.replicas } else { $run.replicas + 1 }
    $files = @(Get-ChildItem -LiteralPath $Results -File -Filter "rebalance.$snapshot.node-*.prom" | Where-Object Length -gt 0)
    if ($files.Count -ne $expected) { throw "Expected $expected node metrics files for $snapshot." }
}

$run['handoff'] = $handoff
$run | ConvertTo-Json -Depth 12 | Set-Content -Encoding utf8 (Join-Path $Results 'rebalance-summary.json')
$lines | Set-Content -Encoding utf8 (Join-Path $Results 'rebalance-summary.md')
if ($env:GITHUB_STEP_SUMMARY) { $lines | Add-Content -Encoding utf8 $env:GITHUB_STEP_SUMMARY }
