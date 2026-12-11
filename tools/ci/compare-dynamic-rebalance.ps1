param(
    [Parameter(Mandatory)] [string] $Results,
    [Parameter(Mandatory)] [string] $BaselineRevision,
    [Parameter(Mandatory)] [string] $CandidateRevision,
    [Parameter(Mandatory)] [ValidateSet('uniform', 'tagged', 'skewed', 'large', 'hot')] [string] $Workload
)

$ErrorActionPreference = 'Stop'
$phases = @('beforeJoin', 'duringJoin', 'duringFence', 'afterCutover')

function Read-Run([string] $Label, [string] $Revision) {
    $directory = Join-Path $Results $Label
    $run = Get-Content -Raw (Join-Path $directory 'rebalance.json') | ConvertFrom-Json -AsHashtable
    if ($run.revision -cne $Revision -or $run.workload -cne $Workload -or $run.durationMs -le 0) {
        throw "Invalid revision, workload or timing in $Label."
    }

    foreach ($phase in $phases) {
        $sample = $run[$phase]
        if ($sample.seconds -le 0 -or $sample.failedOrAmbiguous -lt 0) {
            throw "Invalid foreground interval $phase in $Label."
        }

        foreach ($type in @('reads', 'writes')) {
            $distribution = $sample[$type]
            if ($distribution.count -lt 0 -or
                ($distribution.count -ge 100 -and ($null -eq $distribution.p99Ms -or $distribution.p99Ms -lt $distribution.p95Ms)) -or
                ($distribution.count -lt 100 -and $null -ne $distribution.p99Ms)) {
                throw "Invalid $type sample for $phase in $Label."
            }
            if ($phase -in @('beforeJoin', 'afterCutover') -and $distribution.count -le 0) {
                throw "No successful $type for $phase in $Label."
            }
        }
    }

    $batches = Get-Content -Raw (Join-Path $directory 'rebalance.batches.json') | ConvertFrom-Json -AsHashtable
    $populated = @($batches.attempts | Where-Object { $_.slot -eq $run.movingSlot -and $_.bytes -gt 0 -and $null -ne $_.stallMs })
    if ($populated.Count -eq 0 -or $batches.completedSamples -le 0) {
        throw "No completed populated handoff was observed in $Label."
    }

    foreach ($snapshot in @('before', 'after')) {
        $snapshots = @(Get-ChildItem -LiteralPath $directory -File -Filter "rebalance.$snapshot.node-*.prom" |
            Where-Object Length -gt 0)
        $expected = if ($snapshot -eq 'before') { $run.replicas } else { $run.replicas + 1 }
        if ($snapshots.Count -ne $expected) {
            throw "Expected $expected node metrics files for $snapshot in $Label."
        }
    }

    $run['handoff'] = @{
        completedBatches = $batches.completedSamples
        logicalImageBytes = ($populated.bytes | Measure-Object -Sum).Sum
        maxFenceMs = $batches.slowestStallMs
    }
    return $run
}

if ($BaselineRevision -notmatch '^[a-f0-9]{40}$' -or $CandidateRevision -notmatch '^[a-f0-9]{40}$' -or
    $BaselineRevision -eq $CandidateRevision) {
    throw 'Expected different, full baseline and candidate commit hashes.'
}
$baseline = Read-Run 'baseline' $BaselineRevision
$candidate = Read-Run 'candidate' $CandidateRevision
foreach ($field in @('runtime', 'replicas', 'workers', 'movingSlot', 'probeKeys', 'payloadBytes')) {
    if ($null -eq $baseline[$field] -or $baseline[$field] -cne $candidate[$field]) {
        throw "The baseline and candidate disagree on $field."
    }
}

$comparison = [ordered]@{
    workload = $Workload
    baseline = $baseline
    candidate = $candidate
    durationDeltaMs = $candidate.durationMs - $baseline.durationMs
    p99DeltaMs = @{}
}
foreach ($phase in $phases) {
    $deltas = @{}
    foreach ($type in @('reads', 'writes')) {
        $before = $baseline[$phase][$type].p99Ms
        $after = $candidate[$phase][$type].p99Ms
        $deltas[$type] = if ($null -ne $before -and $null -ne $after) { $after - $before } else { $null }
    }
    $comparison.p99DeltaMs[$phase] = $deltas
}

$comparison | ConvertTo-Json -Depth 12 | Set-Content -Encoding utf8 (Join-Path $Results 'rebalance-comparison.json')
