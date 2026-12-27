[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Results,
    [Parameter(Mandatory)][string]$RevisionFile,
    [Parameter(Mandatory)][ValidatePattern('^[0-9a-f]{40}$')][string]$TestedRevision,
    [switch]$RequireElection
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Read-Evidence([string]$Path) {
    if (!(Test-Path -LiteralPath $Path -PathType Leaf) -or (Get-Item -LiteralPath $Path).Length -eq 0) {
        throw "Missing handoff evidence at $Path."
    }
    Get-Content -LiteralPath $Path -Raw | ConvertFrom-Json -AsHashtable
}

function Test-HandoffIdentity($Value) {
    return $Value -is [string] -and $Value -cmatch '^[0-9a-f]{32}$' -and $Value -cne [guid]::Empty.ToString('N')
}

function Assert-HandoffTimeline($Batches, $Fault, $Timing, [int]$Replicas) {
    if ($Batches.ticksPerSecond -le 0 -or $Batches.ticksPerSecond -ne $Timing.frequency -or
        $Batches.sourceGroup -cne $Fault.sourceGroup -or $Batches.targetGroup -cne $Fault.targetGroup -or
        $Timing.cutoverAt -ne $Fault.cutoverAt -or $Timing.faultAt -ne $Fault.faultAt -or
        $Timing.authorityObservedAt -ne $Fault.recoveredAt -or $Timing.joinAt -ge $Timing.cutoverAt -or
        $Timing.cutoverAt -ge $Timing.faultAt -or $Timing.exitedAt -ne $Fault.exitedAt -or
        $Timing.faultAt -gt $Timing.exitedAt -or $Timing.exitedAt -ge $Timing.authorityObservedAt -or
        $Timing.firstSuccessfulReadMs + 0.000101 -lt (($Timing.exitedAt - $Timing.faultAt) * 1000.0 / $Timing.frequency)) {
        throw "RF$Replicas handoff timing and election reports disagree."
    }

    $attempts = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
    $completed = [Collections.Generic.List[double]]::new()
    $populated = $false
    $slowest = $null
    foreach ($batch in $Batches.attempts) {
        if (!(Test-HandoffIdentity $batch.attempt) -or !$attempts.Add($batch.attempt) -or
            !(Test-HandoffIdentity $batch.sourceGroup) -or !(Test-HandoffIdentity $batch.targetGroup) -or
            $batch.sourceGroup -ceq $batch.targetGroup) {
            throw "RF$Replicas invalid or duplicate handoff identity."
        }

        # Keep aborted and partial observations without counting them as successful fences.
        $phase = $batch.boundaries
        $complete = $null -eq $batch.abortedAt -and $phase.begun -gt 0 -and $batch.frozenAt -ge $phase.begun -and
            $batch.sealedAt -ge $batch.frozenAt -and $phase['target-ready'] -ge $batch.sealedAt -and
            $phase.decision -ge $phase['target-ready'] -and $phase['target-applied'] -ge $phase.decision -and
            $batch.activatedAt -ge $phase['target-applied'] -and $batch.activatedAt -gt $batch.frozenAt
        if ($complete -ne ($null -ne $batch.stallMs)) {
            throw "RF$Replicas stall measurement disagrees with attempt $($batch.attempt)."
        }
        if (!$complete) { continue }
        $expected = ($batch.activatedAt - $batch.frozenAt) * 1000.0 / $Batches.ticksPerSecond
        # Stopwatch.GetElapsedTime rounds down to TimeSpan ticks (100 ns).
        if ($batch.stallMs -le 0 -or [math]::Abs($batch.stallMs - $expected) -gt 0.000101) {
            throw "RF$Replicas invalid stall duration for attempt $($batch.attempt)."
        }
        if ($batch.sourceGroup -cne $Fault.sourceGroup -or $batch.targetGroup -cne $Fault.targetGroup) { continue }
        if ($phase.begun -lt $Timing.joinAt -or $batch.activatedAt -gt $Timing.faultAt) {
            throw "RF$Replicas selected batch lies outside the handoff interval."
        }
        $completed.Add($batch.stallMs)
        if ($null -eq $slowest -or $batch.stallMs -gt $slowest.stallMs) { $slowest = $batch }
        if ($batch.keys -gt 0 -and $batch.bytes -gt 0) { $populated = $true }
    }
    $completed.Sort()
    if (!$populated -or $completed.Count -ne $Batches.completedSamples -or
        $Batches.p99StallMs -ne $completed[[int][math]::Ceiling($completed.Count * 0.99) - 1] -or
        $Batches.slowestStallMs -ne $completed[-1] -or $Batches.slowestBatch.attempt -cne $slowest.attempt -or
        $Batches.slowestBatch.sourceGroup -cne $Fault.sourceGroup -or $Batches.slowestBatch.targetGroup -cne $Fault.targetGroup -or
        $Batches.slowestBatch.stallMs -ne $slowest.stallMs) {
        throw "RF$Replicas has no complete populated handoff or inconsistent selected range statistics."
    }
}

function Assert-ClockEvidence([string]$Path, [int]$Replicas) {
    $clock = Read-Evidence $Path
    if ($clock.voters -isnot [array] -or $clock.voters.Count -ne $Replicas -or
        @($clock.voters | Where-Object { $_ -isnot [string] -or [string]::IsNullOrWhiteSpace($_) }).Count -ne 0 -or
        @($clock.voters | Sort-Object -Unique -CaseSensitive).Count -ne $Replicas -or $clock.voters -cnotcontains 'clock-candidate') {
        throw "RF$Replicas is missing a distinct clock-fault voter set including the stepped candidate."
    }
    if ($clock.replicas -ne $Replicas -or !(Test-HandoffIdentity $clock.group) -or $clock.epoch -ne 3 -or
        [string]::IsNullOrWhiteSpace($clock.victim) -or [string]::IsNullOrWhiteSpace($clock.replacement) -or
        $clock.victim -eq $clock.replacement -or $clock.victimTerm -lt 2 -or $clock.replacementTerm -le $clock.victimTerm) {
        throw "RF$Replicas has incomplete clock-fault election evidence."
    }
    if ($clock.refusalStatus -cne 'Unavailable' -or $clock.refusalDetail -cne 'replica_expiration_pending' -or $clock.recoveredValue -cne 'before-expiry' -or
        $clock.removed -isnot [bool] -or !$clock.removed -or $clock.recreatedValue -cne 'fresh-after-delete') {
        throw "RF$Replicas did not preserve the pre-deadline value through refusal, election and explicit recreation."
    }
    $refused = [datetimeoffset]$clock.refusedUnskewedUtc
    $recovered = [datetimeoffset]$clock.recoveredUnskewedUtc
    $deleted = [datetimeoffset]$clock.missAfterDeleteUtc
    $recreated = [datetimeoffset]$clock.recreatedUnskewedUtc
    $deadline = [datetimeoffset]$clock.originalDeadlineUtc
    $margin = $clock.referenceMarginSeconds
    $baseline = [datetimeoffset]$clock.probeBaselineDeadlineUtc
    $stepped = [datetimeoffset]$clock.probeSteppedDeadlineUtc
    $restored = [datetimeoffset]$clock.probeRestoredDeadlineUtc
    if ($stepped -le $refused -or [math]::Abs(($baseline - $stepped).TotalSeconds - 240) -ge 1 -or
        [math]::Abs(($restored - $baseline).TotalSeconds) -ge 1) {
        throw "RF$Replicas did not demonstrate the clock step and recovery on the same long-lived probe."
    }
    if ($margin -ne 1 -or $clock.stepSeconds -ne 240 -or $refused -gt $recovered -or $recovered -gt $deleted -or
        $deleted -gt $recreated -or $recreated.AddSeconds($margin) -ge $deadline -or
        $refused.AddSeconds($clock.stepSeconds - $margin) -le $deadline -or
        [math]::Abs((([datetimeoffset]$clock.recoveredDeadlineUtc) - $deadline).TotalSeconds) -ge $margin) {
        throw "RF$Replicas has inconsistent clock-fault timestamps or a changed deadline."
    }
}

$revision = Read-Evidence $RevisionFile
if ($revision.tested -cne $TestedRevision) {
    throw "The handoff report names $($revision.tested), expected $TestedRevision."
}

$cases = foreach ($replicas in 3, 5) {
    $prefix = "$replicas-replicas-handoff"
    $batches = Read-Evidence (Join-Path $Results "$prefix.batches.json")
    $timing = Read-Evidence (Join-Path $Results "$prefix.timing.json")
    $fault = Read-Evidence (Join-Path $Results "$prefix.fault.json")
    $restart = Read-Evidence (Join-Path $Results "$prefix.restart.json")
    $resp = Read-Evidence (Join-Path $Results "$replicas-replicas-resp-handoff.json")

    Assert-HandoffTimeline $batches $fault $timing $replicas
    if ($fault.voters.Count -ne $replicas -or @($fault.voters | Sort-Object -Unique -CaseSensitive).Count -ne $replicas -or
        $fault.voters -cnotcontains 'history-candidate' -or $fault.sourceEpoch -ne 1 -or $fault.targetEpoch -ne ($fault.sourceEpoch + 2) -or
        $fault.targetGroup -eq $fault.sourceGroup -or $fault.promoted -eq $fault.victim -or $fault.promotedTerm -le $fault.victimTerm -or
        $timing.authorityObservedMs -le 0 -or $timing.firstSuccessfulReadMs -le 0) {
        throw "RF$replicas has incomplete Native cutover or election evidence."
    }
    if ($restart.seedless -ne $true -or $restart.startedNodes -ne ($replicas + 1) -or
        $restart.movingGroup -ne $fault.targetGroup -or $restart.movingEpoch -ne $fault.targetEpoch -or
        $restart.stoppingAt -gt $restart.stoppedAt -or $restart.stoppedAt -gt $restart.startingAt -or
        $restart.startingAt -gt $restart.startedAt -or $restart.startedAt -gt $restart.verifiedAt) {
        throw "RF$replicas has incomplete seedless restart evidence."
    }
    if ($resp.replicas -ne $replicas -or $resp.recovery.replacementTerm -le $resp.recovery.victimTerm -or
        $resp.recovery.authorityObservedMs -le 0 -or $resp.recovery.firstSuccessfulReadMs -le 0) {
        throw "RF$replicas has incomplete RESP election evidence."
    }

    $histories = @("$prefix.before-restart.history.json", "$prefix.history.json")
    foreach ($history in $histories) {
        $path = Join-Path $Results $history
        if (!(Test-Path -LiteralPath $path -PathType Leaf) -or (Get-Item -LiteralPath $path).Length -eq 0) {
            throw "RF$replicas is missing $history."
        }
    }

    $clockFile = $null
    if ($revision['runtime'] -ceq 'linux' -and $revision['workload'] -ceq 'dynamic-correctness-rf3-rf5') {
        $clockFile = "rf$replicas-clock-expiry.json"
        Assert-ClockEvidence (Join-Path $Results $clockFile) $replicas
    }

    $electionFile = $null
    if ($RequireElection) {
        $electionFile = "$replicas-replicas-joined-follower.json"
        $election = Read-Evidence (Join-Path $Results $electionFile)
        if (@($election.voters | Sort-Object -Unique).Count -ne $replicas -or $election.joinedTerm -le $election.incumbentTerm -or
            $election.electedJoiner -eq $election.killedIncumbent -or @($election.staleVotersRestarted).Count -eq 0 -or
            $election.joinerTermAtStop -lt $election.joinedTerm -or $election.successor -eq $election.electedJoiner -or
            $election.successorTerm -le $election.joinerTermAtStop -or
            $election.recoveredReadAt -le $election.joinerStoppedAt -or $election.successorWriteAt -lt $election.recoveredReadAt -or
            $election.successorReadback -cne 'written-after-promoted-exit') {
            throw "RF$replicas has incomplete promoted follower evidence."
        }
    }

    [ordered]@{
        replicas = $replicas
        sourceGroup = $batches.sourceGroup
        targetGroup = $batches.targetGroup
        nativeTiming = "$prefix.timing.json"
        nativeFault = "$prefix.fault.json"
        nativeRestart = "$prefix.restart.json"
        batchPhases = "$prefix.batches.json"
        nativeHistories = $histories
        respTiming = "$replicas-replicas-resp-handoff.json"
        promotedFollower = $electionFile
        clockExpiry = $clockFile
    }
}

[ordered]@{
    tested = $TestedRevision
    targetFramework = 'net10.0'
    runner = $env:RUNNER_OS
    schedule = 'fixed-regression'
    cases = @($cases)
} | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $Results 'handoff-evidence.json') -Encoding utf8
