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

function Assert-ClockEvidence([string]$Path, [int]$Replicas) {
    $clock = Read-Evidence $Path
    if ($clock.voters -isnot [array] -or $clock.voters.Count -ne $Replicas -or
        @($clock.voters | Where-Object { $_ -isnot [string] -or [string]::IsNullOrWhiteSpace($_) }).Count -ne 0 -or
        @($clock.voters | Sort-Object -Unique -CaseSensitive).Count -ne $Replicas -or $clock.voters -cnotcontains 'clock-candidate') {
        throw "RF$Replicas is missing a distinct clock-fault voter set including the stepped candidate."
    }
    if ($clock.replicas -ne $Replicas -or [string]::IsNullOrWhiteSpace($clock.group) -or $clock.epoch -lt 2 -or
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

    $moving = @($batches.attempts | Where-Object {
        $_.slot -eq $batches.movingSlot -and $_.keys -gt 0 -and $_.bytes -gt 0 -and $_.stallMs -gt 0
    })
    if ($moving.Count -eq 0 -or $batches.completedSamples -le 0 -or $batches.p99StallMs -le 0) {
        throw "RF$replicas has no completed populated handoff sample for the diagnostic slot."
    }
    if (@($fault.voters | Sort-Object -Unique).Count -ne $replicas -or $fault.targetEpoch -le $fault.sourceEpoch -or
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
        slot = $batches.movingSlot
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
