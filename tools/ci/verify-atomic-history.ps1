[CmdletBinding(DefaultParameterSetName='Hosting')]
param(
    [Parameter(Mandatory, ParameterSetName='Hosting')][string]$Trx,
    [Parameter(Mandatory, ParameterSetName='Recovery')][string]$Recovery
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

# Replay the recorded order without using the reference model's search.
function Test-AtomicOrder($record, [string]$scenario) {
    $restart = $scenario -eq 'Recovery'
    $partial = $scenario.StartsWith('QueuedBatch')
    $expected = if ($partial) { 15 } else { 9 }
    if ($record.events.Count -ne $expected -or $record.order.Count -ne $expected) {
        throw "Incomplete atomic history in $scenario."
    }
    $positions = [Collections.Generic.HashSet[int]]::new()
    $pending = @{}
    foreach ($event in $record.events) {
        if ($event.Start -isnot [long] -or $event.End -isnot [long] -or $event.Kind -isnot [long] -or
            $event.Result -isnot [long] -or $event.Start -le 0 -or $event.End -le $event.Start -or
            !$positions.Add($event.Start) -or !$positions.Add($event.End)) {
            throw "Invalid interval in $scenario."
        }
        $pending[[int]$event.Start] = $event
    }
    if ($restart) {
        if ($record.accepted -isnot [bool] -or !$record.accepted -or $record.keys.Count -ne 2 -or
            !$record.keys[0] -or !$record.keys[1] -or $record.keys[0] -ceq $record.keys[1] -or
            $record.recovery -ne 15 -or !$positions.Add($record.recovery)) {
            throw "Missing recovery boundary in $scenario."
        }
        $after = @($record.events | Where-Object Start -gt $record.recovery)
        if ($after.Count -ne 2 -or (($after.Kind | Sort-Object) -join ',') -ne '5,6' -or
            @($after | Where-Object Result -ne 0).Count) {
            throw "Incomplete recovered pair in $scenario."
        }
        $kinds = '0,0,2,5,5,5,6,6,6'
    } else {
        $remove = $pending[[int]$record.invoked]
        if (!$record.first -or !$record.second -or $record.first -ceq $record.second -or
            $record.OperationId -cnotmatch '^[0-9a-f]{32}$' -or $record.previous -lt 1 -or
            $record.elected -le $record.previous -or !$remove -or $remove.Kind -ne 0 -or
            $remove.Result -ne 2 -or $record.invoked -ge $record.lostAt -or
            $record.lostAt -ge $record.retryAt -or $record.retryAt -ge $remove.End -or
            !$positions.Add($record.lostAt) -or !$positions.Add($record.retryAt)) {
            throw "Invalid lost reply or election in $scenario."
        }
        foreach ($kind in 5,6) {
            $reads = @($record.events | Where-Object Kind -eq $kind)
            $beforeLoss = @($reads | Where-Object { $_.Start -gt $remove.Start -and $_.End -lt $record.lostAt -and $_.Result -eq 0 })
            $beforeRetry = @($reads | Where-Object { $_.Start -gt $record.lostAt -and $_.End -lt $record.retryAt -and $_.Result -eq 0 })
            $afterRetry = @($reads | Where-Object { $_.Start -gt $remove.End -and $_.Result -eq ($kind - 4) })
            if ($beforeLoss.Count -ne 1 -or $beforeRetry.Count -ne 1 -or $afterRetry.Count -ne 1) {
                throw "Missing retry observation in $scenario."
            }
        }
        foreach ($kind in 3,4) {
            $write = @($record.events | Where-Object { $_.Kind -eq $kind -and $_.Start -gt $record.lostAt -and $_.End -lt $record.retryAt })
            if ($write.Count -ne 1) { throw "Missing pre-retry replacement in $scenario." }
        }
        $kinds = if ($partial) { '0,2,2,3,4,5,5,5,5,5,6,6,6,6,6' } else { '0,3,4,5,5,5,6,6,6' }
    }
    if ((($record.events.Kind | Sort-Object) -join ',') -ne $kinds -or $positions.Contains(0) -or
        ($positions | Measure-Object -Maximum).Maximum -ne $positions.Count) {
        throw "Missing operation or position in $scenario."
    }

    $first = 1
    $second = 2
    $latest = 0
    foreach ($start in $record.order) {
        $call = $pending[[int]$start]
        if ($start -isnot [long] -or !$call -or $call.End -le $latest) { throw "Duplicate or out-of-order call at $start in $scenario." }
        $pending.Remove([int]$start)
        $latest = [Math]::Max([int]$latest, [int]$start)
        $result = switch ($call.Kind) {
            0 { [int]($first -ne 0) + [int]($second -ne 0); $first = 0; $second = 0 }
            2 { 0 }
            3 { $first = 1; 1 }
            4 { $second = 2; 2 }
            5 { $first }
            6 { $second }
            default { throw "Unknown operation at $start in $scenario." }
        }
        if ($call.Result -ne $result) { throw "Impossible joint result at $start in $scenario." }
    }
    Write-Output "$scenario verified $expected atomic operations"
}

if ($PSCmdlet.ParameterSetName -eq 'Recovery') {
    Test-AtomicOrder (Get-Content -Raw -LiteralPath $Recovery | ConvertFrom-Json) 'Recovery'
    return
}
[xml]$report = Get-Content -Raw -LiteralPath $Trx
foreach ($name in 'AtomicRetrySurvivesElection', 'QueuedBatchSurvivesPartialMove') {
    foreach ($rf in 3,5) {
        $scenario = "$name($rf)"
        $cases = @($report.TestRun.Results.UnitTestResult | Where-Object testName -ceq $scenario)
        if ($cases.Count -ne 1 -or $cases[0].outcome -cne 'Passed') { throw "Missing passing $scenario." }
        $lines = @($cases[0].Output.StdOut -split '\r?\n' | Where-Object { $_.StartsWith('atomic-history ') })
        if ($lines.Count -ne 1) { throw "Expected one atomic witness in $scenario." }
        $record = $lines[0].Substring(15) | ConvertFrom-Json
        $confirmation = "atomic-retry id=$($record.OperationId) term=$($record.previous)->$($record.elected) removed=2 replacements=2"
        $stdout = $cases[0].Output.StdOut -split '\r?\n'
        if ($stdout -cnotcontains $confirmation) { throw "Unconfirmed retry identity in $scenario." }
        if ($name -eq 'QueuedBatchSurvivesPartialMove') {
            $cuts = @($stdout | Where-Object { $_ -cmatch '^atomic-fence term=(\d+)->(\d+) attempt=[0-9a-f-]{36} revision=[1-9]\d* effects=0$' })
            if ($cuts.Count -ne 1 -or $cuts[0] -cnotmatch '^atomic-fence term=(\d+)->(\d+)' -or
                [long]$Matches[2] -le [long]$Matches[1]) { throw "Missing partial move election in $scenario." }
        }
        Test-AtomicOrder $record $scenario
    }
}
