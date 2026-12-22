[CmdletBinding()]
param()

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$path = [IO.Path]::GetTempFileName()

# Two overlapping deletes, one winner, two reads on each side of recovery.
$original = @{
    keys = @('left','right')
    accepted = $true
    recovery = 15
    order = @(1,5,3,7,4,11,13,16,18)
    events = @(
        @{Start=1; End=2; Kind=2; Result=0}
        @{Start=3; End=10; Kind=0; Result=2}
        @{Start=4; End=9; Kind=0; Result=0}
        @{Start=5; End=6; Kind=5; Result=1}
        @{Start=7; End=8; Kind=6; Result=0}
        @{Start=11; End=12; Kind=5; Result=0}
        @{Start=13; End=14; Kind=6; Result=0}
        @{Start=16; End=17; Kind=5; Result=0}
        @{Start=18; End=19; Kind=6; Result=0}
    )
} | ConvertTo-Json -Depth 5

$mutations = [ordered]@{
    valid = {}
    missingOperation = { $report.events = $report.events[1..8] }
    secondWinner = { $report.events[2].Result = 2 }
    duplicateCall = { $report.order[3] = 3 }
    reversedReads = { $report.order[5] = 13; $report.order[6] = 11 }
    stale = { $report.events[-1].Result = 2 }
    repeatedKey = { $report.events[-1].Kind = 5 }
    invalidBoundary = { $report.recovery = 14 }
    negativeVerdict = { $report.accepted = $false }
}
try {
    foreach ($case in $mutations.Keys) {
        $report = $original | ConvertFrom-Json
        & $mutations[$case]
        $report | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $path
        try { & "$PSScriptRoot/verify-atomic-history.ps1" -Recovery $path }
        catch {
            if ($case -eq 'valid' -or $_.Exception -isnot [Management.Automation.RuntimeException]) { throw }
            continue
        }
        if ($case -ne 'valid') { throw "Accepted invalid history: $case" }
    }
    Write-Output "Passed $($mutations.Count) atomic replay controls"
}
finally { Remove-Item -LiteralPath $path }
