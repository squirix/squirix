[CmdletBinding()]
param()
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$path = [IO.Path]::GetTempFileName()
function New-Observation([int]$index, [int]$slot, [string]$protocol, [string]$command, [string]$result) {
    [ordered]@{
        invoked = $index; completed = $index + 1; endpoint = 'https://localhost:443'; term = 2
        protocol = $protocol; slot = $slot; group = 'a'; epoch = 2; attempt = [int]($result -eq 'refused')
        cache = 'scope'; key = "$protocol-$slot"; command = $command; result = $result; value = "value-$protocol-$slot"
    }
}
$slots = @(@{slot=0; owner='a'; epoch=2; start=0; end='100'}, @{slot=1; owner='a'; epoch=2; start=[bigint]::Parse('9223372036854775811'); end='18446744073709551616'})
$writes = @()
$reads = @()
foreach ($p in 'Native','RESP') {
    foreach ($n in 0,1) {
        $writes += New-Observation (1 + 2 * $writes.Count) $n $p SET ack
        $reads += New-Observation (22 + 2 * $reads.Count) $n $p GET value
    }
}
foreach ($p in 'Native','RESP') {
    foreach ($cmd in 'GET','SET') { $writes += New-Observation (1 + 2 * $writes.Count) 0 $p $cmd refused }
}
$create = New-Observation 17 0 Native ADD ack
$create.key = 'created'
$writes += $create
$original = @(
    @{phase='both-frozen'; position=19; modelAccepted=$true; slots=$slots; clients=$writes}
    @{phase='election'; position=20; clients=@()}
    @{phase='cold-restart'; position=21; modelAccepted=$true; slots=$slots; clients=@()}
    @{phase='verified-cold-restart'; position=30; modelAccepted=$true; slots=$slots; clients=$reads}
) | ConvertTo-Json -Depth 8
$cases = [ordered]@{
    valid = { }
    missingRestart = { $rows[-2].phase='other' }
    stale = { $rows[-1].clients[0].value='old' }
    missingRead = { $rows[-1].clients = $rows[-1].clients[1..3] }
    duplicatePosition = { $rows[0].clients[1].completed=2 }
    wrongOwner = { $rows[-1].clients[0].group='b' }
    rejectedModel = { $rows[0].modelAccepted=$false }
    missingModel = { $rows[0].PSObject.Properties.Remove('modelAccepted') }
    swappedRange = { $rows[-1].clients[0].slot=1 }
    missingRange = { $rows[-2].slots = @($rows[-2].slots[0]) }
    duplicateRange = { $rows[0].slots[1].slot=0 }
    changedBoundary = { $rows[-1].slots[0].end='99' }
}
try {
    $missed = @()
    foreach ($case in $cases.Keys) {
        $rows = $original | ConvertFrom-Json
        & $cases[$case]
        $rows | ForEach-Object { ConvertTo-Json -InputObject $_ -Depth 8 -Compress } | Set-Content -LiteralPath $path
        $accepted = $true
        try { & "$PSScriptRoot/verify-parallel-clients.ps1" -Path $path }
        catch {
            if ($case -eq 'valid') { throw }
            $accepted = $false
            Write-Output "$case rejected: $($_.Exception.Message)"
        }
        if ($accepted -and $case -ne 'valid') { $missed += $case }
    }
    if ($missed.Count) { throw "Accepted invalid cases: $($missed -join ', ')" }
    Write-Output "All $($cases.Count) checker controls passed"
}
finally { Remove-Item -LiteralPath $path }
