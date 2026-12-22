[CmdletBinding()]
param([Parameter(Mandatory)][string]$Path)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$trace = @(Get-Content -LiteralPath $Path | ForEach-Object { $_ | ConvertFrom-Json })
if ($trace.Count -lt 2 -or $trace[-2].phase -ne 'cold-restart' -or $trace[-1].phase -ne 'verified-cold-restart') {
    throw "Missing restart boundary in $Path."
}

# The fixture issues SETs sequentially per key. Only conditional creates race on the same key.
$values = [System.Collections.Generic.Dictionary[string,string]]::new([StringComparer]::Ordinal)
$created = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
$recovered = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
$positions = [System.Collections.Generic.HashSet[long]]::new()
$refusals = [System.Collections.Generic.HashSet[string]]::new()
$bounds = @{}
$keySlots = [System.Collections.Generic.Dictionary[string,long]]::new([StringComparer]::Ordinal)
$previous = 0
foreach ($row in $trace) {
    if (!$positions.Add($row.position) -or $row.position -le $previous) {
        throw "Invalid boundary at $($row.phase) in $Path."
    }
    # Elections drain clients but do not project a new range map.
    if ($row.phase -cne 'election') {
        if ($row.modelAccepted -isnot [bool] -or !$row.modelAccepted) {
            throw "Unconfirmed model transition at $($row.phase) in $Path."
        }
        $seen = [System.Collections.Generic.HashSet[long]]::new()
        foreach ($range in $row.slots) {
            $slot = [long]$range.slot
            $start = [bigint]$range.start
            $end = [bigint]::Parse($range.end, [Globalization.CultureInfo]::InvariantCulture)
            if (!$seen.Add($slot) -or $start -lt 0 -or $end -le $start -or $end -gt ([bigint]1 -shl 64)) {
                throw "Invalid range $slot in $Path."
            }
            if (!$previous) { $bounds[$slot] = "$start/$end" }
            if ($bounds[$slot] -cne "$start/$end") { throw "Changed range $slot in $Path." }
        }
        if (!$seen.Count -or $seen.Count -ne $bounds.Count) { throw "Incomplete range map in $Path." }
    }
    foreach ($call in $row.clients) {
        $where = "$Path at $($call.invoked) slot=$($call.slot) attempt=$($call.attempt) key=$($call.key)"
        if ($call.invoked -le $previous -or $call.completed -le $call.invoked -or $call.completed -ge $row.position -or
            !$positions.Add($call.invoked) -or !$positions.Add($call.completed) -or !$call.endpoint -or !$call.group -or
            $call.term -le 0 -or $call.protocol -cnotin 'Native', 'RESP') {
            throw "Invalid client event in $where."
        }
        $id = "$($call.cache)/$($call.key)"
        if (!$bounds.ContainsKey([long]$call.slot) -or ($keySlots.ContainsKey($id) -and $keySlots[$id] -ne $call.slot)) {
            throw "Wrong range in $where."
        }
        $keySlots[$id] = $call.slot
        if ($call.result -ceq 'refused') {
            if ($call.attempt -gt 0) { $null = $refusals.Add("$($call.protocol)/$($call.command)") }
            continue
        }
        switch -CaseSensitive ("$($call.command)/$($call.result)") {
            'SET/ack' {
                if ($row.phase -eq 'verified-cold-restart') { throw "Unexpected rewrite after restart in $where." }
                $values[$id] = $call.value
            }
            'GET/value' {
                if (!$values.ContainsKey($id) -or $values[$id] -cne $call.value) { throw "Stale read in $where." }
                if ($row.phase -eq 'verified-cold-restart') {
                    $owner = @($row.slots | Where-Object slot -eq $call.slot)
                    if ($owner.Count -ne 1 -or $owner[0].owner -ne $call.group -or $owner[0].epoch -ne $call.epoch) {
                        throw "Wrong recovered owner in $where."
                    }
                    $null = $recovered.Add($id)
                }
            }
            'ADD/ack' {
                if (!$created.Add($id)) { throw "Duplicate create in $where." }
            }
            default { throw "Unexpected client result in $where." }
        }
    }
    $previous = $row.position
}
if ($positions.Count -ne $previous -or $values.Count -ne 2 * $trace[-1].slots.Count -or
    !$recovered.SetEquals($values.Keys) -or $created.Count -eq 0) {
    throw "Incomplete client history or missing recovered values in $Path."
}
foreach ($protocol in 'Native', 'RESP') {
    foreach ($command in 'GET', 'SET') {
        if (!$refusals.Contains("$protocol/$command")) { throw "Missing fenced $protocol $command in $Path." }
    }
}
