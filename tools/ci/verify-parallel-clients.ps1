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
$previous = 0
foreach ($row in $trace) {
    if (!$positions.Add($row.position) -or $row.position -le $previous) {
        throw "Invalid boundary at $($row.phase) in $Path."
    }
    foreach ($call in $row.clients) {
        $where = "$Path at $($call.invoked) slot=$($call.slot) attempt=$($call.attempt) key=$($call.key)"
        if ($call.invoked -le $previous -or $call.completed -le $call.invoked -or $call.completed -ge $row.position -or
            !$positions.Add($call.invoked) -or !$positions.Add($call.completed) -or !$call.endpoint -or !$call.group -or
            $call.term -le 0 -or $call.protocol -cnotin 'Native', 'RESP') {
            throw "Invalid client event in $where."
        }
        if ($call.result -ceq 'refused') {
            if ($call.attempt -gt 0) { $null = $refusals.Add("$($call.protocol)/$($call.command)") }
            continue
        }
        $id = "$($call.cache)/$($call.key)"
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
