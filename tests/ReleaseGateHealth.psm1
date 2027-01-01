function Get-ReleaseGateProbeFailure {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)]$Snapshot,
        [Parameter(Mandatory)][ValidateSet('Readiness','Health')][string]$Check,
        [Nullable[int]]$ExpectedMaxServerMemoryMb = $null,
        [int]$QueryTimeoutSeconds = 5
    )

    if (-not $Snapshot.QuerySucceeded -or [long]$Snapshot.QueryDurationMs -gt ($QueryTimeoutSeconds * 1000)) {
        return "SQL liveness query did not answer within $QueryTimeoutSeconds seconds."
    }
    if ($Check -eq 'Readiness') {
        if (-not $Snapshot.AgentRunning) { return 'SQL Server Agent is not running.' }
        if ($null -ne $ExpectedMaxServerMemoryMb) {
            if ([int]$Snapshot.MaxServerMemoryMb -ne [int]$ExpectedMaxServerMemoryMb) {
                return "SQL Server memory setting is not applied (expected $([int]$ExpectedMaxServerMemoryMb) MB)."
            }
        } elseif ([int]$Snapshot.MaxServerMemoryMb -eq 2147483647) {
            return 'SQL Server max server memory is still unlimited.'
        }
        if (@($Snapshot.DatabasesNotOnline).Count -gt 0) {
            return "Base database $($Snapshot.DatabasesNotOnline[0]) is not ONLINE."
        }
    } elseif (-not $Snapshot.AgentRunning) {
        return 'SQL Server Agent stopped between suites.'
    }
    return $null
}

function Wait-ReleaseGateReadiness {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][scriptblock]$Probe,
        [Nullable[int]]$ExpectedMaxServerMemoryMb = $null,
        [ValidateRange(0,300)][int]$TimeoutSeconds = 60,
        [ValidateRange(1,30)][int]$PollSeconds = 2,
        [ValidateRange(1,30)][int]$QueryTimeoutSeconds = 5
    )

    $clock = [System.Diagnostics.Stopwatch]::StartNew()
    $lastFailure = 'SQL readiness query did not return.'
    do {
        try {
            $snapshot = & $Probe
            $lastFailure = Get-ReleaseGateProbeFailure -Snapshot $snapshot -Check Readiness -ExpectedMaxServerMemoryMb $ExpectedMaxServerMemoryMb -QueryTimeoutSeconds $QueryTimeoutSeconds
            if (-not $lastFailure) {
                return [pscustomobject]@{ Passed = $true; Reason = $null }
            }
        } catch {
            $lastFailure = "SQL readiness query failed ($($_.Exception.GetType().Name))."
        }
        if ($clock.Elapsed.TotalSeconds -ge $TimeoutSeconds) { break }
        $remaining = $TimeoutSeconds - $clock.Elapsed.TotalSeconds
        Start-Sleep -Seconds ([Math]::Min($PollSeconds, [Math]::Max(0, $remaining)))
    } while ($clock.Elapsed.TotalSeconds -lt $TimeoutSeconds)
    return [pscustomobject]@{ Passed = $false; Reason = $lastFailure }
}

function New-ReleaseGateHealthSkippedSuite {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$SuiteName,
        [Parameter(Mandatory)][string]$Commit,
        [Parameter(Mandatory)][ValidateSet('2019','2022','2025')][string]$Version,
        [Parameter(Mandatory)][string]$SqlBuild,
        [Parameter(Mandatory)][string]$At
    )
    [ordered]@{
        commit = $Commit
        sql_version = $Version
        sql_build = $SqlBuild
        started_at = $At
        ended_at = $At
        duration_ms = 0
        server_alive_at_end = $false
        suites = @([ordered]@{
            suite = $SuiteName
            expected_count = 1
            started_at = $At
            duration_ms = 0
            checks = @([ordered]@{
                check = 'not run'
                result = 'SKIPPED'
                reason = 'not run: server health probe failed after an earlier suite failure'
                issue = 'health-probe-failed'
                duration_ms = 0
            })
        })
    }
}

function Write-ReleaseGateHealthSkippedSuite {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$Path,
        [Parameter(Mandatory)][string]$SuiteName,
        [Parameter(Mandatory)][string]$Commit,
        [Parameter(Mandatory)][ValidateSet('2019','2022','2025')][string]$Version,
        [Parameter(Mandatory)][string]$SqlBuild,
        [Parameter(Mandatory)][string]$At
    )
    $record = New-ReleaseGateHealthSkippedSuite -SuiteName $SuiteName -Commit $Commit -Version $Version -SqlBuild $SqlBuild -At $At
    $record | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $Path -Encoding utf8
    return $record
}

function Write-ReleaseGateProviderDiagnostics {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)]$Environment,
        [Parameter(Mandatory)][string]$Path,
        [string]$ProviderCommandName = 'Get-SpStatUpdateSqlDiagnostics'
    )

    $record = [ordered]@{
        captured_at = [DateTimeOffset]::Now.ToString('o')
        available = $false
        details = $null
        error = $null
    }
    $providerCommand = Get-Command $ProviderCommandName -ErrorAction SilentlyContinue
    if (-not $providerCommand) {
        $record.error = 'SQL provider has no diagnostics command.'
    } else {
        try {
            $record.details = & $providerCommand -Environment $Environment
            $record.available = $true
        } catch {
            $message = [string]$_.Exception.Message
            if ($Environment.Password) { $message = $message.Replace([string]$Environment.Password, '***') }
            $record.error = $message
        }
    }
    $json = ConvertTo-Json -InputObject $record -Depth 8
    if ($Environment.Password) { $json = $json.Replace([string]$Environment.Password, '***') }
    $json | Set-Content -LiteralPath $Path -Encoding utf8
    return $record
}

Export-ModuleMember -Function Get-ReleaseGateProbeFailure,Wait-ReleaseGateReadiness,New-ReleaseGateHealthSkippedSuite,Write-ReleaseGateHealthSkippedSuite,Write-ReleaseGateProviderDiagnostics
