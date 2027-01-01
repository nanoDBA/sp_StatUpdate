$ErrorActionPreference = 'Stop'
Import-Module -Name (Join-Path $PSScriptRoot 'ReleaseGateHealth.psm1') -Force

function Assert-Equal {
    param([string]$Name, $Expected, $Actual)
    if ($Expected -cne $Actual) { throw "${Name}: expected '$Expected', got '$Actual'." }
}

$healthy = [pscustomobject]@{
    QuerySucceeded = $true
    QueryDurationMs = 12
    AgentRunning = $true
    MaxServerMemoryMb = 2048
    MasterOnline = $true
}
Assert-Equal 'healthy readiness' $null (Get-ReleaseGateProbeFailure $healthy Readiness)
Assert-Equal 'healthy between-suite probe' $null (Get-ReleaseGateProbeFailure $healthy Health)

$misses = @(
    @{ Name = 'query miss'; Snapshot = [pscustomobject]@{ QuerySucceeded=$false; QueryDurationMs=5001; AgentRunning=$true; MaxServerMemoryMb=2048; MasterOnline=$true }; Expected='SQL liveness query did not answer within 5 seconds.' },
    @{ Name = 'slow query'; Snapshot = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5001; AgentRunning=$true; MaxServerMemoryMb=2048; MasterOnline=$true }; Expected='SQL liveness query did not answer within 5 seconds.' },
    @{ Name = 'Agent miss'; Snapshot = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5; AgentRunning=$false; MaxServerMemoryMb=2048; MasterOnline=$true }; Expected='SQL Server Agent is not running.' },
    @{ Name = 'memory miss'; Snapshot = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5; AgentRunning=$true; MaxServerMemoryMb=4096; MasterOnline=$true }; Expected='SQL Server memory setting is not applied (expected 2048 MB).' },
    @{ Name = 'base database miss'; Snapshot = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5; AgentRunning=$true; MaxServerMemoryMb=2048; MasterOnline=$false }; Expected='Base database master is not ONLINE.' }
)
foreach ($case in $misses) {
    Assert-Equal $case.Name $case.Expected (Get-ReleaseGateProbeFailure $case.Snapshot Readiness)
}

$healthAgentMiss = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5; AgentRunning=$false; MaxServerMemoryMb=2048; MasterOnline=$true }
Assert-Equal 'between-suite Agent miss' 'SQL Server Agent stopped between suites.' (Get-ReleaseGateProbeFailure $healthAgentMiss Health)
$healthQueryMiss = [pscustomobject]@{ QuerySucceeded=$false; QueryDurationMs=5001; AgentRunning=$true; MaxServerMemoryMb=2048; MasterOnline=$true }
Assert-Equal 'between-suite query miss' 'SQL liveness query did not answer within 5 seconds.' (Get-ReleaseGateProbeFailure $healthQueryMiss Health)

$probeCount = [pscustomobject]@{ Value = 0 }
$probe = { $probeCount.Value++; if ($probeCount.Value -eq 1) { $healthAgentMiss } else { $healthy } }.GetNewClosure()
$waited = Wait-ReleaseGateReadiness -Probe $probe -TimeoutSeconds 3 -PollSeconds 1
Assert-Equal 'readiness retry succeeds' $true $waited.Passed
Assert-Equal 'readiness retried once' 2 $probeCount.Value

$failed = Wait-ReleaseGateReadiness -Probe { $healthAgentMiss } -TimeoutSeconds 0
Assert-Equal 'readiness timeout is named' 'SQL Server Agent is not running.' $failed.Reason

$skipped = New-ReleaseGateHealthSkippedSuite -SuiteName 'Compile' -Commit ('a' * 40) -Version 2022 -SqlBuild '16.0.test' -At '2027-01-01T00:00:00Z'
Assert-Equal 'health stop preserves suite slot' 'Compile' $skipped.suites[0].suite
Assert-Equal 'health stop marks unrun suite skipped' 'SKIPPED' $skipped.suites[0].checks[0].result
Assert-Equal 'health stop gives exact reason' 'not run: server health probe failed after an earlier suite failure' $skipped.suites[0].checks[0].reason
Assert-Equal 'health stop marks server unavailable' $false $skipped.server_alive_at_end

Write-Output 'Release gate health checks: 14 simulated cases passed.'
