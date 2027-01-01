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
    DatabasesNotOnline = @()
}
Assert-Equal 'healthy readiness' $null (Get-ReleaseGateProbeFailure $healthy Readiness -ExpectedMaxServerMemoryMb 2048)
Assert-Equal 'healthy between-suite probe' $null (Get-ReleaseGateProbeFailure $healthy Health)

$misses = @(
    @{ Name = 'query miss'; Snapshot = [pscustomobject]@{ QuerySucceeded=$false; QueryDurationMs=5001; AgentRunning=$true; MaxServerMemoryMb=2048; DatabasesNotOnline=@() }; Expected='SQL liveness query did not answer within 5 seconds.' },
    @{ Name = 'slow query'; Snapshot = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5001; AgentRunning=$true; MaxServerMemoryMb=2048; DatabasesNotOnline=@() }; Expected='SQL liveness query did not answer within 5 seconds.' },
    @{ Name = 'Agent miss'; Snapshot = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5; AgentRunning=$false; MaxServerMemoryMb=2048; DatabasesNotOnline=@() }; Expected='SQL Server Agent is not running.' },
    @{ Name = 'memory miss'; Snapshot = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5; AgentRunning=$true; MaxServerMemoryMb=4096; DatabasesNotOnline=@() }; Expected='SQL Server memory setting is not applied (expected 2048 MB).'; ExpectedMemory=2048 },
    @{ Name = 'base database miss'; Snapshot = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5; AgentRunning=$true; MaxServerMemoryMb=2048; DatabasesNotOnline=@('msdb') }; Expected='Base database msdb is not ONLINE.'; ExpectedMemory=2048 }
)
foreach ($case in $misses) {
    Assert-Equal $case.Name $case.Expected (Get-ReleaseGateProbeFailure $case.Snapshot Readiness -ExpectedMaxServerMemoryMb $case.ExpectedMemory)
}
$unlimited = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5; AgentRunning=$true; MaxServerMemoryMb=2147483647; DatabasesNotOnline=@() }
Assert-Equal 'provider without a cap rejects only unlimited default' 'SQL Server max server memory is still unlimited.' (Get-ReleaseGateProbeFailure $unlimited Readiness)
Assert-Equal 'provider without a cap accepts finite setting' $null (Get-ReleaseGateProbeFailure $healthy Readiness)

$healthAgentMiss = [pscustomobject]@{ QuerySucceeded=$true; QueryDurationMs=5; AgentRunning=$false; MaxServerMemoryMb=2048; DatabasesNotOnline=@() }
Assert-Equal 'between-suite Agent miss' 'SQL Server Agent stopped between suites.' (Get-ReleaseGateProbeFailure $healthAgentMiss Health)
$healthQueryMiss = [pscustomobject]@{ QuerySucceeded=$false; QueryDurationMs=5001; AgentRunning=$true; MaxServerMemoryMb=2048; DatabasesNotOnline=@() }
Assert-Equal 'between-suite query miss' 'SQL liveness query did not answer within 5 seconds.' (Get-ReleaseGateProbeFailure $healthQueryMiss Health)

$probeCount = [pscustomobject]@{ Value = 0 }
$probe = { $probeCount.Value++; if ($probeCount.Value -eq 1) { $healthAgentMiss } else { $healthy } }.GetNewClosure()
$waited = Wait-ReleaseGateReadiness -Probe $probe -TimeoutSeconds 3 -PollSeconds 1
Assert-Equal 'readiness retry succeeds' $true $waited.Passed
Assert-Equal 'readiness retried once' 2 $probeCount.Value

$failed = Wait-ReleaseGateReadiness -Probe { $healthAgentMiss } -ExpectedMaxServerMemoryMb 2048 -TimeoutSeconds 0
Assert-Equal 'readiness timeout is named' 'SQL Server Agent is not running.' $failed.Reason

$skipped = New-ReleaseGateHealthSkippedSuite -SuiteName 'Compile' -Commit ('a' * 40) -Version 2022 -SqlBuild '16.0.test' -At '2027-01-01T00:00:00Z'
Assert-Equal 'health stop preserves suite slot' 'Compile' $skipped.suites[0].suite
Assert-Equal 'health stop marks unrun suite skipped' 'SKIPPED' $skipped.suites[0].checks[0].result
Assert-Equal 'health stop gives exact reason' 'not run: server health probe failed after an earlier suite failure' $skipped.suites[0].checks[0].reason
Assert-Equal 'health stop marks server unavailable' $false $skipped.server_alive_at_end

$skipPath = Join-Path ([System.IO.Path]::GetTempPath()) ("spstat-health-skip-{0}.json" -f [guid]::NewGuid().ToString('N'))
try {
    Write-ReleaseGateHealthSkippedSuite -Path $skipPath -SuiteName 'Compile' -Commit ('a' * 40) -Version 2022 -SqlBuild '16.0.test' -At '2027-01-01T00:00:00Z' | Out-Null
    $savedSkip = Get-Content -LiteralPath $skipPath -Raw | ConvertFrom-Json
    Assert-Equal 'health stop writes the skipped suite file' 'Compile' $savedSkip.suites[0].suite
    Assert-Equal 'written health stop keeps skipped status' 'SKIPPED' $savedSkip.suites[0].checks[0].result
} finally {
    Remove-Item -LiteralPath $skipPath -Force -ErrorAction SilentlyContinue
}

$diagnosticPath = Join-Path ([System.IO.Path]::GetTempPath()) ("spstat-health-diag-{0}.json" -f [guid]::NewGuid().ToString('N'))
$diagnosticPassword = 'unit-' + [guid]::NewGuid().ToString('N')
$diagnosticEnvironment = [pscustomobject]@{ Password = $diagnosticPassword }
function Get-TestProviderDiagnostics {
    param($Environment)
    [pscustomobject]@{ ContainerLog = "Agent failed with $($Environment.Password)"; AgentLog = 'service stopped' }
}
try {
    Write-ReleaseGateProviderDiagnostics -Environment $diagnosticEnvironment -Path $diagnosticPath -ProviderCommandName 'Get-TestProviderDiagnostics' | Out-Null
    $savedDiagnostics = Get-Content -LiteralPath $diagnosticPath -Raw | ConvertFrom-Json
    Assert-Equal 'provider diagnostics saved' $true $savedDiagnostics.available
    Assert-Equal 'provider diagnostics keep Agent log' 'service stopped' $savedDiagnostics.details.AgentLog
    if ((Get-Content -LiteralPath $diagnosticPath -Raw).Contains($diagnosticPassword)) { throw 'provider diagnostics leaked the SQL password.' }
} finally {
    Remove-Item -LiteralPath $diagnosticPath -Force -ErrorAction SilentlyContinue
}

Write-Output 'Release gate health checks: 22 simulated cases passed.'
