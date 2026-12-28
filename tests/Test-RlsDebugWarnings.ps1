<#
.SYNOPSIS
    Covers Row-Level Security warnings emitted by the debug path.

.DESCRIPTION
    Creates a run-local synthetic table with a direct statistic. It verifies
    that an unprotected table does not report an RLS check failure, then adds
    an enabled row filter and verifies RLS_DETECTED. The table and policy are
    removed before returning.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Server,
    [ValidateSet('2019','2022','2025')][string]$Version = '2022',
    [string]$Password = $(if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $env:SPSTATUPDATE_TEST_SQL_PASSWORD } else { '' }),
    [string]$ResultsPath = '',
    [switch]$SkipSetup
)

$ErrorActionPreference = 'Continue'
$startedAt = Get-Date
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Import-Module (Join-Path $scriptDir 'StructuredLegacyResults.psm1') -Force
if (-not $Password) { throw 'Release-gate SQL credentials are unavailable.' }
$Port = @{ '2019' = 1434; '2022' = 1432; '2025' = 1431 }[$Version]

function Invoke-Sql {
    param([string]$Query, [string]$Db = 'master', [int]$Timeout = 300)
    $connStr = "Server=$Server,$Port;Database=$Db;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Connection Timeout=30;Pooling=false"
    $messages = [System.Collections.ArrayList]::new()
    $conn = $null
    $reader = $null
    try {
        $conn = [System.Data.SqlClient.SqlConnection]::new($connStr)
        $conn.add_InfoMessage({ param($sender, $e) $null = $messages.Add($e.Message) })
        $conn.FireInfoMessageEventOnUserErrors = $true
        $conn.Open()
        $cmd = $conn.CreateCommand()
        $cmd.CommandText = $Query
        $cmd.CommandTimeout = $Timeout
        $dataSet = [System.Data.DataSet]::new()
        $reader = $cmd.ExecuteReader()
        do {
            $table = [System.Data.DataTable]::new()
            $table.Load($reader)
            $null = $dataSet.Tables.Add($table)
        } while (-not $reader.IsClosed)
        return @{ DataSet = $dataSet; Messages = $messages; Error = $null }
    } catch {
        $inner = if ($_.Exception.InnerException) { $_.Exception.InnerException.Message } else { '' }
        return @{ DataSet = $null; Messages = $messages; Error = (@($inner, $_.Exception.Message | Where-Object { $_ }) -join ' | ') }
    } finally {
        if ($reader) { $reader.Dispose() }
        if ($conn) { $conn.Dispose() }
    }
}

function Get-WarningCodes($Result) {
    if (-not $Result.DataSet) { return '' }
    foreach ($table in $Result.DataSet.Tables) {
        if ($table.Columns.Contains('WarningsCodesOut') -and $table.Rows.Count -gt 0) {
            $value = $table.Rows[0]['WarningsCodesOut']
            if ($value -ne [DBNull]::Value) { return [string]$value }
            return ''
        }
    }
    return ''
}

function Get-QualifyingStatisticCount($Result) {
    foreach ($message in $Result.Messages) {
        if ([string]$message -match 'Found\s+(\d+)\s+qualifying statistics') {
            return [int]$Matches[1]
        }
    }
    return 0
}

$results = [System.Collections.ArrayList]::new()
function Add-Result([string]$Name, [bool]$Passed, [string]$Detail) {
    $null = $results.Add([pscustomobject]@{
        Test = $Name
        Result = if ($Passed) { 'PASS' } else { 'FAIL' }
        Detail = $Detail
    })
}

$suffix = [guid]::NewGuid().ToString('N')
$tableName = "RlsProbe_$suffix"
$statName = "PK_RlsProbe_$suffix"
$functionName = "RlsPredicate_$suffix"
$policyName = "RlsPolicy_$suffix"
$setupError = $null
$noPolicyCodes = ''
$policyCodes = ''

try {
    $createSql = @"
IF DB_ID(N'StatUpdateTest') IS NULL
    THROW 51000, 'StatUpdateTest is unavailable.', 1;
CREATE TABLE dbo.[$tableName]
(
    ProbeId int NOT NULL,
    TenantId int NOT NULL,
    Payload char(200) NOT NULL,
    CONSTRAINT [$statName] PRIMARY KEY CLUSTERED (ProbeId)
);
INSERT dbo.[$tableName] (ProbeId, TenantId, Payload)
SELECT TOP (100000)
    CONVERT(int, ROW_NUMBER() OVER (ORDER BY (SELECT NULL))),
    1,
    REPLICATE('x', 200)
FROM sys.all_objects AS a
CROSS JOIN sys.all_objects AS b;
"@
    $created = Invoke-Sql -Query $createSql -Db 'StatUpdateTest'
    if ($created.Error) { throw "RLS test fixture setup failed: $($created.Error)" }

    $procCall = @"
DECLARE @codes nvarchar(max);
EXEC master.dbo.sp_StatUpdate
    @Databases = N'StatUpdateTest',
    @Tables = N'dbo.$tableName',
    @ModificationThreshold = 1,
    @StaleHours = 0,
    @Execute = N'N',
    @LogToTable = N'N',
    @Debug = 1,
    @WarningsCodesOut = @codes OUTPUT;
SELECT @codes AS WarningsCodesOut;
"@
    $withoutPolicy = Invoke-Sql -Query $procCall -Db 'master' -Timeout 600
    if ($withoutPolicy.Error) { throw "RLS no-policy call failed: $($withoutPolicy.Error)" }
    $noPolicyCandidates = Get-QualifyingStatisticCount $withoutPolicy
    if ($noPolicyCandidates -lt 1) { throw 'RLS no-policy call did not select the synthetic statistic.' }
    $noPolicyCodes = Get-WarningCodes $withoutPolicy

    $functionSql = @"
CREATE FUNCTION dbo.[$functionName] (@TenantId int)
RETURNS TABLE WITH SCHEMABINDING
AS RETURN SELECT 1 AS Allowed WHERE @TenantId = 1;
"@
    $functionCreated = Invoke-Sql -Query $functionSql -Db 'StatUpdateTest'
    if ($functionCreated.Error) { throw "RLS predicate setup failed: $($functionCreated.Error)" }

    $policySql = @"
CREATE SECURITY POLICY dbo.[$policyName]
ADD FILTER PREDICATE dbo.[$functionName](TenantId) ON dbo.[$tableName]
WITH (STATE = ON);
"@
    $policyCreated = Invoke-Sql -Query $policySql -Db 'StatUpdateTest'
    if ($policyCreated.Error) { throw "RLS policy setup failed: $($policyCreated.Error)" }

    $withPolicy = Invoke-Sql -Query $procCall -Db 'master' -Timeout 600
    if ($withPolicy.Error) { throw "RLS enabled-policy call failed: $($withPolicy.Error)" }
    $policyCandidates = Get-QualifyingStatisticCount $withPolicy
    if ($policyCandidates -lt 1) { throw 'RLS enabled-policy call did not select the synthetic statistic.' }
    $policyCodes = Get-WarningCodes $withPolicy
} catch {
    $setupError = [string]$_.Exception.Message
} finally {
    $cleanupSql = @"
IF EXISTS (SELECT 1 FROM sys.security_policies WHERE name = N'$policyName' AND schema_id = SCHEMA_ID(N'dbo'))
    DROP SECURITY POLICY dbo.[$policyName];
IF OBJECT_ID(N'dbo.$functionName', N'IF') IS NOT NULL
    DROP FUNCTION dbo.[$functionName];
IF OBJECT_ID(N'dbo.$tableName', N'U') IS NOT NULL
    DROP TABLE dbo.[$tableName];
"@
    $cleanup = Invoke-Sql -Query $cleanupSql -Db 'StatUpdateTest' -Timeout 60
    if ($cleanup.Error -and -not $setupError) { $setupError = "RLS fixture cleanup failed: $($cleanup.Error)" }
}

if ($setupError) {
    Add-Result 'RLS01: debug check succeeds when no policy covers a qualifying statistic' $false $setupError
    Add-Result 'RLS02: enabled policy over a qualifying statistic reports RLS_DETECTED' $false $setupError
} else {
    $noPolicyHasFailure = $noPolicyCodes -match '(^|\|)RLS_CHECK_FAILED($|\|)'
    $noPolicyHasDetection = $noPolicyCodes -match '(^|\|)RLS_DETECTED($|\|)'
    Add-Result 'RLS01: debug check succeeds when no policy covers a qualifying statistic' (-not $noPolicyHasFailure -and -not $noPolicyHasDetection) "qualifying_stats=$noPolicyCandidates WarningsCodesOut='$noPolicyCodes'"

    $policyDetected = $policyCodes -match '(^|\|)RLS_DETECTED($|\|)'
    $policyFailed = $policyCodes -match '(^|\|)RLS_CHECK_FAILED($|\|)'
    Add-Result 'RLS02: enabled policy over a qualifying statistic reports RLS_DETECTED' ($policyDetected -and -not $policyFailed) "qualifying_stats=$policyCandidates WarningsCodesOut='$policyCodes'"
}

foreach ($result in $results) {
    Write-Host "[$($result.Result)] $($result.Test): $($result.Detail)"
}

if ($ResultsPath) {
    $major = @{ '2019' = 15; '2022' = 16; '2025' = 17 }[$Version]
    $sqlStatus = Get-StructuredSqlStatus -Server $Server -Port $Port -Password $Password -ExpectedMajor $major
    $repoRoot = Split-Path -Parent $scriptDir
    $commit = (& git -C $repoRoot rev-parse HEAD).Trim()
    if ($LASTEXITCODE -ne 0 -or $commit -notmatch '^[0-9a-fA-F]{40}$') { throw 'Could not resolve the tested source commit.' }
    Write-StructuredLegacyResults -Path $ResultsPath -Commit $commit -SqlVersion $Version -SqlBuild $sqlStatus.Build `
        -ServerAliveAtEnd $sqlStatus.Alive -Suite 'RlsDebugWarnings' -ExpectedCount 2 `
        -Results @($results) -StartedAt $startedAt -EndedAt (Get-Date)
}

if (@($results | Where-Object Result -eq 'FAIL').Count -gt 0) { exit 1 }
exit 0
