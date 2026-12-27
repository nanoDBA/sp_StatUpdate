[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Server,
    [Parameter(Mandatory)][ValidateSet('2019','2022','2025')][string]$Version,
    [string]$Password = $(if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $env:SPSTATUPDATE_TEST_SQL_PASSWORD } else { '' }),
    [string]$ProcedureFile = '',
    [string]$ResultsPath = ''
)

$ErrorActionPreference = 'Stop'
$startedAt = Get-Date
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot = Split-Path -Parent $scriptDir
$port = @{ '2019' = 1434; '2022' = 1432; '2025' = 1431 }[$Version]
$major = @{ '2019' = 15; '2022' = 16; '2025' = 17 }[$Version]
$incrementalCompat = @{ '2019' = 150; '2022' = 160; '2025' = 170 }[$Version]
if (-not $Password) { throw 'Release-gate SQL credentials are unavailable.' }

function Invoke-Sql {
    param([string]$Query, [string]$Database = 'master', [int]$Timeout = 300)
    $connection = [System.Data.SqlClient.SqlConnection]::new(
        "Server=$Server,$port;Database=$Database;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30")
    $messages = [System.Collections.ArrayList]::new()
    try {
        $connection.add_InfoMessage({ param($sender, $eventArgs) $null = $messages.Add($eventArgs.Message) })
        $connection.FireInfoMessageEventOnUserErrors = $true
        $connection.Open()
        $command = $connection.CreateCommand()
        $command.CommandText = $Query
        $command.CommandTimeout = $Timeout
        $dataSet = [System.Data.DataSet]::new()
        $reader = $command.ExecuteReader()
        do {
            $table = [System.Data.DataTable]::new()
            $table.Load($reader)
            $null = $dataSet.Tables.Add($table)
        } while (-not $reader.IsClosed)
        return @{ ExitCode = 0; DataSet = $dataSet; Messages = @($messages) }
    } catch {
        $inner = if ($_.Exception.InnerException) { $_.Exception.InnerException.Message } else { '' }
        return @{ ExitCode = 1; DataSet = $null; Messages = @($messages); Error = "$inner $($_.Exception.Message)".Trim() }
    } finally {
        $connection.Dispose()
    }
}

function Remove-TestDatabase {
    param([string]$Name)
    $null = Invoke-Sql -Query "IF DB_ID(N'$Name') IS NOT NULL BEGIN ALTER DATABASE [$Name] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$Name]; END;" -Timeout 60
}

$ProcedureFile = if ($ProcedureFile) { $ProcedureFile } else { Join-Path $repoRoot 'sp_StatUpdate.sql' }
if (-not (Test-Path -LiteralPath $ProcedureFile -PathType Leaf)) { throw 'Procedure source file was not found.' }
$deploy = [System.IO.File]::ReadAllText($ProcedureFile)
foreach ($batch in [regex]::Split($deploy, '(?m)^\s*GO\s*$')) {
    if (-not [string]::IsNullOrWhiteSpace($batch)) {
        $r = Invoke-Sql -Query $batch.Trim()
        if ($r.ExitCode -ne 0) { throw "Procedure deployment failed: $($r.Error)" }
    }
}

$results = [System.Collections.ArrayList]::new()
function Add-Result {
    param([string]$Name, [bool]$Passed, [string]$Detail)
    $null = $results.Add([pscustomobject]@{ Test = $Name; Result = $(if ($Passed) { 'PASS' } else { 'FAIL' }); Detail = $Detail })
    Write-Host "[$(if ($Passed) { 'PASS' } else { 'FAIL' })] $Name — $Detail"
}

$suffix = [guid]::NewGuid().ToString('N').Substring(0, 10)
$incrementalDb = "BugHuntInc_$suffix"
$compatDbs = @(foreach ($level in @(100, 110, 120)) { "BugHuntC${level}_$suffix" })
$compatWhatIf = "dbo.BugHuntCompat_$suffix"
$warehouseDb = "BugHuntWarehouse_$suffix"
$adaptiveDb = "BugHuntAdaptive_$suffix"
try {
    # Regression: only partition 3 is stale; WEEKLY_FULL requests FULLSCAN.
    $r = Invoke-Sql -Query "CREATE DATABASE [$incrementalDb]; ALTER DATABASE [$incrementalDb] SET COMPATIBILITY_LEVEL = $incrementalCompat; ALTER DATABASE [$incrementalDb] SET AUTO_UPDATE_STATISTICS OFF;" -Timeout 60
    if ($r.ExitCode -ne 0) { throw "Incremental fixture database setup failed: $($r.Error)" }
    $databaseState = Invoke-Sql -Query "SELECT state_desc, compatibility_level FROM sys.databases WHERE name = N'$incrementalDb';"
    if ($databaseState.ExitCode -ne 0 -or -not $databaseState.DataSet -or $databaseState.DataSet.Tables[0].Rows.Count -ne 1 -or [int]$databaseState.DataSet.Tables[0].Rows[0]['compatibility_level'] -ne $incrementalCompat) {
        throw "Incremental fixture database did not reach compatibility level $incrementalCompat."
    }
    $setup = @"
USE [$incrementalDb];
CREATE PARTITION FUNCTION pf_BugHunt_$suffix (int) AS RANGE RIGHT FOR VALUES (1000, 5000, 100000);
CREATE PARTITION SCHEME ps_BugHunt_$suffix AS PARTITION pf_BugHunt_$suffix ALL TO ([PRIMARY]);
CREATE TABLE dbo.IncrementalProbe (id int NOT NULL, payload int NOT NULL,
    CONSTRAINT PK_IncrementalProbe PRIMARY KEY CLUSTERED (id)) ON ps_BugHunt_$suffix(id);
CREATE STATISTICS st_incremental ON dbo.IncrementalProbe(payload) WITH INCREMENTAL = ON;
INSERT dbo.IncrementalProbe VALUES (10, 1), (1010, 2), (5010, 3), (100010, 4);
UPDATE STATISTICS dbo.IncrementalProbe (st_incremental) WITH FULLSCAN;
INSERT dbo.IncrementalProbe
SELECT TOP (6000) 50000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 5
FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
"@
    $r = Invoke-Sql -Query $setup -Timeout 60
    if ($r.ExitCode -ne 0) { throw "Incremental fixture setup failed: $($r.Error)" }

    $run = Invoke-Sql -Query @"
DECLARE @rc int, @found int, @succeeded int, @failed int, @stop nvarchar(50);
EXEC @rc = master.dbo.sp_StatUpdate
    @Databases = N'$incrementalDb', @Preset = N'WEEKLY_FULL',
    @MopUpPass = N'N', @Execute = N'Y', @LogToTable = N'N', @Debug = 1,
    @StatsFoundOut = @found OUTPUT, @StatsSucceededOut = @succeeded OUTPUT,
    @StatsFailedOut = @failed OUTPUT, @StopReasonOut = @stop OUTPUT;
SELECT @rc AS ReturnCode, @found AS StatsFound, @succeeded AS StatsSucceeded,
       @failed AS StatsFailed, @stop AS StopReason;
"@ -Timeout 300
    $row = if ($run.DataSet -and $run.DataSet.Tables.Count -gt 0 -and $run.DataSet.Tables[$run.DataSet.Tables.Count - 1].Rows.Count -gt 0) { $run.DataSet.Tables[$run.DataSet.Tables.Count - 1].Rows[0] } else { $null }
    $succeeded = if ($row) { [int]$row['StatsSucceeded'] } else { 0 }
    $failed = if ($row) { [int]$row['StatsFailed'] } else { 1 }
    $found = if ($row) { [int]$row['StatsFound'] } else { 0 }
    $returnCode = if ($row) { [int]$row['ReturnCode'] } else { -1 }
    $stopReason = if ($row) { [string]$row['StopReason'] } else { 'no result row' }
    $partition = Invoke-Sql -Database $incrementalDb -Query "SELECT COALESCE(SUM(modification_counter), 2147483647) AS RemainingChanges FROM sys.dm_db_incremental_stats_properties(OBJECT_ID(N'dbo.IncrementalProbe'), (SELECT stats_id FROM sys.stats WHERE object_id = OBJECT_ID(N'dbo.IncrementalProbe') AND name = N'st_incremental')) WHERE partition_number = 3;"
    $remaining = if ($partition.DataSet -and $partition.DataSet.Tables.Count -gt 0 -and $partition.DataSet.Tables[0].Rows.Count -gt 0) { [int]$partition.DataSet.Tables[0].Rows[0]['RemainingChanges'] } else { 2147483647 }
    $passed = $run.ExitCode -eq 0 -and $succeeded -ge 1 -and $failed -eq 0 -and $remaining -eq 0
    $detail = "rc=$returnCode found=$found succeeded=$succeeded failed=$failed stop=$stopReason partition3_changes=$remaining"
    $sqlError = @($run.Messages | Where-Object { $_ -match '156|Incorrect syntax|failed|Skipping database|No stats|qualif|not supported|Invalid|must be|requires|Parameter' } | Select-Object -First 12)
    if (-not $passed -and $sqlError.Count -eq 0) {
        $sqlError = @($run.Messages | Where-Object { -not [string]::IsNullOrWhiteSpace($_) } | Select-Object -First 12)
    }
    if ($sqlError.Count -gt 0) { $detail += "; $($sqlError -join ' | ')" }
    if ($run.Error) { $detail += "; $($run.Error)" }
    Add-Result 'WEEKLY_FULL updates stale incremental partitions' $passed $detail

    # Regression: databases below compatibility 130 must still be discovered.
    for ($i = 0; $i -lt 3; $i++) {
        $level = @(100, 110, 120)[$i]
        $name = $compatDbs[$i]
        $r = Invoke-Sql -Query "CREATE DATABASE [$name]; ALTER DATABASE [$name] SET COMPATIBILITY_LEVEL = $level; ALTER DATABASE [$name] SET AUTO_UPDATE_STATISTICS OFF;" -Timeout 60
        if ($r.ExitCode -ne 0) { throw "Compatibility fixture database setup failed for level ${level}: $($r.Error)" }
        $r = Invoke-Sql -Query "ALTER DATABASE [$name] SET QUERY_STORE = ON; ALTER DATABASE [$name] SET QUERY_STORE (OPERATION_MODE = READ_WRITE, QUERY_CAPTURE_MODE = ALL);" -Timeout 60
        if ($r.ExitCode -ne 0) { throw "Query Store setup failed for compatibility level ${level}: $($r.Error)" }
        $r = Invoke-Sql -Query @"
USE [$name];
CREATE TABLE dbo.CompatibilityProbe (id int NOT NULL PRIMARY KEY, payload int NOT NULL);
CREATE STATISTICS st_compatibility ON dbo.CompatibilityProbe(payload);
INSERT dbo.CompatibilityProbe VALUES (1, 1), (2, 2), (3, 3);
UPDATE STATISTICS dbo.CompatibilityProbe (st_compatibility) WITH FULLSCAN;
INSERT dbo.CompatibilityProbe VALUES (4, 4), (5, 5), (6, 6);
DECLARE @i int = 0;
WHILE @i < 5
BEGIN
    SELECT COUNT_BIG(*) FROM dbo.CompatibilityProbe WHERE payload = 1;
    SET @i += 1;
END;
EXEC sys.sp_query_store_flush_db;
"@ -Timeout 60
        if ($r.ExitCode -ne 0) { throw "Compatibility fixture setup failed for level ${level}: $($r.Error)" }
        # sp_query_store_flush_db returns before the plan is queryable; wait for it (normally a few seconds).
        for ($attempt = 0; $attempt -lt 30; $attempt++) {
            $plans = Invoke-Sql -Database $name -Query "SELECT COUNT_BIG(*) AS PlanCount FROM sys.query_store_plan WHERE query_plan IS NOT NULL;" -Timeout 30
            if ($plans.ExitCode -ne 0 -or [int64]$plans.DataSet.Tables[0].Rows[0]['PlanCount'] -ge 1) { break }
            Start-Sleep -Seconds 1
        }
        if ($plans.ExitCode -ne 0 -or -not $plans.DataSet -or [int64]$plans.DataSet.Tables[0].Rows[0]['PlanCount'] -lt 1) {
            throw "Query Store did not capture a plan at compatibility level ${level}."
        }
    }
    $databaseList = $compatDbs -join ','
    $null = Invoke-Sql -Query "IF OBJECT_ID(N'$compatWhatIf', N'U') IS NOT NULL DROP TABLE $compatWhatIf;"
    $discovery = Invoke-Sql -Query @"
EXEC master.dbo.sp_StatUpdate
    @Databases = N'$databaseList', @ModificationThreshold = 1,
    @QueryStore = N'CPU', @QueryStoreMinExecutions = 1,
    @Execute = N'N', @LogToTable = N'N', @WhatIfOutputTable = N'$compatWhatIf';
"@ -Timeout 300
    $captured = Invoke-Sql -Query "SELECT DISTINCT DatabaseName FROM $compatWhatIf;" -Timeout 30
    $seen = @()
    if ($captured.DataSet -and $captured.DataSet.Tables.Count -gt 0) {
        $seen = @($captured.DataSet.Tables[0].Rows | ForEach-Object { [string]$_['DatabaseName'] })
    }
    $missing = @($compatDbs | Where-Object { $_ -notin $seen })
    $warning = @($discovery.Messages | Where-Object { $_ -match 'Skipping database|TRY_CONVERT|STRING_SPLIT' } | Select-Object -First 1)
    $detail = if ($missing.Count -eq 0) { 'compatibility 100, 110, and 120 all discovered' } else { "missing=$($missing -join ',')" }
    if ($warning.Count -gt 0) { $detail += "; $warning" }
    Add-Result 'Compatibility 100/110/120 discover eligible statistics' ($discovery.ExitCode -eq 0 -and $captured.ExitCode -eq 0 -and $missing.Count -eq 0) $detail

    # Regression: WAREHOUSE with logging must preserve a NULL time limit in the start row.
    $r = Invoke-Sql -Query "CREATE DATABASE [$warehouseDb]; ALTER DATABASE [$warehouseDb] SET COMPATIBILITY_LEVEL = $incrementalCompat; ALTER DATABASE [$warehouseDb] SET AUTO_UPDATE_STATISTICS OFF;" -Timeout 60
    if ($r.ExitCode -ne 0) { throw "WAREHOUSE fixture database setup failed: $($r.Error)" }
    $setup = Invoke-Sql -Database $warehouseDb -Query @"
CREATE TABLE dbo.WarehouseProbe (id int NOT NULL PRIMARY KEY, payload int NOT NULL);
INSERT dbo.WarehouseProbe
SELECT TOP (6000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1
FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
CREATE STATISTICS st_warehouse ON dbo.WarehouseProbe(payload) WITH FULLSCAN;
INSERT dbo.WarehouseProbe VALUES (6001, 2);
"@ -Timeout 60
    if ($setup.ExitCode -ne 0) { throw "WAREHOUSE fixture setup failed: $($setup.Error)" }
    $warehouseRun = Invoke-Sql -Query @"
DECLARE @rc int;
BEGIN TRY
    EXEC @rc = master.dbo.sp_StatUpdate
        @Databases = N'$warehouseDb', @Preset = N'WAREHOUSE', @LogToTable = N'Y';
    SELECT N'OK' AS Outcome, @rc AS ReturnCode,
           CAST(NULL AS int) AS ErrorNumber, CAST(NULL AS nvarchar(4000)) AS ErrorMessage;
END TRY
BEGIN CATCH
    SELECT N'ERROR' AS Outcome, CAST(-1 AS int) AS ReturnCode,
           ERROR_NUMBER() AS ErrorNumber, ERROR_MESSAGE() AS ErrorMessage;
END CATCH;
"@ -Timeout 300
    $warehouseRow = if ($warehouseRun.DataSet -and $warehouseRun.DataSet.Tables.Count -gt 0 -and $warehouseRun.DataSet.Tables[$warehouseRun.DataSet.Tables.Count - 1].Rows.Count -gt 0) {
        $warehouseRun.DataSet.Tables[$warehouseRun.DataSet.Tables.Count - 1].Rows[0]
    } else { $null }
    $outcome = if ($warehouseRow) { [string]$warehouseRow['Outcome'] } else { 'no result row' }
    $errorNumber = if ($warehouseRow -and $warehouseRow['ErrorNumber'] -ne [DBNull]::Value) { [int]$warehouseRow['ErrorNumber'] } else { 0 }
    $startLog = Invoke-Sql -Query "SELECT TOP (1) ID, Command FROM master.dbo.CommandLog WHERE DatabaseName = N'$warehouseDb' AND CommandType = N'SP_STATUPDATE_START' AND ObjectName = N'sp_StatUpdate' ORDER BY ID DESC;" -Timeout 30
    $startRow = if ($startLog.DataSet -and $startLog.DataSet.Tables.Count -gt 0 -and $startLog.DataSet.Tables[0].Rows.Count -gt 0) { $startLog.DataSet.Tables[0].Rows[0] } else { $null }
    $command = if ($startRow -and $startRow['Command'] -ne [DBNull]::Value) { [string]$startRow['Command'] } else { '' }
    $startRowExists = $null -ne $startRow
    $loggedNullTimeLimit = $command -match '(?i)@TimeLimit\s*=\s*NULL'
    $passed = $warehouseRun.ExitCode -eq 0 -and $outcome -eq 'OK' -and $errorNumber -eq 0 -and
        $startLog.ExitCode -eq 0 -and $startRowExists -and $loggedNullTimeLimit
    $detail = "outcome=$outcome error=$errorNumber start_row=$startRowExists command_present=$([bool]$command) null_time_limit_logged=$loggedNullTimeLimit"
    if ($warehouseRow -and $warehouseRow['ErrorMessage'] -ne [DBNull]::Value) { $detail += "; $([string]$warehouseRow['ErrorMessage'])" }
    Add-Result 'WAREHOUSE logging accepts the default NULL time limit' $passed $detail

    # Preset defaults must activate adaptive sampling for historically slow statistics.
    $r = Invoke-Sql -Query "CREATE DATABASE [$adaptiveDb]; ALTER DATABASE [$adaptiveDb] SET COMPATIBILITY_LEVEL = $incrementalCompat; ALTER DATABASE [$adaptiveDb] SET AUTO_UPDATE_STATISTICS OFF;" -Timeout 60
    if ($r.ExitCode -ne 0) { throw "Adaptive-sampling fixture database setup failed: $($r.Error)" }
    $setup = Invoke-Sql -Database $adaptiveDb -Query @"
CREATE TABLE dbo.AdaptiveProbe (id int NOT NULL PRIMARY KEY, nightly_value int NOT NULL, weekly_value int NOT NULL);
;WITH n AS (SELECT TOP (20000) rn = ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b)
INSERT dbo.AdaptiveProbe SELECT rn, rn % 1000, rn % 500 FROM n;
CREATE STATISTICS st_adaptive_nightly ON dbo.AdaptiveProbe(nightly_value) WITH FULLSCAN;
CREATE STATISTICS st_adaptive_weekly ON dbo.AdaptiveProbe(weekly_value) WITH FULLSCAN;
UPDATE TOP (10000) dbo.AdaptiveProbe SET nightly_value = nightly_value + 0, weekly_value = weekly_value + 0;
"@ -Timeout 120
    if ($setup.ExitCode -ne 0) { throw "Adaptive-sampling fixture setup failed: $($setup.Error)" }
    $history = Invoke-Sql -Query @"
DECLARE @now datetime2(0) = SYSDATETIME();
INSERT INTO dbo.CommandLog (DatabaseName, SchemaName, ObjectName, ObjectType, StatisticsName, Command, CommandType, StartTime, EndTime)
VALUES
    (N'$adaptiveDb', N'dbo', N'AdaptiveProbe', N'U', N'st_adaptive_nightly', N'UPDATE STATISTICS dbo.AdaptiveProbe(st_adaptive_nightly)', N'UPDATE_STATISTICS', DATEADD(MINUTE, -15, @now), @now),
    (N'$adaptiveDb', N'dbo', N'AdaptiveProbe', N'U', N'st_adaptive_weekly', N'UPDATE STATISTICS dbo.AdaptiveProbe(st_adaptive_weekly)', N'UPDATE_STATISTICS', DATEADD(MINUTE, -40, @now), @now);
"@ -Timeout 30
    if ($history.ExitCode -ne 0) { throw "Adaptive-sampling history setup failed: $($history.Error)" }
    $nightly = Invoke-Sql -Query "EXEC master.dbo.sp_StatUpdate @Preset = N'NIGHTLY', @Databases = N'$adaptiveDb', @Tables = N'dbo.AdaptiveProbe', @LogToTable = N'Y', @Execute = N'N', @Debug = 1;" -Timeout 120
    $weekly = Invoke-Sql -Query "EXEC master.dbo.sp_StatUpdate @Preset = N'WEEKLY_FULL', @Databases = N'$adaptiveDb', @Tables = N'dbo.AdaptiveProbe', @LogToTable = N'Y', @Execute = N'N', @Debug = 1;" -Timeout 120
    $nightlyText = ($nightly.Messages -join "`n")
    $weeklyText = ($weekly.Messages -join "`n")
    $nightlyApplied = $nightlyText -match '(?s)Adaptive Sampling:.*st_adaptive_nightly.*forcing 10% sample'
    $weeklyApplied = $weeklyText -match '(?s)Adaptive Sampling:.*st_adaptive_weekly.*forcing 10% sample'
    $adaptivePassed = $nightly.ExitCode -eq 0 -and $weekly.ExitCode -eq 0 -and $nightlyApplied -and $weeklyApplied
    $detail = "nightly=$nightlyApplied weekly_full=$weeklyApplied"
    if ($nightly.ExitCode -ne 0) { $detail += '; nightly_call_failed=True' }
    if ($weekly.ExitCode -ne 0) { $detail += '; weekly_full_call_failed=True' }
    Add-Result 'Preset defaults activate adaptive sampling' $adaptivePassed $detail

} finally {
    $null = Invoke-Sql -Query "IF OBJECT_ID(N'$compatWhatIf', N'U') IS NOT NULL DROP TABLE $compatWhatIf;"
    foreach ($name in $compatDbs) { Remove-TestDatabase -Name $name }
    Remove-TestDatabase -Name $incrementalDb
    Remove-TestDatabase -Name $warehouseDb
    Remove-TestDatabase -Name $adaptiveDb
}

if ($ResultsPath) {
    if ($results.Count -ne 4) { throw "BugHuntRegressions expected 4 checks; got $($results.Count)." }
    Import-Module (Join-Path $scriptDir 'StructuredLegacyResults.psm1') -Force
    $status = Get-StructuredSqlStatus -Server $Server -Port $port -Password $Password -ExpectedMajor $major
    $commit = (& git -C $repoRoot rev-parse HEAD).Trim()
    if ($LASTEXITCODE -ne 0 -or $commit -notmatch '^[0-9a-fA-F]{40}$') { throw 'Could not resolve the tested source commit.' }
    Write-StructuredLegacyResults -Path $ResultsPath -Commit $commit -SqlVersion $Version -SqlBuild $status.Build `
        -ServerAliveAtEnd $status.Alive -Suite 'BugHuntRegressions' -ExpectedCount 4 -Results @($results) `
        -StartedAt $startedAt -EndedAt (Get-Date)
}

if (@($results | Where-Object Result -eq 'FAIL').Count -gt 0) { exit 1 }
exit 0
