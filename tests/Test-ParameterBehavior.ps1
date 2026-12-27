[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Server,
    [string[]]$Versions = @('2022'),
    [string]$Password = $(if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $env:SPSTATUPDATE_TEST_SQL_PASSWORD } else { '' }),
    [string]$ResultsPath = '',
    [string]$Database = 'StatUpdateTest'
)

$ErrorActionPreference = 'Stop'
if (-not $Password) { throw 'Release-gate SQL credentials are unavailable.' }
if ($Versions.Count -ne 1) { throw 'Run one supported SQL version at a time.' }
$version = $Versions[0]
$port = @{ '2019' = 1434; '2022' = 1432; '2025' = 1431 }[$version]
if (-not $port) { throw 'Unsupported SQL Server version.' }
$repoRoot = Split-Path -Parent $PSScriptRoot
$started = Get-Date
$lastCheck = $started
$checks = [System.Collections.Generic.List[object]]::new()
$sqlBuild = 'unavailable'
$aliveAtEnd = $false

function Add-Check([string]$Name, [string]$Result, [string]$Reason = '') {
    $now = Get-Date
    $item = [ordered]@{ check = $Name; result = $Result; duration_ms = [long][Math]::Max(0, ($now - $script:lastCheck).TotalMilliseconds) }
    if ($Result -ne 'PASS') { $item.reason = $Reason }
    $script:checks.Add([pscustomobject]$item)
    $script:lastCheck = $now
}

function New-SqlConnection([string]$InitialCatalog = 'master') {
    $connectionString = "Server=$Server,$port;Database=$InitialCatalog;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Connection Timeout=15;Pooling=false"
    return [System.Data.SqlClient.SqlConnection]::new($connectionString)
}

function Invoke-DrainReader([System.Data.SqlClient.SqlCommand]$Command) {
    $reader = $null
    $hasEscape = $false
    try {
        $reader = $Command.ExecuteReader()
        do {
            $fieldCount = $reader.FieldCount
            while ($reader.Read()) {
                for ($field = 0; $field -lt $fieldCount; $field++) {
                    if (-not $reader.IsDBNull($field) -and ([string]$reader.GetValue($field)).Contains([string][char]27)) { $hasEscape = $true }
                }
            }
        } while ($reader.NextResult())
        return $hasEscape
    } finally {
        if ($reader) { $reader.Close() }
    }
}

function Invoke-StatUpdate([string]$Arguments, [int]$TimeoutSec = 180) {
    $connection = New-SqlConnection
    try {
        $connection.Open()
        $command = $connection.CreateCommand()
        $command.CommandText = "EXEC dbo.sp_StatUpdate $Arguments;"
        $command.CommandTimeout = $TimeoutSec
        [void](Invoke-DrainReader $command)
    } finally {
        $connection.Dispose()
    }
}

function Invoke-Scalar([string]$Sql, [hashtable]$Parameters = @{}) {
    $connection = New-SqlConnection
    try {
        $connection.Open()
        $command = $connection.CreateCommand()
        $command.CommandText = $Sql
        foreach ($name in $Parameters.Keys) {
            $parameter = $command.Parameters.Add("@$name", $Parameters[$name].Type)
            $parameter.Value = $Parameters[$name].Value
        }
        return $command.ExecuteScalar()
    } finally {
        $connection.Dispose()
    }
}

function Invoke-SetupSql([string]$Sql) {
    $connection = New-SqlConnection
    try {
        $connection.Open()
        $command = $connection.CreateCommand()
        $command.CommandText = $Sql
        $command.CommandTimeout = 180
        [void]$command.ExecuteNonQuery()
    } finally {
        $connection.Dispose()
    }
}

function Get-ServerTime {
    return [datetime](Invoke-Scalar 'SELECT SYSDATETIME();')
}

function Get-LoggedCommands([string]$Table, [datetime]$Since) {
    $connection = New-SqlConnection
    $items = [System.Collections.Generic.List[object]]::new()
    try {
        $connection.Open()
        $command = $connection.CreateCommand()
        $command.CommandText = @'
SELECT cl.Command, cl.ErrorNumber
FROM dbo.CommandLog AS cl
WHERE cl.DatabaseName = @database
  AND cl.ObjectName = @table
  AND cl.CommandType = N'UPDATE_STATISTICS'
  AND cl.StartTime >= @since
ORDER BY cl.ID;
'@
        [void]$command.Parameters.Add('@database', [System.Data.SqlDbType]::NVarChar, 128)
        [void]$command.Parameters.Add('@table', [System.Data.SqlDbType]::NVarChar, 128)
        [void]$command.Parameters.Add('@since', [System.Data.SqlDbType]::DateTime2)
        $command.Parameters['@database'].Value = $Database
        $command.Parameters['@table'].Value = $Table
        $command.Parameters['@since'].Value = $Since
        $reader = $command.ExecuteReader()
        try {
            while ($reader.Read()) {
                $null = $items.Add([pscustomobject]@{ Command = [string]$reader['Command']; ErrorNumber = [int]$reader['ErrorNumber'] })
            }
        }
        finally { $reader.Close() }
        return $items.ToArray()
    } finally {
        $connection.Dispose()
    }
}

function Get-UpdateCount([string]$Table, [datetime]$Since) {
    return @((Get-LoggedCommands $Table $Since) | Where-Object ErrorNumber -eq 0).Count
}

function New-BehaviorFixtures {
    $sql = @'
USE [StatUpdateTest];
IF OBJECT_ID(N'dbo.ParamBehaviorJob', N'U') IS NOT NULL DROP TABLE dbo.ParamBehaviorJob;
IF OBJECT_ID(N'dbo.ParamBehaviorCCI', N'U') IS NOT NULL DROP TABLE dbo.ParamBehaviorCCI;
IF OBJECT_ID(N'dbo.ParamBehaviorNCCI', N'U') IS NOT NULL DROP TABLE dbo.ParamBehaviorNCCI;
IF OBJECT_ID(N'dbo.ParamBehaviorCap', N'U') IS NOT NULL DROP TABLE dbo.ParamBehaviorCap;

CREATE TABLE dbo.ParamBehaviorJob (ID int NOT NULL, Value int NOT NULL);
CREATE TABLE dbo.ParamBehaviorCCI (ID int NOT NULL, Value int NOT NULL);
CREATE TABLE dbo.ParamBehaviorNCCI (ID int NOT NULL CONSTRAINT PK_ParamBehaviorNCCI PRIMARY KEY CLUSTERED, Value int NOT NULL);
CREATE TABLE dbo.ParamBehaviorCap (ID int NOT NULL, Value int NOT NULL);

;WITH n AS (
    SELECT TOP (20000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
    FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b
)
INSERT dbo.ParamBehaviorJob (ID, Value) SELECT n, n % 97 FROM n;
CREATE STATISTICS Stat_ParamBehaviorJob_Value ON dbo.ParamBehaviorJob (Value);
UPDATE dbo.ParamBehaviorJob SET Value = Value + 1 WHERE ID <= 100;

;WITH n AS (
    SELECT TOP (20000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
    FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b
)
INSERT dbo.ParamBehaviorCCI (ID, Value) SELECT n, n % 97 FROM n;
CREATE CLUSTERED COLUMNSTORE INDEX CCI_ParamBehaviorCCI ON dbo.ParamBehaviorCCI;
CREATE STATISTICS Stat_ParamBehaviorCCI_Value ON dbo.ParamBehaviorCCI (Value);
INSERT dbo.ParamBehaviorCCI (ID, Value)
SELECT 20000 + n, n % 97 FROM (VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12),(13),(14),(15),(16),(17),(18),(19),(20)) AS n(n);

;WITH n AS (
    SELECT TOP (20000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
    FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b
)
INSERT dbo.ParamBehaviorNCCI (ID, Value) SELECT n, n % 97 FROM n;
CREATE NONCLUSTERED COLUMNSTORE INDEX NCCI_ParamBehaviorNCCI ON dbo.ParamBehaviorNCCI (Value);
CREATE STATISTICS Stat_ParamBehaviorNCCI_Value ON dbo.ParamBehaviorNCCI (Value);
UPDATE dbo.ParamBehaviorNCCI SET Value = Value + 1 WHERE ID <= 100;

;WITH n AS (
    SELECT TOP (20000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
    FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b
)
INSERT dbo.ParamBehaviorCap (ID, Value) SELECT n, n % 97 FROM n;
CREATE STATISTICS Stat_ParamBehaviorCap_Value ON dbo.ParamBehaviorCap (Value);
'@
    Invoke-SetupSql $sql
}

function Invoke-ColumnstoreProbe([string]$Table, [string]$Parameter, [string]$Value) {
    $since = Get-ServerTime
    $args = "@Databases=N'$Database', @Tables=N'dbo.$Table', @Execute=N'Y', @LogToTable=N'Y', @ModificationThreshold=0, @StatisticsSample=10, @TimeLimit=120, @$Parameter=N'$Value'"
    # An included columnstore table must have its column / rowstore statistics attempted
    # without error.  The statistics object owned by the columnstore index itself cannot be
    # updated (error 35337) and must not be scheduled; before that was fixed, these checks
    # accepted 35337 as the proof that the table had been included.
    $columnstoreError = $false
    try { Invoke-StatUpdate $args }
    catch {
        if ($_.Exception.Message -match '35337|statistics cannot be updated on a columnstore index') { $columnstoreError = $true }
        else { throw }
    }
    $attempts = @(Get-LoggedCommands $Table $since)
    return [pscustomobject]@{
        Attempts = $attempts.Count
        ColumnstoreError = $columnstoreError -or @($attempts | Where-Object ErrorNumber -eq 35337).Count -gt 0
        HasUnexpectedErrors = @($attempts | Where-Object { $_.ErrorNumber -ne 0 -and $_.ErrorNumber -ne 35337 }).Count -gt 0
    }
}

function Invoke-JobNameProbe {
    $connection = New-SqlConnection
    $captureTable = "IF OBJECT_ID(N'dbo.ParamBehaviorJobContext', N'U') IS NOT NULL DROP TABLE dbo.ParamBehaviorJobContext; CREATE TABLE dbo.ParamBehaviorJobContext (ContextInfo varbinary(128) NULL);"
    $dropTrigger = "IF OBJECT_ID(N'dbo.trg_ParamBehaviorJobName', N'TR') IS NOT NULL DROP TRIGGER dbo.trg_ParamBehaviorJobName;"
    $trigger = @"
CREATE TRIGGER dbo.trg_ParamBehaviorJobName ON dbo.CommandLog
AFTER INSERT
AS
BEGIN
    SET NOCOUNT ON;
    INSERT [$Database].dbo.ParamBehaviorJobContext (ContextInfo)
    SELECT CONTEXT_INFO()
    FROM inserted
    WHERE DatabaseName = N'$Database'
      AND ObjectName = N'sp_StatUpdate'
      AND CommandType = N'SP_STATUPDATE_START';
END;
"@
    try {
        Invoke-SetupSql "USE [$Database]; $captureTable"
        Invoke-SetupSql $dropTrigger
        Invoke-SetupSql $trigger

        $connection.Open()
        $jobCommand = $connection.CreateCommand()
        $jobCommand.CommandText = "EXEC dbo.sp_StatUpdate @Databases=N'$Database', @Tables=N'dbo.ParamBehaviorJob', @Execute=N'Y', @LogToTable=N'Y', @ModificationThreshold=0, @StatisticsSample=10, @TimeLimit=120, @JobName=N'ParameterBehaviorProof';"
        $jobCommand.CommandTimeout = 180
        [void](Invoke-DrainReader $jobCommand)
        $captureCommand = $connection.CreateCommand()
        $captureCommand.CommandText = "SELECT COUNT_BIG(*) FROM [$Database].dbo.ParamBehaviorJobContext WHERE CHARINDEX(CONVERT(varbinary(128), N'Job:ParameterBehaviorProof'), ContextInfo) > 0;"
        $observed = [long]$captureCommand.ExecuteScalar() -gt 0
        $restoreCommand = $connection.CreateCommand()
        $restoreCommand.CommandText = 'SELECT CONVERT(nvarchar(128), CONTEXT_INFO());'
        $restoredValue = $restoreCommand.ExecuteScalar()
        $restored = if ($null -eq $restoredValue -or $restoredValue -is [DBNull]) { '' } else { [string]$restoredValue }
        return [pscustomobject]@{ Observed = $observed; Restored = [string]::IsNullOrEmpty($restored) }
    } finally {
        try { Invoke-SetupSql $dropTrigger } catch { }
        $connection.Dispose()
    }
}

function Invoke-AnsiProbe([string]$Ansi) {
    $connection = New-SqlConnection
    $messages = [System.Collections.Generic.List[string]]::new()
    try {
        $connection.add_InfoMessage({ param($sender,$eventArgs) $null = $messages.Add([string]$eventArgs.Message) })
        $connection.FireInfoMessageEventOnUserErrors = $true
        $connection.Open()
        $command = $connection.CreateCommand()
        $command.CommandText = "EXEC dbo.sp_StatUpdate @Databases=N'$Database', @Tables=N'dbo.Orders', @Execute=N'N', @LogToTable=N'Y', @Ansi=N'$Ansi';"
        $command.CommandTimeout = 120
        $resultHasEscape = Invoke-DrainReader $command
        $versionCommand = $connection.CreateCommand()
        $versionCommand.CommandText = "SELECT CONVERT(nvarchar(128),SERVERPROPERTY(N'ProductVersion'));"
        $build = [string]$versionCommand.ExecuteScalar()
        return [pscustomobject]@{ Messages = @($messages); ResultHasEscape = $resultHasEscape; Build = $build; Error = $null }
    } catch {
        $detail = $_.Exception.Message.Replace($Password, '[redacted]')
        return [pscustomobject]@{ Messages = @($messages); ResultHasEscape = $false; Build = $null; Error = $detail }
    } finally { $connection.Dispose() }
}

try {
    $colored = Invoke-AnsiProbe 'Y'
    $plain = Invoke-AnsiProbe 'N'
    if ($colored.Error) { throw "ANSI-enabled call failed ($($colored.Error))." }
    if ($plain.Error) { throw "ANSI-disabled call failed ($($plain.Error))." }
    $escape = [string][char]27
    $ansiHasEscape = @($colored.Messages | Where-Object { $_.Contains($escape) }).Count -gt 0
    $plainHasEscape = @($plain.Messages | Where-Object { $_.Contains($escape) }).Count -gt 0
    $coloredHasEscapeInResults = [bool]$colored.ResultHasEscape
    $plainHasEscapeInResults = [bool]$plain.ResultHasEscape
    $sqlBuild = $colored.Build
    if ($ansiHasEscape -and -not $plainHasEscape -and -not $coloredHasEscapeInResults -and -not $plainHasEscapeInResults) { Add-Check '@ansi' 'PASS' }
    else { Add-Check '@ansi' 'FAIL' ("ansi_escape={0}; plain_escape={1}; ansi_result_escape={2}; plain_result_escape={3}; ansi_messages={4}; plain_messages={5}." -f $ansiHasEscape,$plainHasEscape,$coloredHasEscapeInResults,$plainHasEscapeInResults,$colored.Messages.Count,$plain.Messages.Count) }
} catch {
    $reason = $_.Exception.Message.Replace($Password, '[redacted]')
    if (@($checks | Where-Object check -eq '@ansi').Count -eq 0) { Add-Check '@ansi' 'FAIL' "Probe failed ($reason)." }
}

try {
    New-BehaviorFixtures
    $since = Get-ServerTime
    Invoke-StatUpdate "@Databases=N'$Database', @Statistics=N'dbo.ParamBehaviorCap.Stat_ParamBehaviorCap_Value', @Execute=N'Y', @LogToTable=N'Y', @StatisticsSample=100, @FirstTimeFullScanCapRows=1, @TimeLimit=120"
    $commands = Get-LoggedCommands 'ParamBehaviorCap' $since
    $capped = @($commands | Where-Object { $_.ErrorNumber -eq 0 -and $_.Command -match '(?i)\bSAMPLE\s+10\s+PERCENT\b' -and $_.Command -notmatch '(?i)\bFULLSCAN\b' }).Count -gt 0
    if ($capped) { Add-Check '@firsttimefullscancaprows' 'PASS' }
    else { Add-Check '@firsttimefullscancaprows' 'FAIL' 'No logged 10 percent sample command was found for a first-time stat above the configured row threshold.' }
} catch {
    $reason = $_.Exception.Message.Replace($Password, '[redacted]')
    Add-Check '@firsttimefullscancaprows' 'FAIL' "Probe failed ($reason)."
}

try {
    $skipped = Invoke-ColumnstoreProbe 'ParamBehaviorNCCI' 'SkipTablesWithNCCI' 'Y'
    $included = Invoke-ColumnstoreProbe 'ParamBehaviorNCCI' 'SkipTablesWithNCCI' 'N'
    if ($skipped.Attempts -eq 0 -and $included.Attempts -gt 0 -and -not $included.ColumnstoreError -and -not $included.HasUnexpectedErrors) { Add-Check '@skiptableswithncci' 'PASS' }
    else { Add-Check '@skiptableswithncci' 'FAIL' "NCCI behavior mismatch (skipped attempts=$($skipped.Attempts); included attempts=$($included.Attempts); columnstore error 35337=$($included.ColumnstoreError); unexpected errors=$($included.HasUnexpectedErrors))." }
} catch {
    $reason = $_.Exception.Message.Replace($Password, '[redacted]')
    Add-Check '@skiptableswithncci' 'FAIL' "Probe failed ($reason)."
}

try {
    $observed = Invoke-JobNameProbe
    if ($observed.Observed -and $observed.Restored) { Add-Check '@jobname' 'PASS' }
    else { Add-Check '@jobname' 'FAIL' "Job context was not visible during execution or caller context was not restored (observed=$($observed.Observed); restored=$($observed.Restored))." }
} catch {
    $reason = $_.Exception.Message.Replace($Password, '[redacted]')
    Add-Check '@jobname' 'FAIL' "Probe failed ($reason)."
}

try {
    $skipped = Invoke-ColumnstoreProbe 'ParamBehaviorCCI' 'SkipTablesWithCCI' 'Y'
    $included = Invoke-ColumnstoreProbe 'ParamBehaviorCCI' 'SkipTablesWithCCI' 'N'
    if ($skipped.Attempts -eq 0 -and $included.Attempts -gt 0 -and -not $included.ColumnstoreError -and -not $included.HasUnexpectedErrors) { Add-Check '@skiptableswithcci' 'PASS' }
    else { Add-Check '@skiptableswithcci' 'FAIL' "CCI behavior mismatch (skipped attempts=$($skipped.Attempts); included attempts=$($included.Attempts); columnstore error 35337=$($included.ColumnstoreError); unexpected errors=$($included.HasUnexpectedErrors))." }
} catch {
    $reason = $_.Exception.Message.Replace($Password, '[redacted]')
    Add-Check '@skiptableswithcci' 'FAIL' "Probe failed ($reason)."
}

# ---------------------------------------------------------------------------
# Regression probes for defects found on release 3.11.6.
# Each probe is one T-SQL batch run in master against scratch databases made
# here ({DB} = "ParamBehavior_<run>", plus {DB}_cs / {DB}_c100 where a probe
# needs them).  A probe sets @pass / @detail; an unexpected error fails it.
# Message = text that must appear in the procedure's messages; Status = value
# that must appear in the Status column of a returned summary row.
# ---------------------------------------------------------------------------
$probeDb = "ParamBehavior_$([guid]::NewGuid().ToString('N').Substring(0, 8))"
$regressionProbes = [ordered]@{}
$regressionProbes['@StaleHours: qualifies stats as an alternative to the modification threshold'] = @{ Message = ''; Status = ''; Sql = @'
DECLARE @stale_found int;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders', @ModificationThreshold = 999999999, @StaleHours = 0,
     @Execute = N'N', @LogToTable = N'N', @StatsFoundOut = @stale_found OUTPUT;
SELECT @pass = CASE WHEN @stale_found > 0 THEN 1 ELSE 0 END,
       @detail = CONCAT(N'found=', @stale_found, N' with modification threshold=999999999 and @StaleHours=0');
'@ }
$regressionProbes['@ExcludeTables: unqualified table name excludes the table'] = @{ Message = ''; Status = ''; Sql = @'
DECLARE @both int, @excluded int, @one int;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders,dbo.OrderArchive', @Execute = N'N', @LogToTable = N'N', @StatsFoundOut = @both OUTPUT;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders,dbo.OrderArchive', @ExcludeTables = N'OrderArchive', @Execute = N'N', @LogToTable = N'N', @StatsFoundOut = @excluded OUTPUT;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders', @Execute = N'N', @LogToTable = N'N', @StatsFoundOut = @one OUTPUT;
SELECT @pass = CASE WHEN @both > @one AND @one > 0 AND @excluded = @one THEN 1 ELSE 0 END,
       @detail = CONCAT(N'both tables found=', @both, N'; with @ExcludeTables=OrderArchive found=', @excluded, N'; dbo.Orders alone found=', @one);
'@ }
$regressionProbes['warning codes: BACKUP_RUNNING and LOW_UPTIME only when true'] = @{ Message = ''; Status = ''; Sql = @'
DECLARE @server_started datetime2(7), @low_expected bit, @low_code bit, @low_text bit,
        @backup_expected bit, @backup_code bit, @backup_text bit;
SELECT @server_started = sqlserver_start_time FROM sys.dm_os_sys_info;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders', @Execute = N'N', @LogToTable = N'N',
     @WarningsOut = @w OUTPUT, @WarningsCodesOut = @codes OUTPUT;
SELECT @n = COUNT(*) FROM sys.dm_exec_requests WHERE command LIKE N'BACKUP%';
SET @low_expected = CASE WHEN @server_started >= DATEADD(HOUR, -24, SYSDATETIME()) THEN 1 ELSE 0 END;
SET @low_code = CASE WHEN ISNULL(@codes, N'') LIKE N'%LOW_UPTIME%' THEN 1 ELSE 0 END;
SET @low_text = CASE WHEN ISNULL(@w, N'') LIKE N'%LOW_UPTIME%' THEN 1 ELSE 0 END;
SET @backup_expected = CASE WHEN @n > 0 THEN 1 ELSE 0 END;
SET @backup_code = CASE WHEN ISNULL(@codes, N'') LIKE N'%BACKUP_RUNNING%' THEN 1 ELSE 0 END;
SET @backup_text = CASE WHEN ISNULL(@w, N'') LIKE N'%BACKUP_RUNNING%' THEN 1 ELSE 0 END;
SELECT @pass = CASE WHEN @low_code = @low_expected AND @low_text = @low_code
                          AND @backup_code = @backup_expected AND @backup_text = @backup_code THEN 1 ELSE 0 END,
       @detail = CONCAT(N'backup requests=', @n, N'; low-uptime expected=', @low_expected,
                        N'; codes=', @codes, N'; warnings=', @w);
'@ }
$regressionProbes['option values: lower case is accepted and applied'] = @{ Message = ''; Status = ''; MessagePatterns = @('(?m)^\s*@TargetNorecompute\s*=\s*BOTH\s*$', '(?m)^\s*@SortOrder\s*=\s*ROWS\s*$'); Sql = @'
EXEC [{DB}].sys.sp_executesql N'
CREATE TABLE dbo.SortSmall (id int NOT NULL PRIMARY KEY, value int NULL);
CREATE TABLE dbo.SortLarge (id int NOT NULL PRIMARY KEY, value int NULL);
INSERT dbo.SortSmall SELECT TOP (100) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns;
INSERT dbo.SortLarge SELECT TOP (1000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
CREATE STATISTICS st_value ON dbo.SortSmall(value); CREATE STATISTICS st_value ON dbo.SortLarge(value);
UPDATE STATISTICS dbo.SortSmall WITH FULLSCAN; UPDATE STATISTICS dbo.SortLarge WITH FULLSCAN;
UPDATE TOP (80) dbo.SortSmall SET value = value + 1;
UPDATE TOP (1) dbo.SortLarge SET value = value + 1;';
IF OBJECT_ID(N'dbo.ParamBehaviorRowsUpper', N'U') IS NOT NULL DROP TABLE dbo.ParamBehaviorRowsUpper;
IF OBJECT_ID(N'dbo.ParamBehaviorRowsLower', N'U') IS NOT NULL DROP TABLE dbo.ParamBehaviorRowsLower;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.SortSmall,dbo.SortLarge', @TargetNorecompute = N'BOTH', @SortOrder = N'ROWS',
     @ModificationThreshold = 0, @Execute = N'N', @LogToTable = N'N', @WhatIfOutputTable = N'dbo.ParamBehaviorRowsUpper', @StatsFoundOut = @found OUTPUT;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.SortSmall,dbo.SortLarge', @TargetNorecompute = N'both', @SortOrder = N'rows',
     @ModificationThreshold = 0, @Execute = N'n', @LogToTable = N'n', @Debug = 1, @WhatIfOutputTable = N'dbo.ParamBehaviorRowsLower', @StatsFoundOut = @found2 OUTPUT;
DECLARE @first_upper sysname = (SELECT TOP (1) TableName FROM dbo.ParamBehaviorRowsUpper ORDER BY SequenceNum),
        @first_lower sysname = (SELECT TOP (1) TableName FROM dbo.ParamBehaviorRowsLower ORDER BY SequenceNum),
        @same_order bit = CASE WHEN NOT EXISTS (SELECT SequenceNum, DatabaseName, SchemaName, TableName, StatName FROM dbo.ParamBehaviorRowsUpper EXCEPT SELECT SequenceNum, DatabaseName, SchemaName, TableName, StatName FROM dbo.ParamBehaviorRowsLower)
                                    AND NOT EXISTS (SELECT SequenceNum, DatabaseName, SchemaName, TableName, StatName FROM dbo.ParamBehaviorRowsLower EXCEPT SELECT SequenceNum, DatabaseName, SchemaName, TableName, StatName FROM dbo.ParamBehaviorRowsUpper)
                               THEN 1 ELSE 0 END;
SELECT @pass = CASE WHEN @found > 0 AND @found2 = @found AND @first_upper = N'SortLarge' AND @first_lower = @first_upper AND @same_order = 1 THEN 1 ELSE 0 END,
       @detail = CONCAT(N'upper/lower stats=', @found, N'/', @found2, N'; first tables=', @first_upper, N'/', @first_lower, N'; same ordered stat set=', @same_order);
DROP TABLE dbo.ParamBehaviorRowsUpper; DROP TABLE dbo.ParamBehaviorRowsLower;
'@ }
$regressionProbes['option values: NULL is rejected'] = @{ Message = ''; Status = ''; Sql = @'
SET @n = 0;
BEGIN TRY EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders', @Execute = NULL, @LogToTable = N'N'; END TRY
BEGIN CATCH IF ERROR_MESSAGE() LIKE N'%@Execute%' SET @n += 1; END CATCH;
BEGIN TRY EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders', @TargetNorecompute = NULL, @Execute = N'N', @LogToTable = N'N'; END TRY
BEGIN CATCH IF ERROR_MESSAGE() LIKE N'%@TargetNorecompute%' SET @n += 1; END CATCH;
BEGIN TRY EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders', @StatsInParallel = NULL, @Execute = N'N', @LogToTable = N'N'; END TRY
BEGIN CATCH IF ERROR_MESSAGE() LIKE N'%@StatsInParallel%' SET @n += 1; END CATCH;
SELECT @pass = CASE WHEN @n = 3 THEN 1 ELSE 0 END, @detail = CONCAT(@n, N' of 3 NULL values rejected (@Execute, @TargetNorecompute, @StatsInParallel)');
'@ }
$regressionProbes['integer parameters: negative values are rejected'] = @{ Message = ''; Status = ''; Sql = @'
SET @n = 0;
BEGIN TRY EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders', @QueryStoreTopPlans = -1, @Execute = N'N', @LogToTable = N'N'; END TRY
BEGIN CATCH IF ERROR_MESSAGE() LIKE N'%@QueryStoreTopPlans%' SET @n += 1; END CATCH;
BEGIN TRY EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders', @MinTempdbFreeMB = -1, @Execute = N'N', @LogToTable = N'N'; END TRY
BEGIN CATCH IF ERROR_MESSAGE() LIKE N'%@MinTempdbFreeMB%' SET @n += 1; END CATCH;
SELECT @pass = CASE WHEN @n = 2 THEN 1 ELSE 0 END, @detail = CONCAT(@n, N' of 2 negative values rejected (@QueryStoreTopPlans, @MinTempdbFreeMB)');
'@ }
$regressionProbes['incremental statistics: FULLSCAN with some partitions stale'] = @{ Message = ''; Status = ''; Sql = @'
EXEC [{DB}].sys.sp_executesql N'
CREATE PARTITION FUNCTION pf_a (int) AS RANGE RIGHT FOR VALUES (1000, 5000, 100000);
CREATE PARTITION SCHEME ps_a AS PARTITION pf_a ALL TO ([PRIMARY]);
CREATE TABLE dbo.PartInc (id int NOT NULL, a int NULL,
    CONSTRAINT pk_PartInc PRIMARY KEY CLUSTERED (id) WITH (STATISTICS_INCREMENTAL = ON)) ON ps_a(id);
CREATE STATISTICS st_inc ON dbo.PartInc(a) WITH INCREMENTAL = ON;
INSERT dbo.PartInc SELECT TOP (60) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns;
INSERT dbo.PartInc SELECT TOP (6000) 1000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 2 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
UPDATE STATISTICS dbo.PartInc;
INSERT dbo.PartInc SELECT TOP (6000) 50000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 3 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;';
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.PartInc', @StatisticsSample = 100, @LogToTable = N'N',
     @StatsFoundOut = @found OUTPUT, @StatsSucceededOut = @ok OUTPUT, @StatsFailedOut = @failed OUTPUT;
SELECT @pass = CASE WHEN @found = 2 AND @ok = 2 AND @failed = 0 THEN 1 ELSE 0 END,
       @detail = CONCAT(N'found=', @found, N' succeeded=', @ok, N' failed=', @failed, N' (expected 2/2/0)');
'@ }
$regressionProbes['@MaxDOP with a partially stale incremental statistic'] = @{ Message = ''; Status = ''; Sql = @'
EXEC [{DB}].sys.sp_executesql N'
CREATE PARTITION FUNCTION pf_m (int) AS RANGE RIGHT FOR VALUES (1000, 5000, 100000);
CREATE PARTITION SCHEME ps_m AS PARTITION pf_m ALL TO ([PRIMARY]);
CREATE TABLE dbo.PartDop (id int NOT NULL, a int NULL, CONSTRAINT pk_PartDop PRIMARY KEY CLUSTERED (id)) ON ps_m(id);
CREATE STATISTICS st_inc ON dbo.PartDop(a) WITH INCREMENTAL = ON;
INSERT dbo.PartDop VALUES (10, 1), (1010, 2), (5010, 3), (100010, 4);
UPDATE STATISTICS dbo.PartDop (st_inc) WITH FULLSCAN;
INSERT dbo.PartDop SELECT TOP (6000) 50000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 5 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;';
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.PartDop', @Statistics = N'dbo.PartDop.st_inc', @StatisticsSample = 100, @MaxDOP = 2, @LogToTable = N'N',
     @StatsSucceededOut = @ok OUTPUT, @StatsFailedOut = @failed OUTPUT;
SELECT @pass = CASE WHEN @ok = 1 AND @failed = 0 THEN 1 ELSE 0 END, @detail = CONCAT(N'succeeded=', @ok, N' failed=', @failed, N' (expected 1/0)');
'@ }
$regressionProbes['@MaxDOP on a critical table: no PERSIST_SAMPLE_PERCENT without a sample option'] = @{ Message = ''; Status = ''; Sql = @'
EXEC [{DB}].sys.sp_executesql N'
CREATE TABLE dbo.CritDop (id int NOT NULL CONSTRAINT pk_CritDop PRIMARY KEY, a int NULL);
INSERT dbo.CritDop VALUES (1, 1);
CREATE STATISTICS st_a ON dbo.CritDop(a) WITH FULLSCAN;
INSERT dbo.CritDop SELECT TOP (6000) 1 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 2 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;';
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.CritDop', @CriticalTables = N'dbo.CritDop', @MaxDOP = 1, @LogToTable = N'N',
     @StatsSucceededOut = @ok OUTPUT, @StatsFailedOut = @failed OUTPUT;
SELECT @pass = CASE WHEN @ok >= 1 AND @failed = 0 THEN 1 ELSE 0 END, @detail = CONCAT(N'succeeded=', @ok, N' failed=', @failed);
'@ }
$regressionProbes['@Databases: list longer than 128 characters with CommandLog logging'] = @{ Message = ''; Status = ''; Sql = @'
EXEC [{DB}].sys.sp_executesql N'
CREATE TABLE dbo.LongDbList (id int NOT NULL PRIMARY KEY, a int NULL);
INSERT dbo.LongDbList SELECT TOP (60) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns;
CREATE STATISTICS st_a ON dbo.LongDbList(a) WITH FULLSCAN;
INSERT dbo.LongDbList SELECT TOP (6000) 1000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 2 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;';
SET @sql = N'{DB}' + REPLICATE(N', -ParamBehavior_absent_database', 6);
EXEC dbo.sp_StatUpdate @Databases = @sql, @Tables = N'dbo.LongDbList', @LogToTable = N'Y',
     @StatsSucceededOut = @ok OUTPUT, @StatsFailedOut = @failed OUTPUT, @StopReasonOut = @s OUTPUT;
SELECT @pass = CASE WHEN @ok >= 1 AND @failed = 0 THEN 1 ELSE 0 END,
       @detail = CONCAT(N'list length=', LEN(@sql), N' succeeded=', @ok, N' failed=', @failed, N' StopReason=', @s);
'@ }
$regressionProbes['case-sensitive database: names that differ only by case are all updated'] = @{ Message = ''; Status = ''; Sql = @'
IF DB_ID(N'{DB}_cs') IS NULL CREATE DATABASE [{DB}_cs] COLLATE Latin1_General_100_CS_AS;
EXEC [{DB}_cs].sys.sp_executesql N'
CREATE TABLE dbo.Orders (id int NOT NULL CONSTRAINT PK_Orders_1 PRIMARY KEY, a int NULL);
CREATE TABLE dbo.ORDERS (id int NOT NULL CONSTRAINT PK_Orders_2 PRIMARY KEY, a int NULL);
CREATE TABLE dbo.orders (id int NOT NULL CONSTRAINT PK_Orders_3 PRIMARY KEY, a int NULL);
CREATE STATISTICS st_a ON dbo.Orders(a); CREATE STATISTICS st_a ON dbo.ORDERS(a); CREATE STATISTICS ST_A ON dbo.orders(a);
INSERT dbo.Orders SELECT TOP (60) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns;
INSERT dbo.ORDERS SELECT TOP (60) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns;
INSERT dbo.orders SELECT TOP (60) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns;
UPDATE STATISTICS dbo.Orders; UPDATE STATISTICS dbo.ORDERS; UPDATE STATISTICS dbo.orders;
INSERT dbo.Orders SELECT TOP (6000) 1000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 2 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
INSERT dbo.ORDERS SELECT TOP (6000) 1000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 2 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
INSERT dbo.orders SELECT TOP (6000) 1000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 2 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;';
EXEC dbo.sp_StatUpdate @Databases = N'{DB}_cs', @LogToTable = N'N',
     @StatsFoundOut = @found OUTPUT, @StatsSucceededOut = @ok OUTPUT, @StatsFailedOut = @failed OUTPUT;
EXEC [{DB}_cs].sys.sp_executesql N'SELECT @n = COUNT(*) FROM sys.stats AS s JOIN sys.objects AS o ON o.object_id = s.object_id AND o.type = ''U''
    CROSS APPLY sys.dm_db_stats_properties(s.object_id, s.stats_id) AS sp WHERE sp.modification_counter >= 5000;', N'@n int OUTPUT', @n = @n OUTPUT;
SELECT @pass = CASE WHEN @n = 0 AND @found = 6 AND @ok = 6 THEN 1 ELSE 0 END,
       @detail = CONCAT(N'found=', @found, N' succeeded=', @ok, N' failed=', @failed, N'; statistics still stale afterwards=', @n, N' (expected 6/6, 0 stale)');
'@ }
$regressionProbes['percent sign in a table name: no format error'] = @{ Message = 'dbo.pct%name.st_a (mods'; Status = ''; Sql = @'
EXEC [{DB}].sys.sp_executesql N'
CREATE TABLE dbo.[pct%name] (id int NOT NULL PRIMARY KEY, a int NULL);
INSERT dbo.[pct%name] SELECT TOP (60) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns;
CREATE STATISTICS st_a ON dbo.[pct%name](a) WITH FULLSCAN;
INSERT dbo.[pct%name] SELECT TOP (6000) 1000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 2 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;';
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.pct%name', @LogToTable = N'N',
     @StatsSucceededOut = @ok OUTPUT, @StatsFailedOut = @failed OUTPUT;
SELECT @pass = CASE WHEN @ok >= 1 AND @failed = 0 THEN 1 ELSE 0 END, @detail = CONCAT(N'succeeded=', @ok, N' failed=', @failed);
'@ }
$regressionProbes['@Statistics: list longer than 128 characters is used in full'] = @{ Message = ''; Status = ''; Sql = @'
EXEC [{DB}].sys.sp_executesql N'
CREATE TABLE dbo.LongList (id int NOT NULL PRIMARY KEY, c1 int, c2 int, c3 int, c4 int, c5 int, c6 int);
INSERT dbo.LongList SELECT TOP (500) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1, 2, 3, 4, 5, 6 FROM sys.all_columns;
CREATE STATISTICS Stat_LongList_Column1 ON dbo.LongList(c1); CREATE STATISTICS Stat_LongList_Column2 ON dbo.LongList(c2);
CREATE STATISTICS Stat_LongList_Column3 ON dbo.LongList(c3); CREATE STATISTICS Stat_LongList_Column4 ON dbo.LongList(c4);
CREATE STATISTICS Stat_LongList_Column5 ON dbo.LongList(c5); CREATE STATISTICS Stat_LongList_Column6 ON dbo.LongList(c6);';
SET @sql = N'dbo.LongList.Stat_LongList_Column1,dbo.LongList.Stat_LongList_Column2,dbo.LongList.Stat_LongList_Column3,'
         + N'dbo.LongList.Stat_LongList_Column4,dbo.LongList.Stat_LongList_Column5,dbo.LongList.Stat_LongList_Column6';
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Statistics = @sql, @Execute = N'N', @LogToTable = N'N', @StatsFoundOut = @found OUTPUT;
SELECT @pass = CASE WHEN @found = 6 THEN 1 ELSE 0 END, @detail = CONCAT(N'list length=', LEN(@sql), N'; 6 statistics named, found=', @found);
'@ }
$regressionProbes['names that match nothing are reported in the warnings'] = @{ Message = ''; Status = ''; Sql = @'
SET @n = 0;
EXEC dbo.sp_StatUpdate @Databases = N'{DB},{DB}_typo', @Tables = N'dbo.Orders', @Execute = N'N', @LogToTable = N'N', @WarningsOut = @w OUTPUT;
IF @w LIKE N'%UNMATCHED_DATABASES: {DB}[_]typo%' SET @n += 1;
SET @w = NULL;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders,dbo.Custommers,[dbo].[OrderArchive]', @Execute = N'N', @LogToTable = N'N', @WarningsOut = @w OUTPUT;
IF @w LIKE N'%UNMATCHED_TABLES: dbo.Custommers;%' SET @n += 1;
SET @w = NULL;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Statistics = N'dbo.Orders.st_a,dbo.Orders.st_aa', @Execute = N'N', @LogToTable = N'N', @WarningsOut = @w OUTPUT;
IF @w LIKE N'%UNMATCHED_STATISTICS: dbo.Orders.st_aa;%' SET @n += 1;
SELECT @pass = CASE WHEN @n = 3 THEN 1 ELSE 0 END, @detail = CONCAT(@n, N' of 3 unmatched names reported (@Databases, @Tables, @Statistics)');
'@ }
$regressionProbes['@Help: an unrecognised value shows the help instead of starting a run'] = @{ Message = ''; Status = ''; HelpText = 'Quick start:'; NoRun = $true; Sql = @'
EXEC dbo.sp_StatUpdate @Help = N'YES', @Databases = N'{DB}', @Tables = N'dbo.Orders', @Execute = N'N', @LogToTable = N'N', @StopReasonOut = @s OUTPUT;
SELECT @pass = CASE WHEN @s IS NULL THEN 1 ELSE 0 END, @detail = CONCAT(N'StopReason after @Help=YES: ', ISNULL(@s, N'(none, no run started)'));
'@ }
$regressionProbes['session SET options: ANSI_PADDING or CONCAT_NULL_YIELDS_NULL OFF'] = @{ Message = ''; Status = ''; Sql = @'
/* The queue tables must exist for this to be a real test: dbo.QueueStatistic has a filtered index, and
   the statements that write to it used to be compiled under the caller's SET options. */
DECLARE @made_queue bit = 0, @made_queue_statistic bit = CASE WHEN OBJECT_ID(N'dbo.QueueStatistic') IS NULL THEN 1 ELSE 0 END;
IF OBJECT_ID(N'dbo.Queue') IS NULL
BEGIN
    CREATE TABLE dbo.Queue (QueueID int IDENTITY(1,1) NOT NULL CONSTRAINT PK_Queue PRIMARY KEY, SchemaName sysname NOT NULL,
        ObjectName sysname NOT NULL, Parameters nvarchar(max) NOT NULL, QueueStartTime datetime2(7) NULL,
        SessionID smallint NULL, RequestID int NULL, RequestStartTime datetime NULL);
    SET @made_queue = 1;
END;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.OrderArchive', @StatsInParallel = N'Y', @LogToTable = N'N';
IF OBJECT_ID(N'dbo.QueueStatistic') IS NULL RAISERROR(N'The parallel run did not create dbo.QueueStatistic.', 16, 1);
SET CONCAT_NULL_YIELDS_NULL OFF;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders', @Execute = N'N', @LogToTable = N'N', @StatsFoundOut = @found OUTPUT, @WarningsOut = @w OUTPUT;
SET CONCAT_NULL_YIELDS_NULL ON;
SET ANSI_PADDING OFF;
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.Orders', @Execute = N'N', @LogToTable = N'Y', @StatsFoundOut = @found2 OUTPUT;
SET ANSI_PADDING ON;
SELECT @pass = CASE WHEN @found > 0 AND @found2 > 0 AND ISNULL(@w, N'') NOT LIKE N'%DB_SKIPPED%' THEN 1 ELSE 0 END,
       @detail = CONCAT(N'CONCAT_NULL_YIELDS_NULL OFF found=', @found, N'; ANSI_PADDING OFF found=', @found2);
IF @made_queue_statistic = 1 DROP TABLE dbo.QueueStatistic;
IF @made_queue = 1 DROP TABLE dbo.Queue;
'@ }
$regressionProbes['offline filegroup: its tables are skipped, nothing fails'] = @{ Message = ''; Status = ''; Sql = @'
SET @sql = N'ALTER DATABASE [{DB}] ADD FILEGROUP fg_off;
ALTER DATABASE [{DB}] ADD FILE (NAME = N''{DB}_off'', FILENAME = N''' + CONVERT(nvarchar(260), SERVERPROPERTY(N'InstanceDefaultDataPath')) + N'{DB}_off.ndf'', SIZE = 8MB) TO FILEGROUP fg_off;';
EXEC (@sql);
EXEC [{DB}].sys.sp_executesql N'
CREATE TABLE dbo.OnOfflineFg (id int NOT NULL CONSTRAINT pk_OnOfflineFg PRIMARY KEY, a int NULL) ON fg_off;
INSERT dbo.OnOfflineFg SELECT TOP (60) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns;
CREATE STATISTICS st_a ON dbo.OnOfflineFg(a) WITH FULLSCAN;
UPDATE STATISTICS dbo.OnOfflineFg;
INSERT dbo.OnOfflineFg SELECT TOP (6000) 1000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 2 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
CHECKPOINT;';
ALTER DATABASE [{DB}] MODIFY FILE (NAME = N'{DB}_off', OFFLINE);
EXEC dbo.sp_StatUpdate @Databases = N'{DB}', @Tables = N'dbo.OnOfflineFg', @LogToTable = N'N',
     @StatsFoundOut = @found OUTPUT, @StatsFailedOut = @failed OUTPUT;
SELECT @pass = CASE WHEN @found = 0 AND @failed = 0 THEN 1 ELSE 0 END, @detail = CONCAT(N'found=', @found, N' failed=', @failed, N' (expected 0/0)');
'@ }

function Invoke-RegressionProbe([string]$Body) {
    $sql = @"
SET NOCOUNT ON;
DECLARE @found int, @found2 int, @ok int, @failed int, @n int, @s nvarchar(50), @w nvarchar(max), @codes nvarchar(max),
        @sql nvarchar(max), @pass bit = 0, @detail nvarchar(2000) = N'';
BEGIN TRY
$Body
END TRY
BEGIN CATCH
    SELECT @pass = 0, @detail = CONCAT(N'error ', ERROR_NUMBER(), N' in ', ERROR_PROCEDURE(), N' line ', ERROR_LINE(), N': ', LEFT(ERROR_MESSAGE(), 300));
END CATCH;
SET ANSI_PADDING ON; SET CONCAT_NULL_YIELDS_NULL ON;
IF OBJECT_ID(N'dbo.StatUpdateLock', N'U') IS NOT NULL EXEC (N'DELETE FROM dbo.StatUpdateLock WHERE SessionID = @@SPID;');
SELECT ProbePass = @pass, ProbeDetail = @detail;
"@
    $connection = New-SqlConnection
    $messages = [System.Collections.Generic.List[string]]::new()
    $statuses = [System.Collections.Generic.List[string]]::new()
    $helpText = [System.Collections.Generic.List[string]]::new()
    $pass = $false; $detail = 'The probe returned no verdict row.'
    try {
        $connection.add_InfoMessage({ param($sender, $eventArgs) $null = $messages.Add([string]$eventArgs.Message) })
        $connection.FireInfoMessageEventOnUserErrors = $true
        $connection.Open()
        $command = $connection.CreateCommand()
        $command.CommandText = $sql.Replace('{DB}', $probeDb)
        $command.CommandTimeout = 300
        $reader = $command.ExecuteReader()
        try {
            do {
                $names = @(for ($i = 0; $i -lt $reader.FieldCount; $i++) { $reader.GetName($i) })
                while ($reader.Read()) {
                    if ($names -contains 'ProbePass') { $pass = [bool]$reader['ProbePass']; $detail = [string]$reader['ProbeDetail'] }
                    elseif ($names -contains 'Status' -and $names -contains 'StopReason') { $null = $statuses.Add([string]$reader['Status']) }
                    elseif ($names -contains 'introduction') { $null = $helpText.Add([string]$reader['introduction']) }
                }
            } while ($reader.NextResult())
        } finally { $reader.Close() }
    } catch {
        $pass = $false; $detail = "Probe batch failed ($($_.Exception.Message.Replace($Password, '[redacted]')))."
    } finally { $connection.Dispose() }
    return [pscustomobject]@{ Pass = $pass; Detail = $detail; Messages = ($messages -join "`n"); Statuses = @($statuses); HelpText = ($helpText -join "`n") }
}

$probeSetupError = ''
try {
    Invoke-SetupSql @"
CREATE DATABASE [$probeDb];
EXEC [$probeDb].sys.sp_executesql N'
CREATE TABLE dbo.Orders (id int NOT NULL CONSTRAINT pk_Orders PRIMARY KEY, a int NULL);
CREATE TABLE dbo.OrderArchive (id int NOT NULL CONSTRAINT pk_OrderArchive PRIMARY KEY, a int NULL);
INSERT dbo.Orders SELECT TOP (60) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns;
INSERT dbo.OrderArchive SELECT TOP (60) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 1 FROM sys.all_columns;
CREATE STATISTICS st_a ON dbo.Orders(a) WITH FULLSCAN; CREATE STATISTICS st_a ON dbo.OrderArchive(a) WITH FULLSCAN;
INSERT dbo.Orders SELECT TOP (6000) 1000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 2 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
INSERT dbo.OrderArchive SELECT TOP (6000) 1000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 2 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;';
"@
} catch { $probeSetupError = $_.Exception.Message.Replace($Password, '[redacted]') }

foreach ($probeName in $regressionProbes.Keys) {
    if ($probeSetupError) { Add-Check $probeName 'FAIL' "Probe fixture setup failed ($probeSetupError)."; continue }
    $probeSpec = $regressionProbes[$probeName]
    $outcome = Invoke-RegressionProbe $probeSpec.Sql
    $reason = $outcome.Detail
    $passed = $outcome.Pass
    if ($passed -and $probeSpec.Message -and $outcome.Messages -notmatch [regex]::Escape($probeSpec.Message)) { $passed = $false; $reason += " Expected message text not found: '$($probeSpec.Message)'." }
    if ($passed -and $probeSpec.MessagePatterns) {
        foreach ($pattern in $probeSpec.MessagePatterns) {
            if ($outcome.Messages -notmatch $pattern) { $passed = $false; $reason += ' Expected normalized option value was not reported in debug output.'; break }
        }
    }
    if ($passed -and $probeSpec.HelpText -and $outcome.HelpText -notmatch [regex]::Escape($probeSpec.HelpText)) { $passed = $false; $reason += ' The help result set was not returned.' }
    if ($passed -and $probeSpec.NoRun -and $outcome.Statuses.Count -gt 0) { $passed = $false; $reason += ' A run summary was returned after @Help.' }
    if ($passed -and $probeSpec.Status -and $outcome.Statuses -notcontains $probeSpec.Status) { $passed = $false; $reason += " Expected Status $($probeSpec.Status); got '$($outcome.Statuses -join ',')'." }
    if ($passed) { Add-Check $probeName 'PASS' } else { Add-Check $probeName 'FAIL' $reason }
}

try {
    Invoke-SetupSql @"
DECLARE @name sysname, @sql nvarchar(max);
DECLARE probe_dbs CURSOR LOCAL FAST_FORWARD FOR SELECT name FROM sys.databases WHERE name IN (N'$probeDb', N'${probeDb}_cs', N'${probeDb}_c100');
OPEN probe_dbs; FETCH probe_dbs INTO @name;
WHILE @@FETCH_STATUS = 0
BEGIN
    SET @sql = N'ALTER DATABASE ' + QUOTENAME(@name) + N' SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE ' + QUOTENAME(@name) + N';';
    EXEC (@sql);
    FETCH probe_dbs INTO @name;
END;
"@
} catch { Write-Warning "Probe database cleanup failed ($($_.Exception.GetType().Name))." }

try {
    $probe = New-SqlConnection
    $probe.Open()
    $cmd = $probe.CreateCommand(); $cmd.CommandText = 'SELECT CONVERT(nvarchar(128),SERVERPROPERTY(N''ProductVersion''));'
    $sqlBuild = [string]$cmd.ExecuteScalar(); $aliveAtEnd = $true
} catch { Write-Warning "SQL liveness probe failed ($($_.Exception.GetType().Name))." }
finally { if ($probe) { $probe.Dispose() } }

if ($ResultsPath) {
    if ($checks.Count -ne 22) { throw "Expected 22 parameter behavior checks; received $($checks.Count)." }
    $commit = (& git -C $repoRoot rev-parse HEAD).Trim()
    if ($LASTEXITCODE -ne 0 -or $commit -notmatch '^[0-9a-fA-F]{40}$') { throw 'Could not resolve the tested source commit.' }
    Import-Module (Join-Path $PSScriptRoot 'ReleaseResults.psm1') -Force
    $ended = Get-Date
    [void](Write-ReleaseRunList -Path $ResultsPath -Commit $commit -SqlVersion $version -SqlBuild $sqlBuild `
        -ServerAliveAtEnd $aliveAtEnd -Suite 'ParameterBehavior' -ExpectedCount 22 -Checks @($checks) `
        -StartedAt $started -EndedAt $ended -DurationMs ([long](($ended - $started).TotalMilliseconds)))
}
if (@($checks | Where-Object result -ne 'PASS').Count) { exit 1 }
exit 0
