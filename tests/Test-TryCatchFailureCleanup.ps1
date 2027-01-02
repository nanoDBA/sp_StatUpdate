<#
.SYNOPSIS
    Verifies that statistics failures are reported only after run finalization.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Server,
    [ValidateSet('2019','2022','2025')][string]$Version = '2022',
    [string]$Password = $(if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $env:SPSTATUPDATE_TEST_SQL_PASSWORD } else { '' }),
    [string]$ResultsPath = '',
    [bool]$FireInfoMessageEventOnUserErrors = $true
)

$ErrorActionPreference = 'Continue'
$startedAt = Get-Date
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot = Split-Path -Parent $scriptDir
$port = @{ '2019' = 1434; '2022' = 1432; '2025' = 1431 }[$Version]
if (-not $Password) { throw 'Release-gate SQL credentials are unavailable.' }
Import-Module (Join-Path $scriptDir 'ReleaseResults.psm1') -Force

function Invoke-Sql {
    param(
        [string]$Query,
        [string]$Database = 'master',
        [int]$Timeout = 300,
        [bool]$FireInfoMessageEventOnUserErrors = $script:FireInfoMessageEventOnUserErrors
    )
    $connectionString = "Server=$Server,$port;Database=$Database;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $messages = [System.Collections.ArrayList]::new()
    $severityClasses = [System.Collections.ArrayList]::new()
    $connection = $null
    try {
        $connection = [System.Data.SqlClient.SqlConnection]::new($connectionString)
        $connection.add_InfoMessage({
            param($sender, $eventArgs)
            $null = $messages.Add($eventArgs.Message)
            foreach ($sqlError in $eventArgs.Errors) { $null = $severityClasses.Add([int]$sqlError.Class) }
        })
        $connection.FireInfoMessageEventOnUserErrors = $FireInfoMessageEventOnUserErrors
        $connection.Open()
        $command = $connection.CreateCommand()
        $command.CommandText = $Query
        $command.CommandTimeout = $Timeout
        $adapter = [System.Data.SqlClient.SqlDataAdapter]::new($command)
        $dataSet = [System.Data.DataSet]::new()
        $null = $adapter.Fill($dataSet)
        $connection.Close()
        return @{ Output = $messages; SeverityClasses = $severityClasses; DataSet = $dataSet; ExitCode = 0 }
    } catch {
        $inner = if ($_.Exception.InnerException) { $_.Exception.InnerException.Message } else { $_.Exception.Message }
        $exception = $_.Exception
        while ($exception -and $exception -isnot [System.Data.SqlClient.SqlException]) {
            $exception = $exception.InnerException
        }
        if ($exception -is [System.Data.SqlClient.SqlException]) {
            foreach ($sqlError in $exception.Errors) { $null = $severityClasses.Add([int]$sqlError.Class) }
        }
        return @{ Output = @($inner) + $messages; SeverityClasses = $severityClasses; DataSet = $null; ExitCode = 1 }
    } finally {
        if ($connection) { $connection.Dispose() }
    }
}

function Get-LastRow {
    param($Result)
    if (-not $Result.DataSet -or $Result.DataSet.Tables.Count -eq 0) { return $null }
    $table = $Result.DataSet.Tables[$Result.DataSet.Tables.Count - 1]
    if ($table.Rows.Count -eq 0) { return $null }
    return $table.Rows[0]
}

$results = [System.Collections.ArrayList]::new()
function Record {
    param([string]$Id, [bool]$Pass, [string]$Detail)
    $null = $results.Add([ordered]@{
        Test = $Id
        Result = $(if ($Pass) { 'PASS' } else { 'FAIL' })
        Detail = $Detail
    })
    $tag = if ($Pass) { 'PASS' } else { 'FAIL' }
    Write-Host "  [$tag] $Id -- $Detail"
}

$db = 'TryCatchFailure_' + [guid]::NewGuid().ToString('N').Substring(0, 10)
$consecutiveDb = 'TryCatchConsecutive_' + [guid]::NewGuid().ToString('N').Substring(0, 10)
$setup = Invoke-Sql -Query @"
CREATE DATABASE [$db];
CREATE DATABASE [$consecutiveDb];
"@ -Timeout 120
if ($setup.ExitCode -ne 0) { throw "Could not create failure test databases: $($setup.Output[0])" }

try {
    $seed = Invoke-Sql -Database $db -Query @"
CREATE TABLE dbo.FailTarget (ID int IDENTITY PRIMARY KEY, Val int NOT NULL, BadValue AS (1000 / Val));
INSERT INTO dbo.FailTarget (Val) SELECT TOP (3000) 1 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
CREATE STATISTICS StatFailBadValue ON dbo.FailTarget (BadValue);
CREATE TABLE dbo.GoodTarget (ID int IDENTITY PRIMARY KEY, Val int NOT NULL);
INSERT INTO dbo.GoodTarget (Val) SELECT TOP (1000) 1 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
CREATE STATISTICS StatGoodVal ON dbo.GoodTarget (Val);
UPDATE STATISTICS dbo.FailTarget StatFailBadValue WITH FULLSCAN;
UPDATE STATISTICS dbo.GoodTarget StatGoodVal WITH FULLSCAN;
INSERT INTO dbo.FailTarget (Val) SELECT TOP (4000) 0 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;
INSERT INTO dbo.GoodTarget (Val) SELECT TOP (20) 2 FROM sys.all_columns;
"@ -Timeout 120
    if ($seed.ExitCode -ne 0) { throw "Could not seed failure test database: $($seed.Output[0])" }

    $main = Invoke-Sql -Query @"
SET LOCK_TIMEOUT 5000;
DECLARE @before bigint = ISNULL((SELECT MAX(ID) FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_START'), 0);
DECLARE @caught nvarchar(2048)=N'', @after int=0, @failedOut int=-777, @runLabel nvarchar(100)=NULL;
BEGIN TRY
    EXEC dbo.sp_StatUpdate @Databases=N'$db', @ModificationThreshold=1, @LockTimeout=60,
        @Execute=N'Y', @LogToTable=N'Y', @StatsFailedOut=@failedOut OUTPUT;
END TRY
BEGIN CATCH
    SET @caught=ERROR_MESSAGE();
END CATCH;
SET @after=1;
SELECT TOP (1) @runLabel=ExtendedInfo.value(N'(/Parameters/RunLabel)[1]',N'nvarchar(100)')
FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'SP_STATUPDATE_START' ORDER BY ID DESC;
SELECT
    Caught=@caught, AfterTryBlock=@after, FailedOut=@failedOut, LockTimeoutAfter=@@LOCK_TIMEOUT,
    RunLabel=@runLabel,
    StartCount=(SELECT COUNT_BIG(*) FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'SP_STATUPDATE_START'),
    EndCount=(SELECT COUNT_BIG(*) FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@runLabel),
    EndFailed=(SELECT TOP(1) ExtendedInfo.value(N'(/Summary/StatsFailed)[1]',N'int') FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@runLabel),
    EndReason=(SELECT TOP(1) ExtendedInfo.value(N'(/Summary/StopReason)[1]',N'nvarchar(50)') FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@runLabel),
    UpdateRowsAfterStart=(SELECT COUNT_BIG(*) FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'UPDATE_STATISTICS'),
    FailId=(SELECT TOP(1) ID FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'UPDATE_STATISTICS' AND StatisticsName=N'StatFailBadValue' ORDER BY ID),
    FailEnded=(SELECT TOP(1) CASE WHEN EndTime IS NOT NULL AND ErrorNumber=8134 THEN 1 ELSE 0 END FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'UPDATE_STATISTICS' AND StatisticsName=N'StatFailBadValue' ORDER BY ID),
    GoodId=(SELECT TOP(1) ID FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'UPDATE_STATISTICS' AND StatisticsName=N'StatGoodVal' ORDER BY ID),
    GoodSucceeded=(SELECT TOP(1) CASE WHEN EndTime IS NOT NULL AND ISNULL(ErrorNumber,0)=0 THEN 1 ELSE 0 END FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'UPDATE_STATISTICS' AND StatisticsName=N'StatGoodVal' ORDER BY ID);
"@ -Timeout 180
    $m = Get-LastRow $main
    $label = if ($m) { [string]$m.RunLabel } else { '' }
    $endFailed = if ($m -and $m.EndFailed -isnot [DBNull]) { [int]$m.EndFailed } else { -1 }
    $endReason = if ($m -and $m.EndReason -isnot [DBNull]) { [string]$m.EndReason } else { '' }
    $mainEnded = $m -and [long]$m.StartCount -eq 1 -and [long]$m.EndCount -eq 1 -and $endFailed -eq 1 -and $endReason -eq 'COMPLETED'
    Record 'TCC01-START_END_AND_FAILURE_SUMMARY' $mainEnded "label=$label starts=$(if($m){$m.StartCount}else{'?'}) ends=$(if($m){$m.EndCount}else{'?'}) failed=$endFailed reason=$endReason"

    $goodAfterFailure = $m -and $m.FailId -isnot [DBNull] -and $m.GoodId -isnot [DBNull] -and
        [long]$m.GoodId -gt [long]$m.FailId -and [int]$m.GoodSucceeded -eq 1
    Record 'TCC02-GOOD_STAT_AFTER_FAILURE' $goodAfterFailure "fail_id=$(if($m){$m.FailId}else{'?'}) good_id=$(if($m){$m.GoodId}else{'?'}) good_succeeded=$(if($m){$m.GoodSucceeded}else{'?'})"

    $failedLogClosed = $m -and $m.FailEnded -isnot [DBNull] -and [int]$m.FailEnded -eq 1
    Record 'TCC03-FAILED_STAT_LOG_CLOSED' $failedLogClosed "error_8134_and_end_time=$(if($m){$m.FailEnded}else{'?'})"

    $callerSawFinalError = $m -and [string]$m.Caught -like '*failed statistic*' -and [string]$m.Caught -like '*StopReason=COMPLETED*' -and [string]$m.Caught -like '*8134*'
    Record 'TCC04-CALLER_CATCH_GETS_FINAL_ERROR_AND_CONTINUES' ($callerSawFinalError -and [int]$m.AfterTryBlock -eq 1) "caught=$([string]$m.Caught); after_try_block=$(if($m){$m.AfterTryBlock}else{'?'})"

    $restored = $m -and [int]$m.LockTimeoutAfter -eq 5000 -and [int]$m.FailedOut -eq -777
    Record 'TCC05-SESSION_AND_OUTPUT_STATE_AFTER_ERROR' $restored "lock_timeout=$(if($m){$m.LockTimeoutAfter}else{'?'}) failed_output=$(if($m){$m.FailedOut}else{'?'})"

    $failFast = Invoke-Sql -Query @"
DECLARE @caught nvarchar(2048)=N'', @before bigint=ISNULL((SELECT MAX(ID) FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_START'),0), @label nvarchar(100)=NULL;
BEGIN TRY EXEC dbo.sp_StatUpdate @Databases=N'$db', @ModificationThreshold=1, @FailFast=1, @Execute=N'Y', @LogToTable=N'Y'; END TRY
BEGIN CATCH SET @caught=ERROR_MESSAGE(); END CATCH;
SELECT TOP(1) @label=ExtendedInfo.value(N'(/Parameters/RunLabel)[1]',N'nvarchar(100)') FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'SP_STATUPDATE_START' ORDER BY ID DESC;
SELECT Caught=@caught, EndCount=(SELECT COUNT_BIG(*) FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@label),
       StopReason=(SELECT TOP(1) ExtendedInfo.value(N'(/Summary/StopReason)[1]',N'nvarchar(50)') FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@label);
"@ -Timeout 180
    $ff = Get-LastRow $failFast
    $ffOk = $ff -and [long]$ff.EndCount -eq 1 -and [string]$ff.StopReason -eq 'FAIL_FAST' -and [string]$ff.Caught -like '*StopReason=FAIL_FAST*'
    Record 'TCC06-FAIL_FAST_FINALIZES_BEFORE_ERROR' $ffOk "end_count=$(if($ff){$ff.EndCount}else{'?'}) stop=$(if($ff){$ff.StopReason}else{'?'}) caught=$(if($ff){$ff.Caught}else{'?'})"

    $consecutiveSetup = Invoke-Sql -Database $consecutiveDb -Query $(
        $sql = [System.Text.StringBuilder]::new("USE [$consecutiveDb];`n")
        for ($i = 1; $i -le 11; $i++) {
            [void]$sql.Append("CREATE TABLE dbo.FailTbl$i (ID int IDENTITY PRIMARY KEY, Val int NOT NULL, BadValue AS (1000 / Val)); INSERT INTO dbo.FailTbl$i (Val) SELECT TOP (1200) 1 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b; CREATE STATISTICS StatFail$i ON dbo.FailTbl$i (BadValue); UPDATE STATISTICS dbo.FailTbl$i StatFail$i WITH FULLSCAN; INSERT INTO dbo.FailTbl$i (Val) SELECT TOP (1300) 0 FROM sys.all_columns AS a CROSS JOIN sys.all_columns AS b;`n")
        }
        $sql.ToString()
    ) -Timeout 300
    if ($consecutiveSetup.ExitCode -ne 0) { throw "Could not prepare consecutive-failure fixture: $($consecutiveSetup.Output[0])" }
    $consecutive = Invoke-Sql -Query @"
DECLARE @caught nvarchar(2048)=N'', @before bigint=ISNULL((SELECT MAX(ID) FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_START'),0), @label nvarchar(100)=NULL;
BEGIN TRY EXEC dbo.sp_StatUpdate @Databases=N'$consecutiveDb', @ModificationThreshold=1, @Execute=N'Y', @LogToTable=N'Y'; END TRY
BEGIN CATCH SET @caught=ERROR_MESSAGE(); END CATCH;
SELECT TOP(1) @label=ExtendedInfo.value(N'(/Parameters/RunLabel)[1]',N'nvarchar(100)') FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'SP_STATUPDATE_START' ORDER BY ID DESC;
SELECT Caught=@caught, EndCount=(SELECT COUNT_BIG(*) FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@label),
       StopReason=(SELECT TOP(1) ExtendedInfo.value(N'(/Summary/StopReason)[1]',N'nvarchar(50)') FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@label),
       Failed=(SELECT TOP(1) ExtendedInfo.value(N'(/Summary/StatsFailed)[1]',N'int') FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@label);
"@ -Timeout 300
    $cf = Get-LastRow $consecutive
    $cfOk = $cf -and [long]$cf.EndCount -eq 1 -and [string]$cf.StopReason -eq 'CONSECUTIVE_FAILURES' -and [int]$cf.Failed -ge 10 -and [string]$cf.Caught -like '*StopReason=CONSECUTIVE_FAILURES*'
    Record 'TCC07-CONSECUTIVE_FAILURES_FINALIZES_BEFORE_ERROR' $cfOk "end_count=$(if($cf){$cf.EndCount}else{'?'}) stop=$(if($cf){$cf.StopReason}else{'?'}) failed=$(if($cf){$cf.Failed}else{'?'})"

    $parallel = Invoke-Sql -Query @"
DECLARE @caught nvarchar(2048)=N'', @before bigint=ISNULL((SELECT MAX(ID) FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_START'),0), @label nvarchar(100)=NULL;
IF OBJECT_ID(N'dbo.Queue',N'U') IS NULL
    CREATE TABLE dbo.Queue (
        QueueID int IDENTITY(1,1) NOT NULL CONSTRAINT PK_Queue PRIMARY KEY CLUSTERED,
        SchemaName sysname NULL, ObjectName sysname NOT NULL, Parameters nvarchar(max) NULL,
        QueueStartTime datetime2(7) NULL, SessionID smallint NULL, RequestID int NULL,
        RequestStartTime datetime NULL, ParameterFingerprint int NULL);
BEGIN TRY EXEC dbo.sp_StatUpdate @Databases=N'$db', @ModificationThreshold=1, @StatsInParallel=N'Y', @Execute=N'Y', @LogToTable=N'Y'; END TRY
BEGIN CATCH SET @caught=ERROR_MESSAGE(); END CATCH;
SELECT TOP(1) @label=ExtendedInfo.value(N'(/Parameters/RunLabel)[1]',N'nvarchar(100)') FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'SP_STATUPDATE_START' ORDER BY ID DESC;
SELECT Caught=@caught,
       QueueRows=(SELECT COUNT_BIG(*) FROM dbo.QueueStatistic WHERE DatabaseName=N'$db' AND ObjectName=N'FailTarget'),
       FinishedFailureClaims=(SELECT COUNT_BIG(*) FROM dbo.QueueStatistic WHERE DatabaseName=N'$db' AND ObjectName=N'FailTarget' AND TableStartTime IS NOT NULL AND TableEndTime IS NOT NULL AND StatsFailed=1),
       OpenClaims=(SELECT COUNT_BIG(*) FROM dbo.QueueStatistic WHERE DatabaseName=N'$db' AND ObjectName=N'FailTarget' AND SessionID IS NOT NULL AND TableEndTime IS NULL);
"@ -Timeout 300
    $pl = Get-LastRow $parallel
    $plOk = $pl -and [long]$pl.QueueRows -eq 1 -and [long]$pl.FinishedFailureClaims -eq 1 -and
        [long]$pl.OpenClaims -eq 0 -and [string]$pl.Caught -like '*failed statistic*'
    $parallelOutput = ($parallel.Output | ForEach-Object { [string]$_ }) -join ' '
    Record 'TCC08-PARALLEL_FAILURE_RELEASES_CLAIM' $plOk "exit=$($parallel.ExitCode) queue_rows=$(if($pl){$pl.QueueRows}else{'?'}) finished_failed_claims=$(if($pl){$pl.FinishedFailureClaims}else{'?'}) open_claims=$(if($pl){$pl.OpenClaims}else{'?'}) caught=$(if($pl){$pl.Caught}else{'?'}) output=$parallelOutput"

    $plain = Invoke-Sql -Query "EXEC dbo.sp_StatUpdate @Databases=N'$db', @ModificationThreshold=1, @Execute=N'Y', @LogToTable=N'Y';" -Timeout 180 -FireInfoMessageEventOnUserErrors $true
    $plainState = Invoke-Sql -Query @"
SELECT TOP(1) EndCount=(SELECT COUNT_BIG(*) FROM dbo.CommandLog AS e WHERE e.CommandType=N'SP_STATUPDATE_END' AND e.ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=s.ExtendedInfo.value(N'(/Parameters/RunLabel)[1]',N'nvarchar(100)'))
FROM dbo.CommandLog AS s WHERE s.CommandType=N'SP_STATUPDATE_START' ORDER BY s.ID DESC;
"@
    $plainRow = Get-LastRow $plainState
    $plainMessage = ($plain.Output | ForEach-Object { [string]$_ }) -join ' '
    $severity16Count = @($plain.SeverityClasses | Where-Object { [int]$_ -ge 16 }).Count
    $plainOk = $severity16Count -eq 1 -and
        $plainMessage -like '*failed statistic(s). StopReason=COMPLETED*' -and
        $plainRow -and [long]$plainRow.EndCount -eq 1
    Record 'TCC09-PLAIN_CALL_STILL_ERRORS_AFTER_END_ROW' $plainOk "exit=$($plain.ExitCode) severity_16_count=$severity16Count end_count=$(if($plainRow){$plainRow.EndCount}else{'?'}) error=$plainMessage"

$silentCatch = Invoke-Sql -Query @"
UPDATE [$db].dbo.GoodTarget SET Val=Val+1;
DECLARE @before bigint=ISNULL((SELECT MAX(ID) FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_START'),0),
        @caught nvarchar(2048)=N'', @caughtSeverity int=NULL, @label nvarchar(100)=NULL;
BEGIN TRY
    EXEC dbo.sp_StatUpdate @Databases=N'$db', @Tables=N'dbo.GoodTarget', @ModificationThreshold=1,
        @TimeLimit=0, @Execute=N'Y', @LogToTable=N'Y';
END TRY
BEGIN CATCH
    SELECT @caught=ERROR_MESSAGE(), @caughtSeverity=ERROR_SEVERITY();
END CATCH;
SELECT TOP(1) @label=ExtendedInfo.value(N'(/Parameters/RunLabel)[1]',N'nvarchar(100)')
FROM dbo.CommandLog WHERE ID>@before AND CommandType=N'SP_STATUPDATE_START' ORDER BY ID DESC;
SELECT Caught=@caught, CaughtSeverity=@caughtSeverity,
       EndCount=(SELECT COUNT_BIG(*) FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@label),
       Status=(SELECT TOP(1) JSON_VALUE(ExtendedInfo.value(N'(/Summary/JsonSummary)[1]',N'nvarchar(500)'),N'$.status') FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@label),
       Found=(SELECT TOP(1) ExtendedInfo.value(N'(/Summary/StatsFound)[1]',N'int') FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@label),
       Processed=(SELECT TOP(1) ExtendedInfo.value(N'(/Summary/StatsProcessed)[1]',N'int') FROM dbo.CommandLog WHERE CommandType=N'SP_STATUPDATE_END' AND ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=@label);
"@ -Timeout 180 -FireInfoMessageEventOnUserErrors $false
    $silentCatchRow = Get-LastRow $silentCatch
    $silentCatchOk = $silentCatchRow -and [int]$silentCatchRow.CaughtSeverity -eq 16 -and
        [string]$silentCatchRow.Caught -like '*completed with ERROR*StopReason=TIME_LIMIT*StatsFound=*StatsProcessed=*' -and
        [long]$silentCatchRow.EndCount -eq 1 -and [string]$silentCatchRow.Status -eq 'ERROR' -and [int]$silentCatchRow.Found -gt 0 -and [int]$silentCatchRow.Processed -eq 0
    Record 'TCC10-SILENT_NOOP_TRYCATCH_GETS_ONE_ERROR_AFTER_END' $silentCatchOk "caught_severity=$(if($silentCatchRow){$silentCatchRow.CaughtSeverity}else{'?'}) end_count=$(if($silentCatchRow){$silentCatchRow.EndCount}else{'?'}) status=$(if($silentCatchRow){$silentCatchRow.Status}else{'?'}) found=$(if($silentCatchRow){$silentCatchRow.Found}else{'?'}) processed=$(if($silentCatchRow){$silentCatchRow.Processed}else{'?'}) caught=$(if($silentCatchRow){$silentCatchRow.Caught}else{'?'}) query_exit=$($silentCatch.ExitCode) query_error=$(if(-not $silentCatchRow){$silentCatch.Output[0]}else{''})"

    $plainSilent = Invoke-Sql -Query @"
UPDATE [$db].dbo.GoodTarget SET Val=Val+1;
EXEC dbo.sp_StatUpdate @Databases=N'$db', @Tables=N'dbo.GoodTarget', @ModificationThreshold=1,
    @TimeLimit=0, @Execute=N'Y', @LogToTable=N'Y';
"@ -Timeout 180 -FireInfoMessageEventOnUserErrors $false
    $plainSilentState = Invoke-Sql -Query @"
SELECT TOP(1) EndCount=(SELECT COUNT_BIG(*) FROM dbo.CommandLog AS e WHERE e.CommandType=N'SP_STATUPDATE_END' AND e.ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=s.ExtendedInfo.value(N'(/Parameters/RunLabel)[1]',N'nvarchar(100)')),
       Status=(SELECT TOP(1) JSON_VALUE(e.ExtendedInfo.value(N'(/Summary/JsonSummary)[1]',N'nvarchar(500)'),N'$.status') FROM dbo.CommandLog AS e WHERE e.CommandType=N'SP_STATUPDATE_END' AND e.ExtendedInfo.value(N'(/Summary/RunLabel)[1]',N'nvarchar(100)')=s.ExtendedInfo.value(N'(/Parameters/RunLabel)[1]',N'nvarchar(100)'))
FROM dbo.CommandLog AS s WHERE s.CommandType=N'SP_STATUPDATE_START' ORDER BY s.ID DESC;
"@
    $plainSilentRow = Get-LastRow $plainSilentState
    $plainSilentMessage = ($plainSilent.Output | ForEach-Object { [string]$_ }) -join ' '
    $plainSilentSeverity16Count = @($plainSilent.SeverityClasses | Where-Object { [int]$_ -eq 16 }).Count
    $plainSilentOk = $plainSilent.ExitCode -eq 1 -and $plainSilentSeverity16Count -eq 1 -and
        $plainSilentMessage -like '*completed with ERROR*StopReason=TIME_LIMIT*StatsFound=*StatsProcessed=*' -and
        $plainSilentRow -and [long]$plainSilentRow.EndCount -eq 1 -and [string]$plainSilentRow.Status -eq 'ERROR'
    Record 'TCC11-PLAIN_SILENT_NOOP_GETS_ONE_ERROR_AFTER_END' $plainSilentOk "exit=$($plainSilent.ExitCode) severity_16_count=$plainSilentSeverity16Count end_count=$(if($plainSilentRow){$plainSilentRow.EndCount}else{'?'}) status=$(if($plainSilentRow){$plainSilentRow.Status}else{'?'}) error=$plainSilentMessage state_exit=$($plainSilentState.ExitCode) state_error=$(if(-not $plainSilentRow){$plainSilentState.Output[0]}else{''})"
} finally {
    $null = Invoke-Sql -Query "IF OBJECT_ID(N'dbo.QueueStatistic',N'U') IS NOT NULL BEGIN DECLARE @ownedQueueIds table(QueueID int PRIMARY KEY); INSERT INTO @ownedQueueIds SELECT DISTINCT QueueID FROM dbo.QueueStatistic WHERE DatabaseName IN (N'$db',N'$consecutiveDb'); DELETE FROM dbo.QueueStatistic WHERE DatabaseName IN (N'$db',N'$consecutiveDb'); IF OBJECT_ID(N'dbo.Queue',N'U') IS NOT NULL DELETE q FROM dbo.Queue AS q JOIN @ownedQueueIds AS owned ON owned.QueueID=q.QueueID; END; IF DB_ID(N'$db') IS NOT NULL BEGIN ALTER DATABASE [$db] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$db]; END; IF DB_ID(N'$consecutiveDb') IS NOT NULL BEGIN ALTER DATABASE [$consecutiveDb] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$consecutiveDb]; END;"
}

$failed = @($results | Where-Object Result -eq 'FAIL').Count
Write-Host "Test-TryCatchFailureCleanup: $($results.Count - $failed) passed, $failed failed"
if ($ResultsPath) {
    if ($results.Count -ne 11) { throw "Expected all 11 declared checks, got $($results.Count)." }
    $alive = Invoke-Sql -Query "SELECT CONVERT(nvarchar(64), SERVERPROPERTY(N'ProductVersion'));"
    $build = if ($alive.ExitCode -eq 0 -and $alive.DataSet.Tables.Count) { [string]$alive.DataSet.Tables[0].Rows[0][0] } else { 'unavailable' }
    $checks = @($results | ForEach-Object {
        $item = [ordered]@{ check=$_.Test; result=$_.Result; duration_ms=0 }
        if ($_.Result -eq 'FAIL') { $item.reason=$_.Detail }
        $item
    })
    $endedAt = Get-Date
    [void](Write-ReleaseRunList -Path $ResultsPath -Commit ((& git -C $repoRoot rev-parse HEAD).Trim()) `
        -SqlVersion $Version -SqlBuild $build -ServerAliveAtEnd ($alive.ExitCode -eq 0) `
        -Suite 'TryCatchFailureCleanup' -ExpectedCount 11 -Checks $checks -StartedAt $startedAt `
        -EndedAt $endedAt -DurationMs ([long](($endedAt - $startedAt).TotalMilliseconds)))
}
if ($failed -gt 0) { exit 1 } else { exit 0 }
