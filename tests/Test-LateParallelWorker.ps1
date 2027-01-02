[CmdletBinding()]
param(
    [string]$Server = '127.0.0.1',
    [int]$Port = 1432,
    [string]$Password = $(if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $env:SPSTATUPDATE_TEST_SQL_PASSWORD } else { '' }),
    [ValidateSet('2019','2022','2025')][string]$Version = '2022',
    [ValidateSet('State','LateStart')][string]$Scenario = 'State',
    [string]$ResultsPath = ''
)
$ErrorActionPreference = 'Stop'
if (-not $Password) { throw 'Release-gate SQL credentials are unavailable.' }
$script:RunStartedAt = Get-Date
$repoRoot = Split-Path -Parent $PSScriptRoot
$commit = (& git -C $repoRoot rev-parse HEAD).Trim()
$results = [System.Collections.ArrayList]::new()

function Invoke-Sql {
    param([string]$Query, [string]$Db = 'master', [int]$Timeout = 300)
    $connectionString = "Server=$Server,$Port;Database=$Db;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $connection = $null; $command = $null; $reader = $null
    try {
        $connection = [System.Data.SqlClient.SqlConnection]::new($connectionString)
        $connection.Open(); $command = $connection.CreateCommand()
        $command.CommandText = $Query; $command.CommandTimeout = $Timeout
        $data = [System.Data.DataSet]::new(); $reader = $command.ExecuteReader()
        do { $table = [System.Data.DataTable]::new(); $table.Load($reader); $null = $data.Tables.Add($table) } while (-not $reader.IsClosed)
        return @{ DataSet = $data; ExitCode = 0; Error = '' }
    } catch { return @{ DataSet = $null; ExitCode = 1; Error = $_.Exception.Message.Replace($Password, '***') } }
    finally { if ($reader) { $reader.Dispose() }; if ($command) { $command.Dispose() }; if ($connection) { $connection.Dispose() } }
}
function Install-Procedure {
    param([string]$Path, [string]$Database)
    $sql = [IO.File]::ReadAllText($Path)
    $batches = [regex]::Split($sql, '(?mi)^\s*GO\s*$') | Where-Object { $_.Trim().Length -gt 0 }
    $cs = "Server=$Server,$Port;Database=$Database;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $connection = [System.Data.SqlClient.SqlConnection]::new($cs)
    try {
        $connection.Open()
        foreach ($batch in $batches) {
            $command = $connection.CreateCommand(); $command.CommandText = $batch; $command.CommandTimeout = 300
            try { $command.ExecuteNonQuery() | Out-Null } finally { $command.Dispose() }
        }
    } finally { $connection.Dispose() }
}
function New-MaintenanceDatabase {
    param([string]$Name)
    $r=Invoke-Sql -Query "CREATE DATABASE [$Name];"
    if($r.ExitCode){throw "Could not create isolated maintenance database: $($r.Error)"}
    $schema=@"
CREATE TABLE dbo.CommandLog(ID int IDENTITY(1,1) NOT NULL PRIMARY KEY,DatabaseName nvarchar(128) NULL,SchemaName nvarchar(128) NULL,ObjectName nvarchar(128) NULL,ObjectType nvarchar(50) NULL,IndexName nvarchar(128) NULL,IndexType tinyint NULL,StatisticsName nvarchar(128) NULL,PartitionNumber int NULL,ExtendedInfo xml NULL,Command nvarchar(max) NULL,CommandType nvarchar(60) NULL,StartTime datetime2 NULL,EndTime datetime2 NULL,ErrorNumber int NULL,ErrorMessage nvarchar(max) NULL);
CREATE INDEX IX_CommandLog_CommandType ON dbo.CommandLog(CommandType) INCLUDE (StartTime,EndTime);
CREATE TABLE dbo.Queue(QueueID int NOT NULL IDENTITY(1,1) PRIMARY KEY,QueueType nvarchar(50) NOT NULL DEFAULT N'sp_StatUpdate',SchemaName sysname NOT NULL DEFAULT N'dbo',ObjectName sysname NOT NULL DEFAULT N'sp_StatUpdate',Parameters nvarchar(max) NULL,ParameterFingerprint int NULL,QueueStartTime datetime2(3) NULL,SessionID smallint NULL,RequestID int NULL,RequestStartTime datetime NULL);
"@
    $r=Invoke-Sql -Db $Name -Query $schema
    if($r.ExitCode){throw "Could not initialize isolated maintenance database: $($r.Error)"}
    Install-Procedure -Path (Join-Path $repoRoot 'sp_StatUpdate.sql') -Database $Name
}
function Remove-MaintenanceDatabase {
    param([string]$Name)
    $r=Invoke-Sql -Query "IF DB_ID(N'$Name') IS NOT NULL BEGIN ALTER DATABASE [$Name] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$Name]; END;"
    if($r.ExitCode){throw "Could not remove isolated maintenance database: $($r.Error)"}
}
function New-LiveClaimTargetDatabase {
    param([string]$Name)
    $r=Invoke-Sql -Query "CREATE DATABASE [$Name]; ALTER DATABASE [$Name] SET RECOVERY SIMPLE; ALTER DATABASE [$Name] SET AUTO_UPDATE_STATISTICS OFF;"
    if($r.ExitCode){throw "Could not create live-claim target database: $($r.Error)"}
    $r=Invoke-Sql -Db $Name -Timeout 600 -Query @"
CREATE TABLE dbo.Orders(a int NOT NULL,payload char(500) NOT NULL);
CREATE TABLE dbo.Customers(a int NOT NULL,payload char(500) NOT NULL);
;WITH n AS (SELECT TOP (1000000) rn=ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_objects AS x CROSS JOIN sys.all_objects AS y)
INSERT dbo.Orders(a,payload) SELECT CONVERT(int,rn),REPLICATE('x',500) FROM n;
;WITH n AS (SELECT TOP (1000000) rn=ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_objects AS x CROSS JOIN sys.all_objects AS y)
INSERT dbo.Customers(a,payload) SELECT CONVERT(int,rn),REPLICATE('x',500) FROM n;
CREATE INDEX ix_Orders_a ON dbo.Orders(a) INCLUDE(payload);
CREATE INDEX ix_Customers_a ON dbo.Customers(a) INCLUDE(payload);
UPDATE dbo.Orders SET a=a+10000000 WHERE a<=25000;
UPDATE dbo.Customers SET a=a+10000000 WHERE a<=25000;
"@
    if($r.ExitCode){throw "Could not build live-claim target tables: $($r.Error)"}
}
function Remove-LiveClaimTargetDatabase {
    param([string]$Name)
    $r=Invoke-Sql -Query "IF DB_ID(N'$Name') IS NOT NULL BEGIN ALTER DATABASE [$Name] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$Name]; END;"
    if($r.ExitCode){throw "Could not remove live-claim target database: $($r.Error)"}
}
function New-LongStatisticsTargetDatabase {
    param([string]$Name,[int]$RowCount=7000000)
    $r=Invoke-Sql -Query "CREATE DATABASE [$Name]; ALTER DATABASE [$Name] SET RECOVERY SIMPLE; ALTER DATABASE [$Name] SET AUTO_UPDATE_STATISTICS OFF; ALTER DATABASE [$Name] SET AUTO_CREATE_STATISTICS OFF;"
    if($r.ExitCode){throw "Could not create long-statistics target database: $($r.Error)"}
    $r=Invoke-Sql -Db $Name -Timeout 600 -Query @"
SET NOCOUNT ON;
CREATE TABLE dbo.Orders(a int NOT NULL,payload char(500) NOT NULL);
;WITH n AS (SELECT TOP ($RowCount) rn=ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) FROM sys.all_objects AS x CROSS JOIN sys.all_objects AS y CROSS JOIN sys.all_objects AS z)
INSERT INTO dbo.Orders WITH (TABLOCK) (a,payload) SELECT CONVERT(int,rn),REPLICATE('x',500) FROM n;
CREATE INDEX ix_Orders_a ON dbo.Orders(a) INCLUDE(payload);
SELECT stats_count=(SELECT COUNT(*) FROM sys.stats WHERE object_id=OBJECT_ID(N'dbo.Orders'));
"@
    if($r.ExitCode){throw "Could not build long-statistics target table: $($r.Error)"}
    if($r.DataSet.Tables.Count -ne 1 -or [int]$r.DataSet.Tables[0].Rows[0]['stats_count'] -ne 1){throw 'Long-statistics target must contain exactly one statistic.'}
}
function Invoke-Worker {
    param([string]$Database, [int]$TimeLimit = -1, [int]$BatchLimit = 0, [string]$Preset = 'DEFAULT', [string]$Tables = '', [switch]$KeepConnection, [switch]$FireInfoMessageOnUserErrors, [switch]$DebugMode, [ValidateSet('Y','N')][string]$Parallel = 'Y', [ValidateSet('Y','N')][string]$Execute = 'Y', [ValidateSet('Y','N')][string]$FailFast = 'N', [string]$MopUpPass = '', [string]$MaintenanceDatabase=$maintenanceName)
    $cs = "Server=$Server,$Port;Database=$MaintenanceDatabase;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $connection = [System.Data.SqlClient.SqlConnection]::new($cs); $command = $null; $reader = $null
    $messages=[System.Collections.Generic.List[string]]::new()
    $handler=[System.Data.SqlClient.SqlInfoMessageEventHandler]{param($sender,$eventArgs) foreach($err in $eventArgs.Errors){[void]$messages.Add([string]$err.Message)}}
    $connection.add_InfoMessage($handler)
    try {
        $connection.FireInfoMessageEventOnUserErrors = [bool]$FireInfoMessageOnUserErrors
        $connection.Open(); $command = $connection.CreateCommand(); $command.CommandTimeout = 300
        $timeArgument = if ($TimeLimit -lt 0) { 'NULL' } else { [string]$TimeLimit }
        $batchArgument = if ($BatchLimit -gt 0) { [string]$BatchLimit } else { 'NULL' }
        $tablesArgument = if ($Tables) { "N'$Tables'" } else { 'NULL' }
        $failFastArgument = if ($FailFast -eq 'Y') { '1' } else { '0' }
        $debugArgument = if ($DebugMode) { '1' } else { '0' }
        $mopUpArgument = if ($MopUpPass) { ", @MopUpPass = N'$MopUpPass'" } else { '' }
        $command.CommandText = @"
DECLARE @procedure_return_code int;
DECLARE @warnings_codes nvarchar(max);
DECLARE @warnings_text nvarchar(max);
DECLARE @stats_found_out int, @stats_processed_out int, @stats_succeeded_out int,
        @stats_failed_out int, @stats_remaining_out int;
EXEC @procedure_return_code = dbo.sp_StatUpdate
    @Preset = N'$Preset', @Databases = N'$Database', @Tables = $tablesArgument,
    @StatsInParallel = N'$Parallel', @Execute = N'$Execute', @FailFast = $failFastArgument, @Debug = $debugArgument, @SortOrder = N'QUERY_STORE',
    @QueryStore = N'OFF', @ModificationThreshold = 1, @StatisticsSample = 1,
    @TimeLimit = $timeArgument, @BatchLimit = $batchArgument$mopUpArgument,
    @WarningsOut = @warnings_text OUTPUT, @WarningsCodesOut = @warnings_codes OUTPUT,
    @StatsFoundOut = @stats_found_out OUTPUT, @StatsProcessedOut = @stats_processed_out OUTPUT,
    @StatsSucceededOut = @stats_succeeded_out OUTPUT, @StatsFailedOut = @stats_failed_out OUTPUT,
    @StatsRemainingOut = @stats_remaining_out OUTPUT;
SELECT ProcedureReturnCode = @procedure_return_code, Warnings = @warnings_text, WarningsCodes = @warnings_codes,
       StatsFoundOut = @stats_found_out, StatsProcessedOut = @stats_processed_out,
       StatsSucceededOut = @stats_succeeded_out, StatsFailedOut = @stats_failed_out,
       StatsRemainingOut = @stats_remaining_out;
"@
        $data = [System.Data.DataSet]::new(); $reader = $command.ExecuteReader()
        do { $table = [System.Data.DataTable]::new(); $table.Load($reader); $null = $data.Tables.Add($table) } while (-not $reader.IsClosed)
        $row = $null
        $returnCode = $null
        $warningsCodes = $null
        $warningsText = ''
        $outputValues = $null
        $candidateRows = [System.Collections.Generic.List[string]]::new()
        foreach ($table in $data.Tables) {
            if ($table.Columns.Contains('Status') -and $table.Rows.Count) { $row = $table.Rows[0] }
            if ($table.Columns.Contains('table_path') -and $table.Columns.Contains('stat_name')) {
                foreach ($candidate in $table.Rows) { [void]$candidateRows.Add("$($candidate['table_path']).$($candidate['stat_name'])") }
            }
            if ($table.Columns.Contains('ProcedureReturnCode') -and $table.Rows.Count) {
                $returnCode = [int]$table.Rows[0]['ProcedureReturnCode']
                $outputValues = [ordered]@{}
                foreach ($name in @('StatsFoundOut','StatsProcessedOut','StatsSucceededOut','StatsFailedOut','StatsRemainingOut')) {
                    if ($table.Columns.Contains($name)) { $value=$table.Rows[0][$name]; $outputValues[$name]=if($value -eq [DBNull]::Value){$null}else{[int]$value} }
                }
                if ($table.Columns.Contains('WarningsCodes') -and $table.Rows[0]['WarningsCodes'] -ne [DBNull]::Value) {
                    $warningsCodes = [string]$table.Rows[0]['WarningsCodes']
                }
            }
            if ($table.Columns.Contains('Warnings') -and $table.Rows.Count -and $table.Rows[0]['Warnings'] -ne [DBNull]::Value) {
                $warningsText = [string]$table.Rows[0]['Warnings']
            }
        }
        if (-not $row) { throw 'The procedure did not return its summary row.' }
        if ($null -eq $returnCode) { throw 'The procedure return code was not captured.' }
        $summary = [ordered]@{}
        foreach ($name in @('Status','StatusMessage','StopReason','StatsFound','StatsProcessed','StatsSucceeded','StatsFailed','StatsSkipped','StatsRemaining')) {
            if ($row.Table.Columns.Contains($name)) { $value=$row[$name]; $summary[$name]=if ($value -eq [DBNull]::Value) { $null } else { $value } }
        }
        $summary['Warnings'] = $warningsText
        $summary['WarningsCodes'] = $warningsCodes
        return [PSCustomObject]@{ Summary=$summary; Output=$outputValues; ReturnCode=$returnCode; Messages=@($messages.ToArray()); Candidates=@($candidateRows.ToArray()); SessionId=[int]$connection.ServerProcessId; Connection=if($KeepConnection){$connection}else{$null} }
    } finally { if ($reader) { $reader.Dispose() }; if ($command) { $command.Dispose() }; if (-not $KeepConnection) { $connection.Dispose() } }
}
function Start-WorkerAsync {
    param([string]$Database,[string]$Tables='',[string]$MaintenanceDatabase=$maintenanceName,[int]$LockTimeout=-1,[int]$StatisticsSample=1)
    $cs = "Server=$Server,$Port;Database=$MaintenanceDatabase;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $connection=[System.Data.SqlClient.SqlConnection]::new($cs)
    $connection.FireInfoMessageEventOnUserErrors = $true
    $command=$null
    try {
        $connection.Open()
        $spidCommand=$connection.CreateCommand();$spidCommand.CommandText='SELECT @@SPID;';$sessionId=[int]$spidCommand.ExecuteScalar();$spidCommand.Dispose()
        $command=$connection.CreateCommand();$command.CommandTimeout=300
        $tablesArgument=if($Tables){"@Tables = N'$Tables',"}else{''}
        $lockTimeoutArgument=if($LockTimeout -ge 0){"@LockTimeout = $LockTimeout,"}else{''}
        $command.CommandText=@"
DECLARE @procedure_return_code int;
DECLARE @warnings_codes nvarchar(max);
DECLARE @warnings_text nvarchar(max);
EXEC @procedure_return_code = dbo.sp_StatUpdate
    @Preset = N'DEFAULT', @Databases = N'$Database', $tablesArgument$lockTimeoutArgument@StatsInParallel = N'Y', @SortOrder = N'QUERY_STORE',
    @QueryStore = N'OFF', @ModificationThreshold = 1, @StatisticsSample = $StatisticsSample, @WarningsOut = @warnings_text OUTPUT, @WarningsCodesOut = @warnings_codes OUTPUT;
SELECT ProcedureReturnCode = @procedure_return_code, Warnings = @warnings_text, WarningsCodes = @warnings_codes;
"@
        $async=$command.BeginExecuteReader()
        return [PSCustomObject]@{Connection=$connection;Command=$command;Async=$async;SessionId=$sessionId}
    } catch {
        if($command){$command.Dispose()};$connection.Dispose()
        throw $_.Exception.Message.Replace($Password,'***')
    }
}
function Complete-WorkerAsync {
    param($Worker)
    $reader=$null
    try {
        $reader=$Worker.Command.EndExecuteReader($Worker.Async)
        $data=[System.Data.DataSet]::new()
        do{$table=[System.Data.DataTable]::new();$table.Load($reader);$null=$data.Tables.Add($table)}while(-not $reader.IsClosed)
        $summaryRow=$null;$returnCode=$null;$warningsCodes=$null;$warningsText=''
        foreach($table in $data.Tables){
            if($table.Columns.Contains('Status') -and $table.Rows.Count){$summaryRow=$table.Rows[0]}
            if($table.Columns.Contains('ProcedureReturnCode') -and $table.Rows.Count){$returnCode=[int]$table.Rows[0]['ProcedureReturnCode'];if($table.Columns.Contains('WarningsCodes') -and $table.Rows[0]['WarningsCodes'] -ne [DBNull]::Value){$warningsCodes=[string]$table.Rows[0]['WarningsCodes']}}
            if($table.Columns.Contains('Warnings') -and $table.Rows.Count -and $table.Rows[0]['Warnings'] -ne [DBNull]::Value){$warningsText=[string]$table.Rows[0]['Warnings']}
        }
        if(-not $summaryRow -or $null -eq $returnCode){throw 'Async lookup worker did not return its summary and return code.'}
        $summary=[ordered]@{}
        foreach($name in @('Status','StatusMessage','StopReason','StatsProcessed','StatsSucceeded','StatsFailed','StatsSkipped','StatsRemaining')){if($summaryRow.Table.Columns.Contains($name)){$value=$summaryRow[$name];$summary[$name]=if($value -eq [DBNull]::Value){$null}else{$value}}}
        $summary['Warnings']=$warningsText
        $summary['WarningsCodes']=$warningsCodes
        return [PSCustomObject]@{Summary=$summary;ReturnCode=$returnCode}
    } finally {
        if($reader){$reader.Dispose()}
        if($Worker.Command){$Worker.Command.Dispose()}
        if($Worker.Connection){$Worker.Connection.Dispose()}
    }
}
function Get-QueueClaimSnapshot {
    param($Row)
    $state=[ordered]@{}
    foreach($name in @('TableStartTime','SessionID','RequestID','RequestStartTime','ClaimLoginTime','LastStatCompletedAt','TableEndTime','StatsUpdated','StatsFailed','StatsSkipped')){
        $value=$Row[$name]
        $state[$name]=if($value -eq [DBNull]::Value){'<NULL>'}elseif($value -is [datetime]){$value.ToString('O')}else{[string]$value}
    }
    return $state
}
function Set-StatsStale {
    param([string]$Database)
    $changed = Invoke-Sql -Db $Database -Query @"
UPDATE TOP (10000) dbo.Orders SET a=a+1,b=b+1,c=c+1,d=d+1,e=e+1;
UPDATE TOP (10000) dbo.Customers SET a=a+1,b=b+1,c=c+1,d=d+1;
UPDATE TOP (10000) dbo.OrderArchive SET a=a+1,b=b+1,c=c+1;
"@
    if ($changed.ExitCode) { throw "Could not stale target statistics: $($changed.Error)" }
    $check = Invoke-Sql -Db $Database -Query @"
SELECT stale_stats=COUNT(*) FROM sys.stats AS s CROSS APPLY sys.dm_db_stats_properties(s.object_id,s.stats_id) AS p
WHERE p.modification_counter >= 500 AND (
 (OBJECT_NAME(s.object_id)=N'Orders' AND s.name IN (N'ix_Orders_a',N'ix_Orders_b',N'st_Orders_c',N'st_Orders_d',N'st_Orders_e')) OR
 (OBJECT_NAME(s.object_id)=N'Customers' AND s.name IN (N'ix_Customers_a',N'ix_Customers_b',N'st_Customers_c',N'st_Customers_d')) OR
 (OBJECT_NAME(s.object_id)=N'OrderArchive' AND s.name IN (N'ix_OrderArchive_a',N'st_OrderArchive_b',N'st_OrderArchive_c')));
"@
    if ($check.ExitCode -or [int]$check.DataSet.Tables[0].Rows[0]['stale_stats'] -ne 12) { throw 'Expected all 12 target statistics to be stale.' }
}
function Get-Mark {
    param([string]$MaintenanceDatabase=$maintenanceName)
    $r=Invoke-Sql -Db $MaintenanceDatabase -Query 'SELECT max_id=ISNULL(MAX(ID),0) FROM dbo.CommandLog;'
    if ($r.ExitCode) { throw "Could not mark CommandLog: $($r.Error)" }; return [long]$r.DataSet.Tables[0].Rows[0]['max_id']
}
function Get-EndJsonStatus {
    param([long]$AfterId)
    $r=Invoke-Sql -Db $maintenanceName -Query "SELECT json_summary=ExtendedInfo.value('(/Summary/JsonSummary/text())[1]','nvarchar(500)') FROM dbo.CommandLog WHERE ID>$AfterId AND CommandType=N'SP_STATUPDATE_END' ORDER BY ID;"
    if($r.ExitCode -or $r.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not read the run JSON summary.'}
    return [string](ConvertFrom-Json ([string]$r.DataSet.Tables[0].Rows[0]['json_summary'])).status
}
function Get-RemainingCommandLog {
    param([long]$AfterId)
    $summary=Invoke-Sql -Db $maintenanceName -Query @"
SELECT
    TotalRemaining=ExtendedInfo.value('(/ExtendedInfo/TotalRemaining/text())[1]','int'),
    Kind=ExtendedInfo.value('(/ExtendedInfo/Kind/text())[1]','nvarchar(10)'),
    Listed=ExtendedInfo.value('(/ExtendedInfo/Listed/text())[1]','int'),
    Truncated=ExtendedInfo.value('(/ExtendedInfo/Truncated/text())[1]','bit')
FROM dbo.CommandLog
WHERE ID>$AfterId AND CommandType=N'SP_STATUPDATE_REMAINING'
ORDER BY ID;
"@
    if($summary.ExitCode){throw "Could not read SP_STATUPDATE_REMAINING summary: $($summary.Error)"}
    $items=Invoke-Sql -Db $maintenanceName -Query @"
WITH remaining_log AS
(
    SELECT TOP(1) ExtendedInfo
    FROM dbo.CommandLog
    WHERE ID>$AfterId AND CommandType=N'SP_STATUPDATE_REMAINING'
    ORDER BY ID DESC
)
SELECT
    Db=item.node.value('(Db/text())[1]','nvarchar(128)'),
    Sch=item.node.value('(Sch/text())[1]','nvarchar(128)'),
    Tbl=item.node.value('(Tbl/text())[1]','nvarchar(128)'),
    Stat=item.node.value('(Stat/text())[1]','nvarchar(128)'),
    StatsCount=item.node.value('(StatsCount/text())[1]','int')
FROM remaining_log
CROSS APPLY ExtendedInfo.nodes('/ExtendedInfo/Remaining/R') AS item(node);
"@
    if($items.ExitCode){throw "Could not read SP_STATUPDATE_REMAINING items: $($items.Error)"}
    return @{ Summary=@($summary.DataSet.Tables[0].Rows); Items=@($items.DataSet.Tables[0].Rows) }
}
function Get-EndSummary {
    param([long]$AfterId,[string]$MaintenanceDatabase=$maintenanceName)
    $r=Invoke-Sql -Db $MaintenanceDatabase -Query @"
SELECT
    EndRows=COUNT_BIG(*),
    StatsFound=MAX(ExtendedInfo.value('(/Summary/StatsFound/text())[1]','int')),
    StatsProcessed=MAX(ExtendedInfo.value('(/Summary/StatsProcessed/text())[1]','int')),
    StatsSucceeded=MAX(ExtendedInfo.value('(/Summary/StatsSucceeded/text())[1]','int')),
    StatsFailed=MAX(ExtendedInfo.value('(/Summary/StatsFailed/text())[1]','int')),
    StatsToctou=MAX(ExtendedInfo.value('(/Summary/StatsToctou/text())[1]','int')),
    StatsSkipped=MAX(ExtendedInfo.value('(/Summary/StatsSkipped/text())[1]','int')),
    StatsRemaining=MAX(ExtendedInfo.value('(/Summary/StatsRemaining/text())[1]','int'))
FROM dbo.CommandLog
WHERE ID>$AfterId AND CommandType=N'SP_STATUPDATE_END';
"@
    if($r.ExitCode){throw "Could not read the SP_STATUPDATE_END summary: $($r.Error)"}
    return $r.DataSet.Tables[0].Rows[0]
}
function Get-Counts {
    param([string]$Database,[long]$AfterId,[string]$MaintenanceDatabase=$maintenanceName)
    $r=Invoke-Sql -Db $MaintenanceDatabase -Query @"
WITH e AS (SELECT ObjectName,StatisticsName FROM (VALUES
(N'Orders',N'ix_Orders_a'),(N'Orders',N'ix_Orders_b'),(N'Orders',N'st_Orders_c'),(N'Orders',N'st_Orders_d'),(N'Orders',N'st_Orders_e'),
(N'Customers',N'ix_Customers_a'),(N'Customers',N'ix_Customers_b'),(N'Customers',N'st_Customers_c'),(N'Customers',N'st_Customers_d'),
(N'OrderArchive',N'ix_OrderArchive_a'),(N'OrderArchive',N'st_OrderArchive_b'),(N'OrderArchive',N'st_OrderArchive_c')) v(ObjectName,StatisticsName))
SELECT e.ObjectName,e.StatisticsName,update_count=COUNT(c.ID) FROM e LEFT JOIN dbo.CommandLog c
ON c.ObjectName=e.ObjectName AND c.StatisticsName=e.StatisticsName AND c.ID>$AfterId
AND c.CommandType=N'UPDATE_STATISTICS' AND c.DatabaseName=N'$Database'
GROUP BY e.ObjectName,e.StatisticsName ORDER BY e.ObjectName,e.StatisticsName;
"@
    if ($r.ExitCode) { throw "Could not count statistic updates: $($r.Error)" }; return @($r.DataSet.Tables[0].Rows)
}
function Get-WorkerEvidence {
    param($Worker, [int]$UpdateCount)
    return [ordered]@{
        status = $Worker.Summary.Status
        status_message = $Worker.Summary.StatusMessage
        stop_reason = $Worker.Summary.StopReason
        return_code = $Worker.ReturnCode
        stats_found = $Worker.Summary.StatsFound
        stats_processed = $Worker.Summary.StatsProcessed
        stats_remaining = $Worker.Summary.StatsRemaining
        warnings_codes = $Worker.Summary.WarningsCodes
        updates = $UpdateCount
    }
}
function Reset-QueueClaims {
    param([int]$QueueId,[int]$ExpectedRows=3,[string]$MaintenanceDatabase=$maintenanceName)
    $r=Invoke-Sql -Db $MaintenanceDatabase -Query @"
UPDATE dbo.QueueStatistic
SET TableStartTime=NULL,TableEndTime=NULL,SessionID=NULL,RequestID=NULL,RequestStartTime=NULL,
    ClaimLoginTime=NULL,LastStatCompletedAt=NULL,StatsUpdated=0,StatsFailed=0,StatsSkipped=0
WHERE QueueID=$QueueId;
SELECT changed=@@ROWCOUNT;
"@
    if($r.ExitCode -or [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['changed'] -ne $ExpectedRows){throw "Could not reset all $ExpectedRows queue claims for a worker-state case."}
}
function Set-DeadQueueOwner {
    param([int]$QueueId,[int]$ExpectedRows=3,[string]$MaintenanceDatabase=$maintenanceName)
    $r=Invoke-Sql -Db $MaintenanceDatabase -Query @"
SET NOCOUNT ON;
DECLARE @dead_session_id smallint;
SELECT TOP (1) @dead_session_id = candidate.session_id
FROM (VALUES (CONVERT(smallint,32000)),(CONVERT(smallint,32001)),(CONVERT(smallint,32002))) AS candidate(session_id)
WHERE NOT EXISTS (SELECT 1 FROM sys.dm_exec_sessions AS s WHERE s.session_id=candidate.session_id)
ORDER BY candidate.session_id;
IF @dead_session_id IS NULL THROW 51000,'Could not select an unused session id for the killed-worker fixture.',1;
UPDATE dbo.Queue
SET QueueStartTime=DATEADD(MINUTE,-1,SYSDATETIME()),SessionID=@dead_session_id,RequestID=1,
    RequestStartTime=DATEADD(MINUTE,-1,CONVERT(datetime,SYSDATETIME()))
WHERE QueueID=$QueueId;
UPDATE dbo.QueueStatistic
SET TableStartTime=DATEADD(MINUTE,-1,CONVERT(datetime2(7),SYSDATETIME())),TableEndTime=NULL,
    SessionID=@dead_session_id,RequestID=1,RequestStartTime=DATEADD(MINUTE,-1,CONVERT(datetime,SYSDATETIME())),
    ClaimLoginTime=DATEADD(HOUR,-1,CONVERT(datetime,SYSDATETIME())),LastStatCompletedAt=NULL,
    StatsUpdated=0,StatsFailed=0,StatsSkipped=0
WHERE QueueID=$QueueId;
SELECT dead_session_id=CONVERT(int,@dead_session_id),queue_rows=COUNT(*)
FROM dbo.QueueStatistic WHERE QueueID=$QueueId;
"@
    if($r.ExitCode -or $r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows.Count -ne 1 -or [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['queue_rows'] -ne $ExpectedRows){throw "Could not create $ExpectedRows unfinished rows owned by a gone session."}
    return [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['dead_session_id']
}
function Ensure-CompletedQueue {
    param([string]$Database,[int]$QueueId)
    $state=Invoke-Sql -Db $maintenanceName -Query "SELECT total=COUNT(*) FROM dbo.QueueStatistic WHERE QueueID=$QueueId;"
    if($state.ExitCode){throw 'Could not check whether the queue needs reseeding.'}
    if([int]$state.DataSet.Tables[0].Rows[0]['total'] -eq 3){return $QueueId}
    Set-StatsStale $Database
    $mark=Get-Mark
    $seed=Invoke-Worker $Database
    $counts=Get-Counts $Database $mark
    if([string]$seed.Summary.Status -ne 'SUCCESS' -or $seed.ReturnCode -ne 0 -or @($counts|Where-Object{[int]$_.update_count -ne 1}).Count -ne 0 -or $counts.Count -ne 12){throw 'Could not reseed and complete the three-table queue.'}
    $q=Invoke-Sql -Db $maintenanceName -Query "SELECT TOP(1) QueueID FROM dbo.Queue WHERE Parameters LIKE N'%$Database%' ORDER BY QueueID DESC;"
    if($q.ExitCode -or $q.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the reseeded queue.'}
    $newQueueId=[int]$q.DataSet.Tables[0].Rows[0]['QueueID']
    $state=Invoke-Sql -Db $maintenanceName -Query "SELECT total=COUNT(*),ended=SUM(CASE WHEN TableEndTime IS NOT NULL THEN 1 ELSE 0 END) FROM dbo.QueueStatistic WHERE QueueID=$newQueueId;"
    if($state.ExitCode -or [int]$state.DataSet.Tables[0].Rows[0]['total'] -ne 3 -or [int]$state.DataSet.Tables[0].Rows[0]['ended'] -ne 3){throw 'The reseeded queue did not finish with three completed table rows.'}
    return $newQueueId
}
function Start-QueueHolder {
    param([int]$QueueId,[ValidateSet('Running','Idle','Busy')][string]$Mode,[int]$TableCount=3,[string]$TargetObjectName='',[string]$RunningTail="WAITFOR DELAY '00:00:30';",[string]$MaintenanceDatabase=$maintenanceName)
    $lastAmbiguousRequest = ''
    for($attempt=1;$attempt -le 5;$attempt++) {
    $connection=$null;$holder=$null;$claim=$null;$wait=$null
    try {
        $cs="Server=$Server,$Port;Database=$MaintenanceDatabase;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
        $connection=[System.Data.SqlClient.SqlConnection]::new($cs);$connection.Open()
        $spidCommand=$connection.CreateCommand();$spidCommand.CommandText='SELECT @@SPID;';$spid=[int]$spidCommand.ExecuteScalar();$spidCommand.Dispose()
        $holder=[pscustomobject]@{Connection=$connection;ClaimCommand=$null;WaitCommand=$null;Async=$null;SessionId=$spid;Mode=$Mode;SetupAttempt=$attempt;ExactActiveRequests=$null}
        $claim=$connection.CreateCommand();$holder.ClaimCommand=$claim
        $claim.CommandText=@"
SET NOCOUNT ON;
DECLARE @request_id int=(SELECT request_id FROM sys.dm_exec_requests WHERE session_id=@@SPID);
DECLARE @request_start datetime=(SELECT start_time FROM sys.dm_exec_requests WHERE session_id=@@SPID);
DECLARE @login_time datetime=(SELECT login_time FROM sys.dm_exec_sessions WHERE session_id=@@SPID);
;WITH holder_tables AS
(
    SELECT TOP ($TableCount) *
    FROM dbo.QueueStatistic
    WHERE QueueID=$QueueId AND TableEndTime IS NULL
    AND (N'$TargetObjectName'=N'' OR ObjectName=N'$TargetObjectName')
    ORDER BY ObjectName
)
UPDATE holder_tables
SET TableStartTime=SYSDATETIME(),SessionID=@@SPID,RequestID=@request_id,RequestStartTime=@request_start,
    ClaimLoginTime=@login_time,LastStatCompletedAt=SYSDATETIME()
;
IF @@ROWCOUNT<>$TableCount THROW 51000,'Holder claimed an unexpected number of unfinished tables.',1;
"@
        if($Mode -eq 'Running') {
            $claim.CommandText += "`n$RunningTail"
            $holder.Async=$claim.BeginExecuteNonQuery()
        } else {
            $claim.ExecuteNonQuery()|Out-Null;$claim.Dispose();$claim=$null;$holder.ClaimCommand=$null
            if($Mode -eq 'Busy') {
                # Request start times are stored as datetime. Separate the later request from the claim tick.
                Start-Sleep -Milliseconds 50
                $wait=$connection.CreateCommand();$wait.CommandText="WAITFOR DELAY '00:00:30';";$holder.WaitCommand=$wait
                $holder.Async=$wait.BeginExecuteNonQuery()
            }
        }
        $deadline=(Get-Date).AddSeconds(10);$state=$null
        do {
            $r=Invoke-Sql -Db $MaintenanceDatabase -Query @"
SELECT current_database=DB_NAME(),rows_for_queue=COUNT(*),target_rows=SUM(CASE WHEN ObjectName=N'$TargetObjectName' OR N'$TargetObjectName'=N'' THEN 1 ELSE 0 END),
    target_unfinished=SUM(CASE WHEN (ObjectName=N'$TargetObjectName' OR N'$TargetObjectName'=N'') AND TableEndTime IS NULL THEN 1 ELSE 0 END),
    claimed=SUM(CASE WHEN TableEndTime IS NULL AND SessionID=$spid THEN 1 ELSE 0 END),
    exact_active=COUNT(CASE WHEN TableEndTime IS NULL AND SessionID=$spid THEN exact_request.session_id END),
    active_request=COUNT(CASE WHEN TableEndTime IS NULL AND SessionID=$spid THEN any_request.session_id END)
FROM dbo.QueueStatistic AS qs
OUTER APPLY (SELECT TOP(1) r.session_id FROM sys.dm_exec_requests AS r WHERE r.session_id=qs.SessionID AND r.request_id=qs.RequestID AND r.start_time=qs.RequestStartTime AND r.start_time<=qs.TableStartTime) AS exact_request
OUTER APPLY (SELECT TOP(1) r.session_id FROM sys.dm_exec_requests AS r WHERE r.session_id=qs.SessionID) AS any_request
WHERE qs.QueueID=$QueueId;
"@
            if($r.ExitCode){throw "Could not verify holder claims: $($r.Error)"}
            $state=$r.DataSet.Tables[0].Rows[0]
            $modeReady = switch($Mode) {
                'Running' { [int]$state.exact_active -eq $TableCount }
                'Idle' { [int]$state.active_request -eq 0 }
                'Busy' { [int]$state.active_request -eq $TableCount }
            }
            if([int]$state.claimed -eq $TableCount -and $modeReady) {
                if($Mode -eq 'Running' -or [int]$state.exact_active -eq 0){break}
                $lastAmbiguousRequest="attempt $attempt still matched the claim's exact request"
                break
            }
            if($Mode -eq 'Running' -and $holder.Async -and $holder.Async.IsCompleted) {
                try { $null=$holder.ClaimCommand.EndExecuteNonQuery($holder.Async) }
                catch { throw "SETUP_FAILURE: running holder batch failed: $($_.Exception.Message.Replace($Password,'***'))" }
                $holder.Async=$null
            }
            Start-Sleep -Milliseconds 200
        } while((Get-Date) -lt $deadline)
        if($lastAmbiguousRequest -match "^attempt $attempt ") {
            Stop-QueueHolder $holder
            $holder=$null
            continue
        }
        if([int]$state.claimed -ne $TableCount){$observed=[ordered]@{database=$state.current_database;rows_for_queue=$state.rows_for_queue;target_rows=$state.target_rows;target_unfinished=$state.target_unfinished;claimed=$state.claimed;exact_active=$state.exact_active;active_request=$state.active_request};throw "Holder did not claim all requested tables (mode=$Mode, queue=$QueueId, target=$TargetObjectName, observed=$($observed|ConvertTo-Json -Compress))."}
        if($Mode -eq 'Running' -and [int]$state.exact_active -ne $TableCount){
            $lastAmbiguousRequest="attempt $attempt claimed $($state.claimed)/$TableCount tables, but only $($state.exact_active) exact requests were active ($($state.active_request) active requests total)"
            Stop-QueueHolder $holder
            $holder=$null
            continue
        }
        if($Mode -eq 'Idle' -and [int]$state.active_request -ne 0){throw 'Idle holder unexpectedly has an active request.'}
        if($Mode -eq 'Busy' -and [int]$state.active_request -ne $TableCount){throw 'Busy holder does not have an active request.'}
        $holder.ExactActiveRequests=[int]$state.exact_active
        return $holder
    } catch {
        if($holder){Stop-QueueHolder $holder}
        elseif($connection){if($wait){$wait.Dispose()};if($claim){$claim.Dispose()};$connection.Dispose()}
        throw
    }
    }
    throw "SETUP_FAILURE: could not build an unambiguous $Mode holder after five attempts; $lastAmbiguousRequest."
}
function Stop-QueueHolder {
    param($Holder)
    if(-not $Holder){return}
    if($Holder.Async -and $Holder.WaitCommand) { try{$Holder.WaitCommand.Cancel()}catch{} }
    elseif($Holder.Async -and $Holder.ClaimCommand) { try{$Holder.ClaimCommand.Cancel()}catch{} }
    if($Holder.Async) {
        try {
            if($Holder.WaitCommand){$null=$Holder.WaitCommand.EndExecuteNonQuery($Holder.Async)}
            elseif($Holder.ClaimCommand){$null=$Holder.ClaimCommand.EndExecuteNonQuery($Holder.Async)}
        } catch { }
    }
    if($Holder.WaitCommand){$Holder.WaitCommand.Dispose()}
    if($Holder.ClaimCommand){$Holder.ClaimCommand.Dispose()}
    if($Holder.Connection){$Holder.Connection.Dispose()}
}
function Start-OrdersOnlyQueue {
    param([string]$Database,[string]$MaintenanceDatabase=$maintenanceName,[switch]$AlreadyStale)
    if(-not $AlreadyStale){Set-StatsStale $Database}
    $seed=Invoke-Worker $Database -Tables 'dbo.Orders' -MaintenanceDatabase $MaintenanceDatabase
    if([string]$seed.Summary.Status -ne 'SUCCESS' -or $seed.ReturnCode -ne 0){throw 'Could not seed the Orders-only queue.'}
    $q=Invoke-Sql -Db $MaintenanceDatabase -Query "SELECT TOP(1) QueueID FROM dbo.Queue WHERE Parameters LIKE N'%dbo.Orders%' ORDER BY QueueID DESC;"
    if($q.ExitCode -or $q.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the Orders-only queue.'}
    $queueId=[int]$q.DataSet.Tables[0].Rows[0]['QueueID']
    $rows=Invoke-Sql -Db $MaintenanceDatabase -Query "SELECT total=COUNT(*),orders=SUM(CASE WHEN ObjectName=N'Orders' THEN 1 ELSE 0 END),stats=SUM(CASE WHEN ObjectName=N'Orders' THEN StatsCount ELSE 0 END) FROM dbo.QueueStatistic WHERE QueueID=$queueId;"
    if($rows.ExitCode -or [int]$rows.DataSet.Tables[0].Rows[0]['total'] -ne 1 -or [int]$rows.DataSet.Tables[0].Rows[0]['orders'] -ne 1 -or [int]$rows.DataSet.Tables[0].Rows[0]['stats'] -lt 1){throw 'The filtered queue did not contain stale Orders statistics.'}
    return $queueId
}
function Get-ActiveStatement {
    param([int]$SessionId,[string]$MaintenanceDatabase=$maintenanceName)
    $r=Invoke-Sql -Db $MaintenanceDatabase -Query @"
SELECT TOP(1) command=r.command,request_id=r.request_id,request_start_time=r.start_time,
    statement_start_offset=r.statement_start_offset,statement_end_offset=r.statement_end_offset,
    wait_type=r.wait_type,blocking_session_id=r.blocking_session_id,
    statement_text=CASE WHEN r.statement_start_offset<0 THEN t.text ELSE
        SUBSTRING(t.text,(r.statement_start_offset/2)+1,
        ((CASE WHEN r.statement_end_offset=-1 THEN DATALENGTH(t.text) ELSE r.statement_end_offset END-r.statement_start_offset)/2)+1) END
FROM sys.dm_exec_requests AS r
OUTER APPLY sys.dm_exec_sql_text(r.sql_handle) AS t
WHERE r.session_id=$SessionId;
"@
    if($r.ExitCode){return @{query_error=$r.Error}}
    if($r.DataSet.Tables[0].Rows.Count -ne 1){return @{query_error='request row not visible'}}
    return $r.DataSet.Tables[0].Rows[0]
}
function Invoke-ExactTableClaimCase {
    param([string]$UpdatingTable,[bool]$ExpectPreserved)
    $caseMaintenanceName='LiveClaimHarness_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $caseDatabaseName='LiveClaimTarget_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $caseMaintenanceCreated=$false
    $caseDatabaseCreated=$false
    $blocker=$null;$transaction=$null;$holder=$null;$worker=$null;$workerResult=$null
    $holderSessionId=$null;$queueId=$null
    try {
        New-MaintenanceDatabase -Name $caseMaintenanceName
        $caseMaintenanceCreated=$true
        $caseDatabaseCreated=$true
        New-LiveClaimTargetDatabase -Name $caseDatabaseName
        $queueId=Start-OrdersOnlyQueue -Database $caseDatabaseName -MaintenanceDatabase $caseMaintenanceName -AlreadyStale
        Reset-QueueClaims -QueueId $queueId -ExpectedRows 1 -MaintenanceDatabase $caseMaintenanceName
        $stale=Invoke-Sql -Db $caseDatabaseName -Query @"
SET NOCOUNT ON;
DECLARE @changed int;
UPDATE dbo.Orders SET a=a+20000000 WHERE a>10000000 AND a<=10025000;
SET @changed=@@ROWCOUNT;
SELECT changed=@changed,modification_counter=p.modification_counter
FROM sys.stats AS s
CROSS APPLY sys.dm_db_stats_properties(s.object_id,s.stats_id) AS p
WHERE s.object_id=OBJECT_ID(N'dbo.Orders') AND s.name=N'ix_Orders_a';
"@
        if($stale.ExitCode -or $stale.DataSet.Tables[0].Rows.Count -ne 1 -or
           [int]$stale.DataSet.Tables[0].Rows[0]['changed'] -ne 25000 -or
           [int]$stale.DataSet.Tables[0].Rows[0]['modification_counter'] -lt 25000){throw 'Could not prove the isolated Orders statistic was stale after queue seeding.'}
        $blocker=[System.Data.SqlClient.SqlConnection]::new("Server=$Server,$Port;Database=$caseDatabaseName;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30")
        $blocker.Open();$transaction=$blocker.BeginTransaction()
        $lockCommand=$blocker.CreateCommand();$lockCommand.Transaction=$transaction
        $lockCommand.CommandText="SELECT COUNT_BIG(*) FROM dbo.$UpdatingTable WITH (TABLOCKX,HOLDLOCK);"
        $null=$lockCommand.ExecuteScalar();$lockCommand.Dispose()
        $statName="ix_${UpdatingTable}_a"
        $runningSql="DECLARE @pass int=0; WHILE @pass<20 BEGIN EXEC sys.sp_executesql N'UPDATE STATISTICS [$caseDatabaseName].[dbo].[$UpdatingTable] ([$statName]) WITH FULLSCAN;'; SET @pass+=1; END;"
        $holder=Start-QueueHolder -QueueId $queueId -Mode Running -TableCount 1 -TargetObjectName 'Orders' -RunningTail $runningSql -MaintenanceDatabase $caseMaintenanceName
        $holderSessionId=$holder.SessionId
        $holderStatement=$null;$statementDeadline=(Get-Date).AddSeconds(15)
        do {
            $holderStatement=Get-ActiveStatement -SessionId $holder.SessionId -MaintenanceDatabase $caseMaintenanceName
            if($holderStatement -and [string]$holderStatement.command -eq 'UPDATE STATISTICS' -and ([string]$holderStatement.statement_text).TrimStart().StartsWith("UPDATE STATISTICS [$caseDatabaseName].[dbo].[$UpdatingTable] ([$statName])",[StringComparison]::OrdinalIgnoreCase)){break}
            Start-Sleep -Milliseconds 100
        } while((Get-Date) -lt $statementDeadline)
        if(-not $holderStatement -or [string]$holderStatement.command -ne 'UPDATE STATISTICS'){throw "SETUP_FAILURE: holder did not enter its statistics update; observation=$($holderStatement|ConvertTo-Json -Compress)"}
        if(-not ([string]$holderStatement.statement_text).TrimStart().StartsWith("UPDATE STATISTICS [$caseDatabaseName].[dbo].[$UpdatingTable] ([$statName])",[StringComparison]::OrdinalIgnoreCase)){throw "SETUP_FAILURE: active statement text did not identify the intended table and statistic; observation=$($holderStatement|ConvertTo-Json -Compress)"}
        $edit=Invoke-Sql -Db $caseMaintenanceName -Query "UPDATE dbo.QueueStatistic SET LastStatCompletedAt=DATEADD(MINUTE,-60,SYSDATETIME()) WHERE QueueID=$queueId AND ObjectName=N'Orders' AND SessionID=$($holder.SessionId) AND TableEndTime IS NULL; SELECT changed=@@ROWCOUNT;"
        if($edit.ExitCode -or [int]$edit.DataSet.Tables[$edit.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 1){throw 'Could not age the Orders claim heartbeat.'}
        $mark=Get-Mark -MaintenanceDatabase $caseMaintenanceName
        $worker=Start-WorkerAsync -Database $caseDatabaseName -Tables 'dbo.Orders' -MaintenanceDatabase $caseMaintenanceName
        $state=$null;$outcome=''
        $deadline=(Get-Date).AddSeconds(30)
        do {
            $stateResult=Invoke-Sql -Db $caseMaintenanceName -Query "SELECT SessionID,TableEndTime FROM dbo.QueueStatistic WHERE QueueID=$queueId AND ObjectName=N'Orders';"
            if(-not $stateResult.ExitCode -and $stateResult.DataSet.Tables[0].Rows.Count -eq 1){$state=$stateResult.DataSet.Tables[0].Rows[0]}
            if($state -and $state['TableEndTime'] -ne [DBNull]::Value){$outcome='released-and-ended';break}
            if($state -and $state['SessionID'] -ne [DBNull]::Value -and [int]$state['SessionID'] -eq $worker.SessionId){$outcome='released-to-worker';break}
            if($worker.Async.IsCompleted){$outcome='worker-finished-with-holder-claim';break}
            Start-Sleep -Milliseconds 100
        } while((Get-Date) -lt $deadline)
        if(-not $outcome){throw 'SETUP_FAILURE: the second worker did not settle the aged Orders claim within 30 seconds.'}
        if($outcome -ne 'worker-finished-with-holder-claim'){
            Stop-QueueHolder $holder;$holder=$null
            $transaction.Rollback();$transaction=$null
            $completionDeadline=(Get-Date).AddSeconds(30)
            while(-not $worker.Async.IsCompleted -and (Get-Date) -lt $completionDeadline){Start-Sleep -Milliseconds 100}
            if(-not $worker.Async.IsCompleted){throw 'SETUP_FAILURE: the second worker remained blocked after releasing the schema lock.'}
        }
        $workerResult=Complete-WorkerAsync $worker;$worker=$null
        $counts=Get-Counts $caseDatabaseName $mark -MaintenanceDatabase $caseMaintenanceName
        $ordersUpdates=[int]((@($counts|Where-Object{[string]$_.ObjectName -eq 'Orders'})|Measure-Object -Property update_count -Sum).Sum)
        $final=Invoke-Sql -Db $caseMaintenanceName -Query "SELECT SessionID,TableEndTime FROM dbo.QueueStatistic WHERE QueueID=$queueId AND ObjectName=N'Orders';"
        if($final.ExitCode -or $final.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not read the final Orders queue row.'}
        $row=$final.DataSet.Tables[0].Rows[0]
        $preserved=$row['SessionID'] -ne [DBNull]::Value -and [int]$row['SessionID'] -eq $holderSessionId -and $row['TableEndTime'] -eq [DBNull]::Value
        $completed=$row['TableEndTime'] -ne [DBNull]::Value
        $rawStatement=[string]$holderStatement.statement_text
        $actual=[ordered]@{claim_table='Orders';active_update_table=$UpdatingTable;active_command=[string]$holderStatement.command;active_statement_prefix=('['+$rawStatement.Substring(0,[Math]::Min(40,$rawStatement.Length))+']');active_statement=$rawStatement;outcome=$outcome;holder_claim_preserved=$preserved;orders_stat_updates=$ordersUpdates;worker_status=$workerResult.Summary.Status;worker_return_code=$workerResult.ReturnCode;queue_row_completed=$completed}
        $ok=if($ExpectPreserved){$preserved -and $ordersUpdates -eq 0 -and [string]$workerResult.Summary.Status -eq 'SUCCESS' -and $workerResult.ReturnCode -eq 0}else{(-not $preserved) -and $completed -and $ordersUpdates -eq 1 -and [string]$workerResult.Summary.Status -eq 'SUCCESS' -and $workerResult.ReturnCode -eq 0}
        return @{Passed=[bool]$ok;Evidence=$actual}
    } finally {
        if($worker){try{$worker.Command.Cancel()}catch{};try{$worker.Command.Dispose()}catch{};try{$worker.Connection.Dispose()}catch{}}
        if($holder){Stop-QueueHolder $holder}
        if($transaction){try{$transaction.Rollback()}catch{}}
        if($blocker){$blocker.Dispose()}
        if($caseDatabaseCreated){Remove-LiveClaimTargetDatabase $caseDatabaseName}
        if($caseMaintenanceCreated){Remove-MaintenanceDatabase $caseMaintenanceName}
    }
}
function Invoke-RealWorkerTableClaimCase {
    param([Parameter(Mandatory)][string]$CaseDatabaseName,[int]$LockTimeout=-1)
    $caseMaintenanceName='LiveWorkerClaimHarness_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $maintenanceCreated=$false
    $holder=$null;$peer=$null
    try {
        New-MaintenanceDatabase -Name $caseMaintenanceName;$maintenanceCreated=$true
        $stale=Invoke-Sql -Db $CaseDatabaseName -Query @"
SET NOCOUNT ON;
UPDATE dbo.Orders SET a=CASE WHEN a>10000000 THEN a-10000000 ELSE a+10000000 END
WHERE (a>10000000 AND a<=10025000) OR (a BETWEEN 1 AND 25000);
SELECT changed=@@ROWCOUNT;
"@
        if($stale.ExitCode -or [int]$stale.DataSet.Tables[$stale.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 25000){throw 'Could not toggle the one statistic stale before queue seeding.'}
        $queueId=Start-OrdersOnlyQueue -Database $caseDatabaseName -MaintenanceDatabase $caseMaintenanceName -AlreadyStale
        Reset-QueueClaims -QueueId $queueId -ExpectedRows 1 -MaintenanceDatabase $caseMaintenanceName
        $stale=Invoke-Sql -Db $caseDatabaseName -Query @"
SET NOCOUNT ON;
UPDATE dbo.Orders SET a=CASE WHEN a>10000000 THEN a-10000000 ELSE a+10000000 END
WHERE (a>10000000 AND a<=10025000) OR (a BETWEEN 1 AND 25000);
SELECT changed=@@ROWCOUNT;
"@
        if($stale.ExitCode -or [int]$stale.DataSet.Tables[$stale.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 25000){throw 'Could not stale the one statistic after queue seeding.'}
        $stale=Invoke-Sql -Db $caseDatabaseName -Query @"
SET NOCOUNT ON;
UPDATE dbo.Orders SET a=CASE WHEN a>10000000 THEN a-10000000 ELSE a+10000000 END
WHERE (a>10000000 AND a<=10025000) OR (a BETWEEN 1 AND 25000);
SELECT changed=@@ROWCOUNT;
"@
        if($stale.ExitCode -or [int]$stale.DataSet.Tables[$stale.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 25000){throw 'Could not stale the one statistic after queue seeding.'}
        $stale=Invoke-Sql -Db $caseDatabaseName -Query @"
SELECT modification_counter=p.modification_counter,
    stats_count=(SELECT COUNT(*) FROM sys.stats WHERE object_id=OBJECT_ID(N'dbo.Orders'))
FROM sys.stats AS s
CROSS APPLY sys.dm_db_stats_properties(s.object_id,s.stats_id) AS p
WHERE s.object_id=OBJECT_ID(N'dbo.Orders') AND s.name=N'ix_Orders_a';
"@
        if($stale.ExitCode -or $stale.DataSet.Tables[0].Rows.Count -ne 1 -or [int]$stale.DataSet.Tables[0].Rows[0]['modification_counter'] -lt 25000 -or [int]$stale.DataSet.Tables[0].Rows[0]['stats_count'] -ne 1){throw 'Could not prove the single real-worker statistic was stale after queue seeding.'}
        $allMark=Get-Mark -MaintenanceDatabase $caseMaintenanceName
        $holder=Start-WorkerAsync -Database $caseDatabaseName -Tables 'dbo.Orders' -MaintenanceDatabase $caseMaintenanceName -LockTimeout $LockTimeout -StatisticsSample 100
        $holderSessionId=$holder.SessionId
        $expectedUpdate="UPDATE STATISTICS [$caseDatabaseName].[dbo].[Orders] ([ix_Orders_a])"
        $holderStatement=$null;$claimRow=$null;$observed=$false;$deadline=(Get-Date).AddSeconds(30)
        do {
            $holderStatement=Get-ActiveStatement -SessionId $holderSessionId -MaintenanceDatabase $caseMaintenanceName
            $rowResult=Invoke-Sql -Db $caseMaintenanceName -Query "SELECT SessionID,RequestID,RequestStartTime,LastStatCompletedAt,TableEndTime FROM dbo.QueueStatistic WHERE QueueID=$queueId AND ObjectName=N'Orders';"
            if(-not $rowResult.ExitCode -and $rowResult.DataSet.Tables[0].Rows.Count -eq 1){$claimRow=$rowResult.DataSet.Tables[0].Rows[0]}
            $raw=[string]$holderStatement.statement_text
            $statementRequestId=$holderStatement.request_id
            $statementRequestStartTime=$holderStatement.request_start_time
            $requestMatches=$claimRow -and $claimRow['SessionID'] -ne [DBNull]::Value -and [int]$claimRow['SessionID'] -eq $holderSessionId -and
                $null -ne $statementRequestId -and $statementRequestId -ne [DBNull]::Value -and
                $null -ne $statementRequestStartTime -and $statementRequestStartTime -ne [DBNull]::Value -and
                $claimRow['RequestID'] -ne [DBNull]::Value -and [int]$claimRow['RequestID'] -eq [int]$statementRequestId -and
                $claimRow['RequestStartTime'] -ne [DBNull]::Value -and [datetime]$claimRow['RequestStartTime'] -eq [datetime]$statementRequestStartTime
            if([string]$holderStatement.command -eq 'UPDATE STATISTICS' -and $raw.IndexOf($expectedUpdate,[StringComparison]::OrdinalIgnoreCase) -ge 0 -and $requestMatches){$observed=$true;break}
            Start-Sleep -Milliseconds 100
        } while((Get-Date) -lt $deadline)
        if(-not $observed){throw "SETUP_FAILURE: real procedure worker did not remain in its one-statistic update; observation=$($holderStatement|ConvertTo-Json -Compress); claim=$(if($claimRow){Get-QueueClaimSnapshot $claimRow|ConvertTo-Json -Compress}else{'missing'})"}
        $holderStartedAt=[datetime]::SpecifyKind([datetime]$holderStatement.request_start_time,[DateTimeKind]::Utc)

        $aged=Invoke-Sql -Db $caseMaintenanceName -Query "UPDATE dbo.QueueStatistic SET LastStatCompletedAt=DATEADD(MINUTE,-60,SYSDATETIME()) OUTPUT inserted.LastStatCompletedAt AS aged_at WHERE QueueID=$queueId AND SessionID=$holderSessionId AND RequestID=$([int]$holderStatement.request_id) AND TableEndTime IS NULL;"
        if($aged.ExitCode -or $aged.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not age the real worker claim heartbeat.'}
        $agedAt=[datetime]$aged.DataSet.Tables[0].Rows[0]['aged_at']

        $peerMark=Get-Mark -MaintenanceDatabase $caseMaintenanceName
        $peerTimer=[System.Diagnostics.Stopwatch]::StartNew();$peerStartedAt=[datetime]::UtcNow
        $peer=Start-WorkerAsync -Database $caseDatabaseName -Tables 'dbo.Orders' -MaintenanceDatabase $caseMaintenanceName -LockTimeout 1
        $peerDeadline=(Get-Date).AddSeconds(45)
        while(-not $peer.Async.IsCompleted -and (Get-Date) -lt $peerDeadline){Start-Sleep -Milliseconds 100}
        if(-not $peer.Async.IsCompleted){throw 'SETUP_FAILURE: second real worker did not finish while the long statistic update was active.'}
        $peerResult=Complete-WorkerAsync $peer;$peer=$null;$peerReturnedAt=[datetime]::UtcNow;$peerTimer.Stop()
        $peerCounts=Get-Counts $caseDatabaseName $peerMark -MaintenanceDatabase $caseMaintenanceName
        $peerUpdates=[int](($peerCounts|Measure-Object -Property update_count -Sum).Sum)

        $afterRowResult=Invoke-Sql -Db $caseMaintenanceName -Query "SELECT SessionID,RequestID,RequestStartTime,LastStatCompletedAt,TableEndTime FROM dbo.QueueStatistic WHERE QueueID=$queueId AND ObjectName=N'Orders';"
        if($afterRowResult.ExitCode -or $afterRowResult.DataSet.Tables[0].Rows.Count -ne 1){throw 'SETUP_FAILURE: queue claim row disappeared while its statistic update was active.'}
        $afterRow=$afterRowResult.DataSet.Tables[0].Rows[0]
        $afterStatement=Get-ActiveStatement -SessionId $holderSessionId -MaintenanceDatabase $caseMaintenanceName
        $afterRaw=[string]$afterStatement.statement_text
        $afterRequestId=$afterStatement.request_id
        $afterRequestStartTime=$afterStatement.request_start_time
        $afterRequestMatches=$null -ne $afterRequestId -and $afterRequestId -ne [DBNull]::Value -and
            $null -ne $afterRequestStartTime -and $afterRequestStartTime -ne [DBNull]::Value -and
            $afterRow['RequestID'] -ne [DBNull]::Value -and [int]$afterRow['RequestID'] -eq [int]$afterRequestId -and
            $afterRow['RequestStartTime'] -ne [DBNull]::Value -and [datetime]$afterRow['RequestStartTime'] -eq [datetime]$afterRequestStartTime
        $afterHeartbeatPreserved=$afterRow['LastStatCompletedAt'] -ne [DBNull]::Value -and [datetime]$afterRow['LastStatCompletedAt'] -eq $agedAt
        $rowHeldByOwner=$afterRow['SessionID'] -ne [DBNull]::Value -and [int]$afterRow['SessionID'] -eq $holderSessionId -and
            $afterHeartbeatPreserved -and $afterRow['TableEndTime'] -eq [DBNull]::Value
        $activeExactUpdate=[string]$afterStatement.command -eq 'UPDATE STATISTICS' -and $afterRaw.IndexOf($expectedUpdate,[StringComparison]::OrdinalIgnoreCase) -ge 0 -and $afterRequestMatches
        if(-not $rowHeldByOwner -or -not $activeExactUpdate){throw "SETUP_FAILURE: after peer completion the aged claim or exact active update was not preserved; statement=$($afterStatement|ConvertTo-Json -Compress); claim=$(Get-QueueClaimSnapshot $afterRow|ConvertTo-Json -Compress)"}
        $statementPrefix='['+$afterRaw.Substring(0,[Math]::Min(60,$afterRaw.Length))+']'

        $holderDeadline=(Get-Date).AddSeconds(300)
        while(-not $holder.Async.IsCompleted -and (Get-Date) -lt $holderDeadline){Start-Sleep -Milliseconds 100}
        if(-not $holder.Async.IsCompleted){throw 'SETUP_FAILURE: long real procedure statistics update did not finish within 300 seconds.'}
        $holderResult=Complete-WorkerAsync $holder;$holder=$null;$holderCompletedAt=[datetime]::UtcNow
        $holderUpdateDurationMs=[long]($holderCompletedAt-$holderStartedAt).TotalMilliseconds
        $peerDurationMs=[long]$peerTimer.ElapsedMilliseconds
        $allCounts=Get-Counts $caseDatabaseName $allMark -MaintenanceDatabase $caseMaintenanceName
        $ordersCounts=@($allCounts|Where-Object{[string]$_.ObjectName -eq 'Orders'})
        $totalUpdates=[int](($ordersCounts|Measure-Object -Property update_count -Sum).Sum)
        $updatedOnce=[int]@($ordersCounts|Where-Object{[int]$_.update_count -eq 1}).Count
        $duplicates=[int]@($ordersCounts|Where-Object{[int]$_.update_count -gt 1}).Count
        $peerCompletedAsHeld=[string]$peerResult.Summary.Status -eq 'SUCCESS' -and $peerResult.ReturnCode -eq 0 -and
            [string]$peerResult.Summary.WarningsCodes -match '(^|\|)QUEUE_HELD_BY_PEERS($|\|)'
        $holderCompleted=[string]$holderResult.Summary.Status -eq 'SUCCESS' -and $holderResult.ReturnCode -eq 0
        $actual=[ordered]@{
            claim_table='Orders';statistics_count=1;statistics_sample=100;lock_timeout_seconds=if($LockTimeout -lt 0){$null}else{$LockTimeout}
            active_command=[string]$afterStatement.command;active_statement_prefix=$statementPrefix;active_statement_raw=$afterRaw
            statement_start_offset=[int]$afterStatement.statement_start_offset;statement_end_offset=[int]$afterStatement.statement_end_offset
            holder_update_started_at=$holderStartedAt.ToString('o');holder_update_completed_at=$holderCompletedAt.ToString('o');holder_update_duration_ms=$holderUpdateDurationMs
            peer_started_at=$peerStartedAt.ToString('o');peer_returned_at=$peerReturnedAt.ToString('o');peer_duration_ms=$peerDurationMs;runtime_margin_at_least_4x=($holderUpdateDurationMs -ge ($peerDurationMs*4))
            holder_session=$holderSessionId;holder_request_id=[int]$afterRequestId;holder_request_start_time=[string]$afterRequestStartTime
            aged_heartbeat_preserved=$afterHeartbeatPreserved;row_held_by_original_owner=$rowHeldByOwner;peer_updates_while_active=$peerUpdates
            peer_status=$peerResult.Summary.Status;peer_return_code=$peerResult.ReturnCode
            holder_status=$holderResult.Summary.Status;holder_return_code=$holderResult.ReturnCode
            orders_total_updates=$totalUpdates;orders_updated_once=$updatedOnce;orders_duplicates=$duplicates
        }
        $passed=$rowHeldByOwner -and $activeExactUpdate -and $peerUpdates -eq 0 -and $peerCompletedAsHeld -and $holderCompleted -and $totalUpdates -eq 1 -and $updatedOnce -eq 1 -and $duplicates -eq 0
        return @{Passed=[bool]$passed;Evidence=$actual}
    } finally {
        if($peer){try{$peer.Command.Cancel()}catch{};if($peer.Command){$peer.Command.Dispose()};if($peer.Connection){$peer.Connection.Dispose()}}
        if($holder){try{$holder.Command.Cancel()}catch{};if($holder.Command){$holder.Command.Dispose()};if($holder.Connection){$holder.Connection.Dispose()}}
        if($maintenanceCreated){Remove-MaintenanceDatabase $caseMaintenanceName}
    }
}
function Add-Result {
    param([string]$Name,[string]$Value,[string]$Detail)
    $null=$results.Add([PSCustomObject]@{Test=$Name;Result=$Value;Detail=$Detail;DurationMs=1})
    Write-Host "  [$Value] $Name$(if($Detail){" ($Detail)"})" -ForegroundColor $(if($Value -eq 'PASS'){'Green'}else{'Red'})
}

$checkName='Late parallel worker reports peer-completed queue without duplicate updates'
$result='FAIL'; $detail=''; $databaseName='ParallelWorkerState_'+[guid]::NewGuid().ToString('N').Substring(0,8)
$maintenanceName='ParallelWorkerStateHarness_'+[guid]::NewGuid().ToString('N').Substring(0,8)
$databaseCreated=$false; $maintenanceCreated=$false; $failedLookupConnection=$null;$successorMaintenanceCreated=$false;$successorMaintenanceOriginal=$null;$successorMaintenanceName=$null
$evidence=[ordered]@{scenario='queue-state';version=$Version;initial=$null;peer=$null;control=$null;unfinished=$null;running_holder=$null;idle_holder=$null;busy_holder=$null}
try {
    $r=Invoke-Sql -Query "CREATE DATABASE [$maintenanceName];"
    if($r.ExitCode){throw "Could not create maintenance database: $($r.Error)"}; $maintenanceCreated=$true
    $schema=@"
CREATE TABLE dbo.CommandLog(ID int IDENTITY(1,1) NOT NULL PRIMARY KEY,DatabaseName nvarchar(128) NULL,SchemaName nvarchar(128) NULL,ObjectName nvarchar(128) NULL,ObjectType nvarchar(50) NULL,IndexName nvarchar(128) NULL,IndexType tinyint NULL,StatisticsName nvarchar(128) NULL,PartitionNumber int NULL,ExtendedInfo xml NULL,Command nvarchar(max) NULL,CommandType nvarchar(60) NULL,StartTime datetime2 NULL,EndTime datetime2 NULL,ErrorNumber int NULL,ErrorMessage nvarchar(max) NULL);
CREATE INDEX IX_CommandLog_CommandType ON dbo.CommandLog(CommandType) INCLUDE (StartTime,EndTime);
CREATE TABLE dbo.Queue(QueueID int NOT NULL IDENTITY(1,1) PRIMARY KEY,QueueType nvarchar(50) NOT NULL DEFAULT N'sp_StatUpdate',SchemaName sysname NOT NULL DEFAULT N'dbo',ObjectName sysname NOT NULL DEFAULT N'sp_StatUpdate',Parameters nvarchar(max) NULL,ParameterFingerprint int NULL,QueueStartTime datetime2(3) NULL,SessionID smallint NULL,RequestID int NULL,RequestStartTime datetime NULL);
"@
    $r=Invoke-Sql -Db $maintenanceName -Query $schema
    if($r.ExitCode){throw "Could not create maintenance schema: $($r.Error)"}
    Install-Procedure -Path (Join-Path $repoRoot 'sp_StatUpdate.sql') -Database $maintenanceName
    $r=Invoke-Sql -Query "CREATE DATABASE [$databaseName]; ALTER DATABASE [$databaseName] SET AUTO_UPDATE_STATISTICS OFF;"
    if($r.ExitCode){throw "Could not create target database: $($r.Error)"}; $databaseCreated=$true
    $schema=@"
CREATE TABLE dbo.Orders(id int NOT NULL PRIMARY KEY,a int NOT NULL,b int NOT NULL,c int NOT NULL,d int NOT NULL,e int NOT NULL);
CREATE TABLE dbo.Customers(id int NOT NULL PRIMARY KEY,a int NOT NULL,b int NOT NULL,c int NOT NULL,d int NOT NULL);
CREATE TABLE dbo.OrderArchive(id int NOT NULL PRIMARY KEY,a int NOT NULL,b int NOT NULL,c int NOT NULL);
;WITH n AS (SELECT TOP (20000) rn=ROW_NUMBER() OVER (ORDER BY (SELECT 1)) FROM sys.all_columns x CROSS JOIN sys.all_columns y)
INSERT dbo.Orders SELECT rn,rn%1000,rn%500,rn%100,rn%250,rn%750 FROM n;
INSERT dbo.Customers SELECT id,a,b,c,d FROM dbo.Orders; INSERT dbo.OrderArchive SELECT id,a,b,c FROM dbo.Orders;
CREATE INDEX ix_Orders_a ON dbo.Orders(a); CREATE INDEX ix_Orders_b ON dbo.Orders(b);
CREATE STATISTICS st_Orders_c ON dbo.Orders(c); CREATE STATISTICS st_Orders_d ON dbo.Orders(d); CREATE STATISTICS st_Orders_e ON dbo.Orders(e);
CREATE INDEX ix_Customers_a ON dbo.Customers(a); CREATE INDEX ix_Customers_b ON dbo.Customers(b);
CREATE STATISTICS st_Customers_c ON dbo.Customers(c); CREATE STATISTICS st_Customers_d ON dbo.Customers(d);
CREATE INDEX ix_OrderArchive_a ON dbo.OrderArchive(a); CREATE STATISTICS st_OrderArchive_b ON dbo.OrderArchive(b); CREATE STATISTICS st_OrderArchive_c ON dbo.OrderArchive(c);
UPDATE STATISTICS dbo.Orders WITH FULLSCAN; UPDATE STATISTICS dbo.Customers WITH FULLSCAN; UPDATE STATISTICS dbo.OrderArchive WITH FULLSCAN;
"@
    $r=Invoke-Sql -Db $databaseName -Query $schema
    if($r.ExitCode){throw "Could not create target statistics: $($r.Error)"}

    Set-StatsStale $databaseName; $mark=Get-Mark; $initial=Invoke-Worker $databaseName
    $counts=Get-Counts $databaseName $mark
    if($counts.Count -ne 12 -or @($counts|Where-Object{[int]$_.update_count -ne 1}).Count){throw 'Initial parallel control did not update each statistic once.'}
    if([string]$initial.Summary.Status -ne 'SUCCESS' -or $initial.ReturnCode -ne 0){throw 'Initial parallel control did not return SUCCESS/0.'}
    $evidence.initial=Get-WorkerEvidence $initial 12

    $q=Invoke-Sql -Db $maintenanceName -Query "SELECT TOP(1) QueueID,QueueStartTime FROM dbo.Queue WHERE Parameters LIKE N'%$databaseName%' ORDER BY QueueID DESC;"
    if($q.ExitCode -or $q.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the completed queue.'}
    $queueId=[int]$q.DataSet.Tables[0].Rows[0]['QueueID']
    $queueStartBefore=[datetime]$q.DataSet.Tables[0].Rows[0]['QueueStartTime']
    $tableCounts=Invoke-Sql -Db $maintenanceName -Query "SELECT total=COUNT(*),ended=SUM(CASE WHEN TableEndTime IS NOT NULL THEN 1 ELSE 0 END) FROM dbo.QueueStatistic WHERE QueueID=$queueId;"
    if($tableCounts.ExitCode -or [int]$tableCounts.DataSet.Tables[0].Rows[0]['total'] -ne 3 -or [int]$tableCounts.DataSet.Tables[0].Rows[0]['ended'] -ne 3){throw 'The initial round did not leave exactly three completed queue rows.'}
    Set-StatsStale $databaseName
    $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET TableEndTime=DATEADD(HOUR,1,SYSDATETIME()) WHERE QueueID=$queueId AND TableEndTime IS NOT NULL; SELECT changed=@@ROWCOUNT;"
    if($r.ExitCode -or [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['changed'] -lt 3){throw 'Could not advance completed queue times.'}
    $queueStartAfter=Invoke-Sql -Db $maintenanceName -Query "SELECT QueueStartTime FROM dbo.Queue WHERE QueueID=$queueId;"
    if($queueStartAfter.ExitCode -or [datetime]$queueStartAfter.DataSet.Tables[0].Rows[0]['QueueStartTime'] -ne $queueStartBefore){throw 'The state setup changed QueueStartTime.'}
    $mark=Get-Mark; $peer=Invoke-Worker $databaseName; $counts=Get-Counts $databaseName $mark
    $peerUpdates=[int](($counts|Measure-Object -Property update_count -Sum).Sum)
    $peerOk=$peerUpdates -eq 0 -and [string]$peer.Summary.Status -eq 'SUCCESS' -and $peer.ReturnCode -eq 0 -and
        [string]$peer.Summary.WarningsCodes -match '(^|\|)QUEUE_COMPLETED_BY_PEER($|\|)' -and [int]$peer.Summary.StatsRemaining -eq 0
    $evidence.peer=Get-WorkerEvidence $peer $peerUpdates

    $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET TableEndTime=DATEADD(MINUTE,-1,SYSDATETIME()) WHERE QueueID=$queueId AND TableEndTime IS NOT NULL; SELECT changed=@@ROWCOUNT;"
    if($r.ExitCode -or [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['changed'] -lt 3){throw 'Could not restore queue times for the leadership control.'}
    Set-StatsStale $databaseName; $mark=Get-Mark; $control=Invoke-Worker $databaseName; $counts=Get-Counts $databaseName $mark
    $controlUpdates=[int](($counts|Measure-Object -Property update_count -Sum).Sum)
    $controlOk=$controlUpdates -eq 12 -and @($counts|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0 -and [string]$control.Summary.Status -eq 'SUCCESS' -and $control.ReturnCode -eq 0
    $evidence.control=Get-WorkerEvidence $control $controlUpdates

    Set-StatsStale $databaseName; $unfinished=Invoke-Worker $databaseName 0 -FireInfoMessageOnUserErrors
    $remaining=[int]$unfinished.Summary.StatsRemaining
    $unfinishedOk=[string]$unfinished.Summary.Status -eq 'ERROR' -and $unfinished.ReturnCode -eq 2 -and [string]$unfinished.Summary.WarningsCodes -match '(^|\|)SILENT_NOOP($|\|)' -and $remaining -gt 0
    $evidence.unfinished=Get-WorkerEvidence $unfinished 0
    if($peerOk -and $controlOk -and $unfinishedOk){$result='PASS';$detail='peer queue: 0 updates, SUCCESS/0, QUEUE_COMPLETED_BY_PEER; past-time control: 12 updates; unfinished queue: ERROR/2/SILENT_NOOP'}
    else{$detail='assertions failed: peer='+($evidence.peer|ConvertTo-Json -Compress)+'; control='+($evidence.control|ConvertTo-Json -Compress)+'; unfinished='+($evidence.unfinished|ConvertTo-Json -Compress)}

    $holder=$null
    try {
        Reset-QueueClaims $queueId
        Set-StatsStale $databaseName
        $mark=Get-Mark
        $holder=Start-QueueHolder -QueueId $queueId -Mode Running -TableCount 2
        $worker=Invoke-Worker $databaseName
        $counts=Get-Counts $databaseName $mark
        $updates=[int](($counts|Measure-Object -Property update_count -Sum).Sum)
        $updatedOnce=[int]@($counts|Where-Object{[int]$_.update_count -eq 1}).Count
        $duplicates=[int]@($counts|Where-Object{[int]$_.update_count -gt 1}).Count
        $remainingLog=Get-RemainingCommandLog $mark
        $actual=[ordered]@{status=$worker.Summary.Status;status_message=$worker.Summary.StatusMessage;return_code=$worker.ReturnCode;stats_found=$worker.Summary.StatsFound;stats_processed=$worker.Summary.StatsProcessed;stats_remaining=$worker.Summary.StatsRemaining;warnings_codes=$worker.Summary.WarningsCodes;updates=$updates;updated_once=$updatedOnce;duplicates=$duplicates;remaining_log_rows=$remainingLog.Summary.Count;holder_session=$holder.SessionId;holder_setup_attempt=$holder.SetupAttempt;holder_exact_active_requests=$holder.ExactActiveRequests}
        $ok=$updates -eq 5 -and $updatedOnce -eq 5 -and $duplicates -eq 0 -and
            [string]$worker.Summary.Status -eq 'SUCCESS' -and $worker.ReturnCode -eq 0 -and
            [string]$worker.Summary.WarningsCodes -match '(^|\|)QUEUE_HELD_BY_PEERS($|\|)' -and [int]$worker.Summary.StatsProcessed -eq 5 -and [int]$worker.Summary.StatsRemaining -eq 0 -and
            [string]$worker.Summary.StatusMessage -eq 'Other parallel workers hold all remaining tables; this worker updated 5 statistic(s)' -and $remainingLog.Summary.Count -eq 0
        $evidence.partial_holder=$actual
        Add-Result 'Partial worker excludes active peer-held statistics from remaining' $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Partial worker excludes active peer-held statistics from remaining' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally { Stop-QueueHolder $holder }

    # Prove the live request and claim identity through the real procedure call.
    $realClaimDatabaseName='LongStatisticsTarget_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $realClaimDatabaseCreated=$false
    $realWorkerCasesStartedAt=[datetime]::Now;$realClaimFixtureBuiltAt=$null
    try {
        New-LongStatisticsTargetDatabase -Name $realClaimDatabaseName -RowCount 7000000;$realClaimDatabaseCreated=$true
        $realClaimFixtureBuiltAt=[datetime]::Now
        try {
            $case=Invoke-RealWorkerTableClaimCase -CaseDatabaseName $realClaimDatabaseName
            Add-Result 'Claim survives timeout only while its own table is updating statistics' $(if($case.Passed){'PASS'}else{'FAIL'}) ($case.Evidence|ConvertTo-Json -Compress)
        } catch { Add-Result 'Claim survives timeout only while its own table is updating statistics' 'FAIL' $_.Exception.Message.Replace($Password,'***') }

        # SET LOCK_TIMEOUT may precede the blocked UPDATE STATISTICS in the dynamic batch.
        try {
            $case=Invoke-RealWorkerTableClaimCase -CaseDatabaseName $realClaimDatabaseName -LockTimeout 600
            Add-Result 'Claim survives timeout with lock timeout before its own statistics update' $(if($case.Passed){'PASS'}else{'FAIL'}) ($case.Evidence|ConvertTo-Json -Compress)
        } catch { Add-Result 'Claim survives timeout with lock timeout before its own statistics update' 'FAIL' $_.Exception.Message.Replace($Password,'***') }
    } catch {
        $reason=$_.Exception.Message.Replace($Password,'***')
        Add-Result 'Claim survives timeout only while its own table is updating statistics' 'FAIL' $reason
        Add-Result 'Claim survives timeout with lock timeout before its own statistics update' 'FAIL' $reason
    } finally {
        $realWorkerCasesEndedAt=[datetime]::Now
        Write-Host ('REAL_WORKER_CASES fixture_built_at={0} cases_started_at={1} cases_ended_at={2} total_ms={3}' -f $(if($realClaimFixtureBuiltAt){$realClaimFixtureBuiltAt.ToString('o')}else{'not-built'}),$realWorkerCasesStartedAt.ToString('o'),$realWorkerCasesEndedAt.ToString('o'),[long]($realWorkerCasesEndedAt-$realWorkerCasesStartedAt).TotalMilliseconds)
        if($realClaimDatabaseCreated){Remove-LiveClaimTargetDatabase $realClaimDatabaseName}
    }

    # An UPDATE STATISTICS on another table in the same caller request must not keep this claim alive.
    try {
        $case=Invoke-ExactTableClaimCase -UpdatingTable 'Customers' -ExpectPreserved $false
        Add-Result 'Claim is released when the active statistics update targets another table' $(if($case.Passed){'PASS'}else{'FAIL'}) ($case.Evidence|ConvertTo-Json -Compress)
    } catch { Add-Result 'Claim is released when the active statistics update targets another table' 'FAIL' $_.Exception.Message.Replace($Password,'***') }

    # A running request alone does not keep a claim.  The request is the caller's
    # whole batch, which can go on to other work after the procedure has returned
    # or failed, so a claim with no progress whose request is busy with anything
    # other than a statistics update is still released by the timeout.
    $holder=$null
    try {
        Reset-QueueClaims $queueId
        Set-StatsStale $databaseName
        $mark=Get-Mark
        $holder=Start-QueueHolder -QueueId $queueId -Mode Running -TableCount 2
        $edit=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET LastStatCompletedAt=DATEADD(MINUTE,-60,SYSDATETIME()) WHERE QueueID=$queueId AND SessionID=$($holder.SessionId) AND TableEndTime IS NULL; SELECT changed=@@ROWCOUNT;"
        if($edit.ExitCode -or [int]$edit.DataSet.Tables[$edit.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 2){throw 'Could not age the heartbeat on both held tables.'}
        $worker=Invoke-Worker $databaseName
        $counts=Get-Counts $databaseName $mark
        $updates=[int](($counts|Measure-Object -Property update_count -Sum).Sum)
        $updatedOnce=[int]@($counts|Where-Object{[int]$_.update_count -eq 1}).Count
        $actual=[ordered]@{status=$worker.Summary.Status;status_message=$worker.Summary.StatusMessage;return_code=$worker.ReturnCode;stats_processed=$worker.Summary.StatsProcessed;warnings_codes=$worker.Summary.WarningsCodes;updates=$updates;updated_once=$updatedOnce;holder_session=$holder.SessionId;holder_setup_attempt=$holder.SetupAttempt;holder_exact_active_requests=$holder.ExactActiveRequests}
        $ok=$updates -eq 12 -and $updatedOnce -eq 12 -and [string]$worker.Summary.Status -eq 'SUCCESS' -and $worker.ReturnCode -eq 0
        Add-Result 'Claim with no progress whose request is not updating statistics is released' $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Claim with no progress whose request is not updating statistics is released' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally { Stop-QueueHolder $holder }

    # The other side of the same rule: a session that is still connected but no
    # longer running the request that made the claim has abandoned it, and the
    # no-progress timeout must still hand its tables to the next worker.
    $holder=$null
    try {
        Reset-QueueClaims $queueId
        Set-StatsStale $databaseName
        $mark=Get-Mark
        $holder=Start-QueueHolder -QueueId $queueId -Mode Busy -TableCount 2
        $edit=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET LastStatCompletedAt=DATEADD(MINUTE,-60,SYSDATETIME()) WHERE QueueID=$queueId AND SessionID=$($holder.SessionId) AND TableEndTime IS NULL; SELECT changed=@@ROWCOUNT;"
        if($edit.ExitCode -or [int]$edit.DataSet.Tables[$edit.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 2){throw 'Could not age the heartbeat on both abandoned tables.'}
        $worker=Invoke-Worker $databaseName
        $counts=Get-Counts $databaseName $mark
        $updates=[int](($counts|Measure-Object -Property update_count -Sum).Sum)
        $updatedOnce=[int]@($counts|Where-Object{[int]$_.update_count -eq 1}).Count
        $after=Invoke-Sql -Db $maintenanceName -Query "SELECT unfinished=COUNT(*) FROM dbo.QueueStatistic WHERE QueueID=$queueId AND TableEndTime IS NULL;"
        if($after.ExitCode){throw 'Could not read the queue rows after the worker.'}
        $unfinished=[int]$after.DataSet.Tables[0].Rows[0]['unfinished']
        $actual=[ordered]@{status=$worker.Summary.Status;status_message=$worker.Summary.StatusMessage;return_code=$worker.ReturnCode;stats_processed=$worker.Summary.StatsProcessed;warnings_codes=$worker.Summary.WarningsCodes;updates=$updates;updated_once=$updatedOnce;unfinished_rows=$unfinished;holder_session=$holder.SessionId;holder_setup_attempt=$holder.SetupAttempt;holder_exact_active_requests=$holder.ExactActiveRequests}
        $ok=$updates -eq 12 -and $updatedOnce -eq 12 -and $unfinished -eq 0 -and
            [string]$worker.Summary.Status -eq 'SUCCESS' -and $worker.ReturnCode -eq 0
        Add-Result 'Abandoned claim of a connected session is released after the timeout' $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Abandoned claim of a connected session is released after the timeout' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally { Stop-QueueHolder $holder }

    $holder=$null
    try {
        Reset-QueueClaims $queueId
        Set-StatsStale $databaseName
        $mark=Get-Mark
        $holder=Start-QueueHolder -QueueId $queueId -Mode Running -TableCount 1
        $worker=Invoke-Worker $databaseName 0 -FireInfoMessageOnUserErrors
        $counts=Get-Counts $databaseName $mark
        $updates=[int](($counts|Measure-Object -Property update_count -Sum).Sum)
        $remaining=[int]$worker.Summary.StatsRemaining
        $remainingLog=Get-RemainingCommandLog $mark
        $logTables=@($remainingLog.Items|ForEach-Object{[string]$_.Tbl}|Sort-Object -Unique)
        $loggedStats=[int](($remainingLog.Items|Measure-Object -Property StatsCount -Sum).Sum)
        $logOk=$remainingLog.Summary.Count -eq 1 -and [string]$remainingLog.Summary[0].Kind -eq 'TABLE' -and
            [int]$remainingLog.Summary[0].TotalRemaining -eq 8 -and [int]$remainingLog.Summary[0].Listed -eq 2 -and
            [int]$remainingLog.Summary[0].Truncated -eq 0 -and $remainingLog.Items.Count -eq 2 -and $loggedStats -eq 8 -and
            $logTables.Count -eq 2 -and $logTables -contains 'Orders' -and $logTables -contains 'OrderArchive' -and $logTables -notcontains 'Customers'
        $actual=[ordered]@{status=$worker.Summary.Status;status_message=$worker.Summary.StatusMessage;return_code=$worker.ReturnCode;stats_found=$worker.Summary.StatsFound;stats_processed=$worker.Summary.StatsProcessed;stats_remaining=$remaining;warnings_codes=$worker.Summary.WarningsCodes;updates=$updates;remaining_log_rows=$remainingLog.Summary.Count;remaining_log_kind=if($remainingLog.Summary.Count){[string]$remainingLog.Summary[0].Kind}else{$null};remaining_log_total=if($remainingLog.Summary.Count){[int]$remainingLog.Summary[0].TotalRemaining}else{$null};remaining_log_stats=$loggedStats;remaining_log_tables=$logTables;holder_session=$holder.SessionId;holder_setup_attempt=$holder.SetupAttempt;holder_exact_active_requests=$holder.ExactActiveRequests}
        $expectedMessage="SILENT NO-OP: $($worker.Summary.StatsFound) stat(s) discovered, 0 processed (TIME_LIMIT); other parallel workers hold some unfinished tables; $remaining unfinished stat(s) are not held by active peers"
        $ok=$updates -eq 0 -and $remaining -eq 8 -and [string]$worker.Summary.Status -eq 'ERROR' -and $worker.ReturnCode -eq 2 -and
            [string]$worker.Summary.WarningsCodes -match '(^|\|)QUEUE_HELD_BY_PEERS($|\|)' -and
            [string]$worker.Summary.WarningsCodes -match '(^|\|)SILENT_NOOP($|\|)' -and
            [string]$worker.Summary.StatusMessage -eq $expectedMessage -and $logOk
        Add-Result 'Peer-held and unclaimed work are both described' $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Peer-held and unclaimed work are both described' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally { Stop-QueueHolder $holder }

    foreach($mode in @('Running','Idle','Busy')) {
        $holder=$null
        try {
            Reset-QueueClaims $queueId
            Set-StatsStale $databaseName
            $mark=Get-Mark
            $holder=Start-QueueHolder -QueueId $queueId -Mode $mode
            $worker=Invoke-Worker $databaseName -FireInfoMessageOnUserErrors
            $counts=Get-Counts $databaseName $mark
            $updates=[int](($counts|Measure-Object -Property update_count -Sum).Sum)
            $actual=[ordered]@{status=$worker.Summary.Status;status_message=$worker.Summary.StatusMessage;return_code=$worker.ReturnCode;stats_found=$worker.Summary.StatsFound;stats_processed=$worker.Summary.StatsProcessed;stats_remaining=$worker.Summary.StatsRemaining;warnings_codes=$worker.Summary.WarningsCodes;updates=$updates;holder_session=$holder.SessionId;holder_mode=$mode;holder_setup_attempt=$holder.SetupAttempt;holder_exact_active_requests=$holder.ExactActiveRequests}
            $evidence[($mode.ToLowerInvariant()+'_holder')]=$actual
            if($mode -eq 'Running') {
                $ok=$updates -eq 0 -and [string]$worker.Summary.Status -eq 'SUCCESS' -and $worker.ReturnCode -eq 0 -and
                    [string]$worker.Summary.WarningsCodes -match '(^|\|)QUEUE_HELD_BY_PEERS($|\|)' -and [int]$worker.Summary.StatsRemaining -eq 0 -and
                    [string]$worker.Summary.StatusMessage -eq 'Other parallel workers hold all remaining tables; this worker updated nothing'
                Add-Result 'Active peer requests report QUEUE_HELD_BY_PEERS without updates' $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
            } else {
                $ok=$updates -eq 0 -and [string]$worker.Summary.Status -eq 'ERROR' -and $worker.ReturnCode -eq 2 -and
                    [string]$worker.Summary.WarningsCodes -match '(^|\|)SILENT_NOOP($|\|)' -and [int]$worker.Summary.StatsRemaining -gt 0
                $name=if($mode -eq 'Idle'){'Idle peer sessions remain SILENT_NOOP'}else{'Peer sessions busy on a later request remain SILENT_NOOP'}
                Add-Result $name $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
            }
        } catch {
            Add-Result "$mode peer-holder state is classified correctly" 'FAIL' $_.Exception.Message.Replace($Password,'***')
        } finally { Stop-QueueHolder $holder }
    }

    foreach($mode in @('Busy','Idle')) {
        $holder=$null
        try {
            $queueId=Ensure-CompletedQueue -Database $databaseName -QueueId $queueId
            Reset-QueueClaims $queueId
            Set-StatsStale $databaseName
            $mark=Get-Mark
            $holder=Start-QueueHolder -QueueId $queueId -Mode $mode -TableCount 3
            $edit=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET TableStartTime=DATEADD(millisecond,-1,CONVERT(datetime2(7),ClaimLoginTime)) WHERE QueueID=$queueId AND SessionID=$($holder.SessionId); SELECT changed=@@ROWCOUNT;"
            if($edit.ExitCode -or [int]$edit.DataSet.Tables[$edit.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 3){throw 'Could not set the pre-login claim time for all held tables.'}
            $before=Invoke-Sql -Db $maintenanceName -Query "SELECT total=COUNT(*),unfinished=ISNULL(SUM(CASE WHEN TableEndTime IS NULL THEN 1 ELSE 0 END),0) FROM dbo.QueueStatistic WHERE QueueID=$queueId;"
            if($before.ExitCode -or [int]$before.DataSet.Tables[0].Rows[0]['total'] -ne 3){throw 'The pre-login claim fixture did not retain all three queue rows.'}
            $worker=Invoke-Worker $databaseName -FireInfoMessageOnUserErrors
            $counts=Get-Counts $databaseName $mark
            $updates=[int](($counts|Measure-Object -Property update_count -Sum).Sum)
            $after=Invoke-Sql -Db $maintenanceName -Query "SELECT total=COUNT(*),unfinished=ISNULL(SUM(CASE WHEN TableEndTime IS NULL THEN 1 ELSE 0 END),0) FROM dbo.QueueStatistic WHERE QueueID=$queueId;"
            if($after.ExitCode){throw "Could not read queue rows after the $mode pre-login claim case."}
            $actual=[ordered]@{holder_mode=$mode;holder_session=$holder.SessionId;holder_setup_attempt=$holder.SetupAttempt;holder_exact_active_requests=$holder.ExactActiveRequests;status=$worker.Summary.Status;return_code=$worker.ReturnCode;warnings_codes=$worker.Summary.WarningsCodes;updates=$updates;queue_rows_before=[int]$before.DataSet.Tables[0].Rows[0]['total'];queue_rows_after=[int]$after.DataSet.Tables[0].Rows[0]['total'];unfinished_after=[int]$after.DataSet.Tables[0].Rows[0]['unfinished']}
            $ok=[int]$actual.queue_rows_before -eq 3 -and [int]$actual.queue_rows_after -eq 3 -and
                [int]$actual.unfinished_after -eq 3 -and [int]$actual.updates -eq 0 -and
                [string]$worker.Summary.WarningsCodes -notmatch '(^|\|)QUEUE_ALREADY_SATISFIED($|\|)'
            $name=if($mode -eq 'Busy'){'Connected busy peer with pre-login claims preserves the queue'}else{'Connected idle peer with pre-login claims preserves the queue'}
            Add-Result $name $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
        } catch {
            $name=if($mode -eq 'Busy'){'Connected busy peer with pre-login claims preserves the queue'}else{'Connected idle peer with pre-login claims preserves the queue'}
            Add-Result $name 'FAIL' $_.Exception.Message.Replace($Password,'***')
        } finally { Stop-QueueHolder $holder }
    }

    try {
        $queueId=Ensure-CompletedQueue -Database $databaseName -QueueId $queueId
        Reset-QueueClaims $queueId
        Set-StatsStale $databaseName
        $mark=Get-Mark
        $deadSession=Set-DeadQueueOwner $queueId
        $worker=Invoke-Worker $databaseName
        $counts=Get-Counts $databaseName $mark
        $updates=[int](($counts|Measure-Object -Property update_count -Sum).Sum)
        $updatedOnce=[int]@($counts|Where-Object{[int]$_.update_count -eq 1}).Count
        $duplicates=[int]@($counts|Where-Object{[int]$_.update_count -gt 1}).Count
        $after=Invoke-Sql -Db $maintenanceName -Query "SELECT total=COUNT(*),unfinished=ISNULL(SUM(CASE WHEN TableEndTime IS NULL THEN 1 ELSE 0 END),0) FROM dbo.QueueStatistic WHERE QueueID=$queueId;"
        if($after.ExitCode){throw 'Could not read killed-run recovery queue state.'}
        $fullRecovery=$updates -eq 12 -and $updatedOnce -eq 12 -and $duplicates -eq 0 -and [string]$worker.Summary.Status -eq 'SUCCESS' -and $worker.ReturnCode -eq 0
        $nonSuccess=[string]$worker.Summary.Status -ne 'SUCCESS' -or $worker.ReturnCode -ne 0
        $ok=$fullRecovery -or $nonSuccess
        $actual=[ordered]@{dead_session_id=$deadSession;queue_rows_before=3;unfinished_before=3;status=$worker.Summary.Status;status_message=$worker.Summary.StatusMessage;return_code=$worker.ReturnCode;warnings_codes=$worker.Summary.WarningsCodes;updates=$updates;updated_once=$updatedOnce;duplicates=$duplicates;queue_rows_after=[int]$after.DataSet.Tables[0].Rows[0]['total'];unfinished_after=[int]$after.DataSet.Tables[0].Rows[0]['unfinished'];accepted_outcome=if($fullRecovery){'all 12 stale stats updated exactly once'}elseif($nonSuccess){'non-success status'}else{'false success with incomplete updates'}}
        Add-Result 'Killed-run recovery never reports success without completing stale work' $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Killed-run recovery never reports success without completing stale work' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    }

    try {
        Set-StatsStale $databaseName
        $priorMark=Get-Mark
        $prior=Invoke-Worker $databaseName
        $priorCounts=Get-Counts $databaseName $priorMark
        $priorUpdates=[int](($priorCounts|Measure-Object -Property update_count -Sum).Sum)
        if($priorUpdates -ne 12 -or @($priorCounts|Where-Object{[int]$_.update_count -ne 1}).Count -ne 0 -or [string]$prior.Summary.Status -ne 'SUCCESS' -or $prior.ReturnCode -ne 0){throw 'Could not prepare a fully updated carried-over queue.'}
        $q=Invoke-Sql -Db $maintenanceName -Query "SELECT TOP(1) QueueID FROM dbo.Queue WHERE Parameters LIKE N'%$databaseName%' ORDER BY QueueID DESC;"
        if($q.ExitCode -or $q.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the fully updated queue.'}
        $queueId=[int]$q.DataSet.Tables[0].Rows[0]['QueueID']
        $deadSession=Set-DeadQueueOwner $queueId
        $before=Invoke-Sql -Db $maintenanceName -Query "SELECT total=COUNT(*),unfinished=ISNULL(SUM(CASE WHEN TableEndTime IS NULL THEN 1 ELSE 0 END),0) FROM dbo.QueueStatistic WHERE QueueID=$queueId;"
        if($before.ExitCode -or [int]$before.DataSet.Tables[0].Rows[0]['total'] -ne 3 -or [int]$before.DataSet.Tables[0].Rows[0]['unfinished'] -ne 3){throw 'True recovery did not begin with three carried-over unfinished rows.'}
        $mark=Get-Mark
        $worker=Invoke-Worker $databaseName
        $counts=Get-Counts $databaseName $mark
        $updates=[int](($counts|Measure-Object -Property update_count -Sum).Sum)
        $after=Invoke-Sql -Db $maintenanceName -Query "SELECT total=COUNT(*),ended=ISNULL(SUM(CASE WHEN TableEndTime IS NOT NULL THEN 1 ELSE 0 END),0),unfinished=ISNULL(SUM(CASE WHEN TableEndTime IS NULL THEN 1 ELSE 0 END),0) FROM dbo.QueueStatistic WHERE QueueID=$queueId;"
        if($after.ExitCode){throw 'Could not read true-recovery queue state.'}
        $ok=[string]$worker.Summary.Status -eq 'SUCCESS' -and $worker.ReturnCode -eq 0 -and
            [string]$worker.Summary.WarningsCodes -match '(^|\|)QUEUE_ALREADY_SATISFIED($|\|)' -and
            $updates -eq 0 -and [int]$after.DataSet.Tables[0].Rows[0]['total'] -eq [int]$before.DataSet.Tables[0].Rows[0]['total'] -and
            [int]$after.DataSet.Tables[0].Rows[0]['ended'] -eq 3 -and [int]$after.DataSet.Tables[0].Rows[0]['unfinished'] -eq 0 -and
            @($worker.Messages|Where-Object{$_ -match 'Claimed queue leadership'}).Count -eq 0
        $actual=[ordered]@{dead_session_id=$deadSession;prior_status=$prior.Summary.Status;prior_updates=$priorUpdates;status=$worker.Summary.Status;status_message=$worker.Summary.StatusMessage;return_code=$worker.ReturnCode;warnings_codes=$worker.Summary.WarningsCodes;updates=$updates;queue_rows_before=[int]$before.DataSet.Tables[0].Rows[0]['total'];unfinished_before=[int]$before.DataSet.Tables[0].Rows[0]['unfinished'];queue_rows_after=[int]$after.DataSet.Tables[0].Rows[0]['total'];ended_after=[int]$after.DataSet.Tables[0].Rows[0]['ended'];unfinished_after=[int]$after.DataSet.Tables[0].Rows[0]['unfinished'];claimed_leadership_message=[bool](@($worker.Messages|Where-Object{$_ -match 'Claimed queue leadership'}).Count)}
        Add-Result 'Verified carried-over updates drain as QUEUE_ALREADY_SATISFIED' $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Verified carried-over updates drain as QUEUE_ALREADY_SATISFIED' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    }

    $holder=$null
    try {
        $limitTables='dbo.Orders,dbo.Customers,dbo.OrderArchive'
        Set-StatsStale $databaseName
        $firstWorker=Invoke-Worker $databaseName -BatchLimit 1 -Preset 'OLTP_LIGHT' -Tables $limitTables
        if([int]$firstWorker.Summary.StatsProcessed -ne 1){
            throw "The batch-limit setup did not leave a partially processed parallel queue: status=$($firstWorker.Summary.Status), processed=$($firstWorker.Summary.StatsProcessed), remaining=$($firstWorker.Summary.StatsRemaining), stop=$($firstWorker.Summary.StopReason), warnings=$($firstWorker.Summary.WarningsCodes)."
        }
        $limitQueue=Invoke-Sql -Db $maintenanceName -Query "SELECT TOP(1) QueueID FROM dbo.Queue WHERE Parameters LIKE N'%$databaseName%' AND Parameters LIKE N'%@Tables=$limitTables%' ORDER BY QueueID DESC;"
        if($limitQueue.ExitCode -or $limitQueue.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the fresh batch-limit queue.'}
        $limitQueueId=[int]$limitQueue.DataSet.Tables[0].Rows[0]['QueueID']
        Reset-QueueClaims $limitQueueId
        Set-StatsStale $databaseName
        $holder=Start-QueueHolder -QueueId $limitQueueId -Mode Running -TableCount 1
        $mark=Get-Mark
        $worker=Invoke-Worker -Database $databaseName -TimeLimit 5 -Preset 'OLTP_LIGHT' -Tables $limitTables
        $remainingLog=Get-RemainingCommandLog $mark
        $heldRow=Invoke-Sql -Db $maintenanceName -Query "SELECT TOP(1) ObjectName FROM dbo.QueueStatistic WHERE QueueID=$limitQueueId AND SessionID=$($holder.SessionId) AND TableEndTime IS NULL;"
        if($heldRow.ExitCode -or $heldRow.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the active peer-held table.'}
        $heldTable=[string]$heldRow.DataSet.Tables[0].Rows[0]['ObjectName']
        $logTables=@($remainingLog.Items|ForEach-Object{[string]$_.Tbl}|Sort-Object -Unique)
        $loggedStats=[int](($remainingLog.Items|Measure-Object -Property StatsCount -Sum).Sum)
        $remaining=[int]$worker.Summary.StatsRemaining
        $actual=[ordered]@{status=$worker.Summary.Status;status_message=$worker.Summary.StatusMessage;stop_reason=$worker.Summary.StopReason;return_code=$worker.ReturnCode;stats_found=$worker.Summary.StatsFound;stats_processed=$worker.Summary.StatsProcessed;stats_remaining=$remaining;warnings_codes=$worker.Summary.WarningsCodes;held_table=$heldTable;holder_exact_active_requests=$holder.ExactActiveRequests;holder_setup_attempt=$holder.SetupAttempt;remaining_log_rows=$remainingLog.Summary.Count;remaining_log_kind=if($remainingLog.Summary.Count){[string]$remainingLog.Summary[0].Kind}else{$null};remaining_log_total=if($remainingLog.Summary.Count){[int]$remainingLog.Summary[0].TotalRemaining}else{$null};remaining_log_stats=$loggedStats;remaining_log_tables=$logTables}
        $messagePattern='^Other parallel workers hold some unfinished tables; this worker updated \d+ statistic\(s\); \d+ stat\(s\) remain unheld \(TIME_LIMIT\)$'
        $ok=[int]$worker.Summary.StatsProcessed -gt 0 -and $remaining -gt 0 -and [string]$worker.Summary.Status -eq 'WARNING' -and
            [string]$worker.Summary.StopReason -eq 'TIME_LIMIT' -and [string]$worker.Summary.WarningsCodes -match '(^|\|)QUEUE_HELD_BY_PEERS($|\|)' -and
            [string]$worker.Summary.StatusMessage -match $messagePattern -and $remainingLog.Summary.Count -eq 1 -and
            [string]$remainingLog.Summary[0].Kind -eq 'TABLE' -and [int]$remainingLog.Summary[0].TotalRemaining -eq $remaining -and
            [int]$remainingLog.Summary[0].Listed -eq $remainingLog.Items.Count -and $loggedStats -eq $remaining -and
            $logTables -notcontains $heldTable
        Add-Result 'Mixed peer-held and unclaimed work includes the stop reason' $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Mixed peer-held and unclaimed work includes the stop reason' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally { Stop-QueueHolder $holder }

    try {
        Set-StatsStale $databaseName
        $mark=Get-Mark
        $worker=Invoke-Worker -Database $databaseName -TimeLimit 5 -Preset 'OLTP_LIGHT' -Tables 'dbo.Orders'
        $counts=Get-Counts $databaseName $mark
        $orders=@($counts|Where-Object{[string]$_.ObjectName -eq 'Orders'})
        $updatedNames=@($orders|Where-Object{[int]$_.update_count -gt 0}|ForEach-Object{[string]$_.StatisticsName}|Sort-Object)
        $allOrderNames=@('ix_Orders_a','ix_Orders_b','st_Orders_c','st_Orders_d','st_Orders_e')
        $expectedNames=@($allOrderNames|Where-Object{$_ -notin $updatedNames}|Sort-Object)
        $remainingLog=Get-RemainingCommandLog $mark
        $loggedNames=@($remainingLog.Items|ForEach-Object{[string]$_.Stat}|Sort-Object)
        $remaining=[int]$worker.Summary.StatsRemaining
        $actual=[ordered]@{status=$worker.Summary.Status;status_message=$worker.Summary.StatusMessage;stop_reason=$worker.Summary.StopReason;return_code=$worker.ReturnCode;stats_found=$worker.Summary.StatsFound;stats_processed=$worker.Summary.StatsProcessed;stats_remaining=$remaining;updated_order_stats=$updatedNames;remaining_log_rows=$remainingLog.Summary.Count;remaining_log_kind=if($remainingLog.Summary.Count){[string]$remainingLog.Summary[0].Kind}else{$null};remaining_log_total=if($remainingLog.Summary.Count){[int]$remainingLog.Summary[0].TotalRemaining}else{$null};remaining_log_names=$loggedNames}
        $ok=$updatedNames.Count -ge 1 -and $updatedNames.Count -lt 5 -and [string]$worker.Summary.StopReason -eq 'TIME_LIMIT' -and
            [int]$worker.Summary.StatsFound -eq 5 -and $remaining -eq (5-$updatedNames.Count) -and
            $remainingLog.Summary.Count -eq 1 -and [string]$remainingLog.Summary[0].Kind -eq 'STAT' -and
            [int]$remainingLog.Summary[0].TotalRemaining -eq $remaining -and [int]$remainingLog.Summary[0].Listed -eq $remaining -and
            [int]$remainingLog.Summary[0].Truncated -eq 0 -and $loggedNames.Count -eq $remaining -and
            (($loggedNames -join '|') -eq ($expectedNames -join '|'))
        Add-Result 'Time limit mid-table keeps the remaining-stat log exact' $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Time limit mid-table keeps the remaining-stat log exact' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    }

    $batchDatabaseName='ParallelBatchRemaining_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $batchMaintenanceName='ParallelBatchRemainingHarness_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $batchDatabaseCreated=$false;$batchMaintenanceCreated=$false
    try {
        $createBatchDb=Invoke-Sql -Query "CREATE DATABASE [$batchDatabaseName]; ALTER DATABASE [$batchDatabaseName] SET AUTO_UPDATE_STATISTICS OFF; ALTER DATABASE [$batchDatabaseName] SET AUTO_CREATE_STATISTICS OFF;"
        if($createBatchDb.ExitCode){throw "Could not create isolated batch-count database: $($createBatchDb.Error)"}
        $batchDatabaseCreated=$true
        New-MaintenanceDatabase $batchMaintenanceName;$batchMaintenanceCreated=$true
        $batchColumnDdl=(1..12|ForEach-Object{',c{0:D2} int NOT NULL' -f $_}) -join ''
        $batchStatsDdl=(1..12|ForEach-Object{"CREATE STATISTICS st_Batch_{0:D2} ON dbo.BatchWork(c{0:D2});" -f $_}) -join "`n"
        $batchModifyDml=(1..12|ForEach-Object{'c{0:D2}=c{0:D2}+1' -f $_}) -join ','
        $batchStage=Invoke-Sql -Db $batchDatabaseName -Query @"
CREATE TABLE dbo.BatchPrior(id int NOT NULL,c int NOT NULL);
INSERT dbo.BatchPrior(id,c) SELECT TOP(5000) CONVERT(int,ROW_NUMBER() OVER(ORDER BY (SELECT NULL))),1 FROM sys.all_objects AS x CROSS JOIN sys.all_objects AS y;
CREATE STATISTICS st_BatchPrior ON dbo.BatchPrior(c);
UPDATE STATISTICS dbo.BatchPrior WITH FULLSCAN;
UPDATE dbo.BatchPrior SET c=c+1 WHERE id<=1000;
CREATE TABLE dbo.BatchWork(id int NOT NULL$batchColumnDdl);
INSERT dbo.BatchWork(id$((1..12|ForEach-Object{',c{0:D2}' -f $_}) -join ''))
SELECT TOP(5000) CONVERT(int,ROW_NUMBER() OVER(ORDER BY (SELECT NULL)))$((1..12|ForEach-Object{',1' }) -join '')
FROM sys.all_objects AS x CROSS JOIN sys.all_objects AS y;
$batchStatsDdl
UPDATE dbo.BatchWork SET $batchModifyDml WHERE id<=1000;
"@
        if($batchStage.ExitCode){throw "Could not stage the exact 12-statistic batch fixture: $($batchStage.Error)"}
        $limitTables='dbo.BatchPrior,dbo.BatchWork'
        $seed=Invoke-Worker -Database $batchDatabaseName -BatchLimit 1 -Preset 'OLTP_LIGHT' -Tables $limitTables -MaintenanceDatabase $batchMaintenanceName
        if([int]$seed.Summary.StatsProcessed -ne 1){throw "The batch-count setup did not seed a partial queue: status=$($seed.Summary.Status), processed=$($seed.Summary.StatsProcessed), remaining=$($seed.Summary.StatsRemaining)."}
        $queueResult=Invoke-Sql -Db $batchMaintenanceName -Query "SELECT TOP(1) QueueID FROM dbo.Queue WHERE Parameters LIKE N'%$batchDatabaseName%' AND Parameters LIKE N'%@Tables=$limitTables%' ORDER BY QueueID DESC;"
        if($queueResult.ExitCode -or $queueResult.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the seeded batch-count queue.'}
        $batchQueueId=[int]$queueResult.DataSet.Tables[0].Rows[0]['QueueID']
        $seedState=Invoke-Sql -Db $batchMaintenanceName -Query "SELECT ObjectName,StatsCount,StatsUpdated,StatsFailed,StatsSkipped,TableEndTime FROM dbo.QueueStatistic WHERE QueueID=$batchQueueId ORDER BY TablePriority;"
        if($seedState.ExitCode -or $seedState.DataSet.Tables[0].Rows.Count -ne 2){throw 'The batch test did not create two queue rows.'}
        $seedRows=@($seedState.DataSet.Tables[0].Rows);$priorSeed=@($seedRows|Where-Object{[string]$_['ObjectName'] -eq 'BatchPrior'})[0];$workSeed=@($seedRows|Where-Object{[string]$_['ObjectName'] -eq 'BatchWork'})[0]
        if(-not $priorSeed -or -not $workSeed -or $priorSeed['TableEndTime'] -eq [DBNull]::Value -or [int]$priorSeed['StatsUpdated'] -ne 1 -or $workSeed['TableEndTime'] -ne [DBNull]::Value){throw 'Batch setup did not complete the first table and leave the second table open.'}
        $null=Set-DeadQueueOwner $batchQueueId -ExpectedRows 2 -MaintenanceDatabase $batchMaintenanceName
        $restorePrior=Invoke-Sql -Db $batchMaintenanceName -Query "UPDATE dbo.QueueStatistic SET TableEndTime=SYSDATETIME(),SessionID=NULL,RequestID=NULL,RequestStartTime=NULL,ClaimLoginTime=NULL,StatsUpdated=1,StatsFailed=0,StatsSkipped=0 WHERE QueueID=$batchQueueId AND ObjectName=N'BatchPrior'; SELECT changed=@@ROWCOUNT;"
        if($restorePrior.ExitCode -or [int]$restorePrior.DataSet.Tables[$restorePrior.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 1){throw 'Could not preserve the completed first table in the batch fixture.'}
        $null=Invoke-Sql -Db $batchDatabaseName -Query 'UPDATE dbo.BatchWork SET c01=c01+1,c02=c02+1,c03=c03+1,c04=c04+1,c05=c05+1,c06=c06+1,c07=c07+1,c08=c08+1,c09=c09+1,c10=c10+1,c11=c11+1,c12=c12+1 WHERE id<=1000;'
        $markResult=Invoke-Sql -Db $batchMaintenanceName -Query 'SELECT mark=ISNULL(MAX(ID),0) FROM dbo.CommandLog;'
        if($markResult.ExitCode){throw 'Could not mark the batch-count CommandLog.'}
        $mark=[long]$markResult.DataSet.Tables[0].Rows[0]['mark']
        $worker=Invoke-Worker -Database $batchDatabaseName -BatchLimit 2 -Preset 'OLTP_LIGHT' -Tables $limitTables -MaintenanceDatabase $batchMaintenanceName
        $end=Get-EndSummary $mark $batchMaintenanceName
        $queueState=Invoke-Sql -Db $batchMaintenanceName -Query "SELECT ObjectName,StatsCount,StatsUpdated,StatsFailed,StatsSkipped,TableEndTime FROM dbo.QueueStatistic WHERE QueueID=$batchQueueId;"
        if($queueState.ExitCode -or $queueState.DataSet.Tables[0].Rows.Count -ne 2){throw 'Could not read both batch-count queue rows.'}
        $queueRows=@($queueState.DataSet.Tables[0].Rows);$queueStatsTotal=[int](($queueRows|Measure-Object -Property StatsCount -Sum).Sum);$savedDone=0
        foreach($row in $queueRows){$savedDone += [int]$row['StatsUpdated']+[int]$row['StatsFailed']+[int]$row['StatsSkipped']}
        $expectedRemaining=$queueStatsTotal-$savedDone-[int]$worker.Summary.StatsProcessed-[int]$worker.Summary.StatsFailed-[int]$worker.Summary.StatsSkipped
        $outputRemaining=$worker.Output.StatsRemainingOut
        $endRemaining=if($end['EndRows'] -eq [DBNull]::Value){$null}else{[int]$end['StatsRemaining']}
        $priorRow=@($queueRows|Where-Object{[string]$_['ObjectName'] -eq 'BatchPrior'})[0];$workRow=@($queueRows|Where-Object{[string]$_['ObjectName'] -eq 'BatchWork'})[0]
        $queueEnded=$workRow['TableEndTime'] -ne [DBNull]::Value
        $actual=[ordered]@{status=$worker.Summary.Status;stop_reason=$worker.Summary.StopReason;stats_found=$worker.Summary.StatsFound;stats_processed=$worker.Summary.StatsProcessed;stats_failed=$worker.Summary.StatsFailed;stats_skipped=$worker.Summary.StatsSkipped;queue_stats_total=$queueStatsTotal;saved_done=$savedDone;prior_table_ended=$priorRow['TableEndTime'] -ne [DBNull]::Value;prior_table_updated=[int]$priorRow['StatsUpdated'];work_table_stats_count=[int]$workRow['StatsCount'];work_table_updated=[int]$workRow['StatsUpdated'];work_table_failed=[int]$workRow['StatsFailed'];work_table_skipped=[int]$workRow['StatsSkipped'];queue_ended=$queueEnded;expected_remaining=$expectedRemaining;summary_remaining=$worker.Summary.StatsRemaining;end_rows=[long]$end['EndRows'];end_remaining=$endRemaining;output_remaining=$outputRemaining}
        $ok=[string]$worker.Summary.StopReason -eq 'BATCH_LIMIT' -and [int]$worker.Summary.StatsProcessed -eq 2 -and
            $queueStatsTotal -eq 13 -and $savedDone -eq 1 -and $priorRow['TableEndTime'] -ne [DBNull]::Value -and [int]$priorRow['StatsUpdated'] -eq 1 -and [int]$workRow['StatsCount'] -eq 12 -and $expectedRemaining -eq 10 -and -not $queueEnded -and [int]$worker.Summary.StatsRemaining -eq $expectedRemaining -and
            [long]$end['EndRows'] -eq 1 -and $endRemaining -eq $expectedRemaining -and [int]$outputRemaining -eq $expectedRemaining
        Add-Result 'Batch-limited queue joiner reports only unfinished statistics' $(if($ok){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Batch-limited queue joiner reports only unfinished statistics' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally {
        if($batchDatabaseCreated){$null=Invoke-Sql -Query "IF DB_ID(N'$batchDatabaseName') IS NOT NULL BEGIN ALTER DATABASE [$batchDatabaseName] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$batchDatabaseName]; END;"}
        if($batchMaintenanceCreated){Remove-MaintenanceDatabase $batchMaintenanceName}
    }

    $skipDatabaseName='ParallelSkipMopUp_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $skipTriggerName='trg_ParallelSkipMopUp_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $skipMaintenanceName='ParallelSkipMopUpHarness_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $skipDatabaseCreated=$false;$skipMaintenanceCreated=$false;$catchMaintenanceCreated=$false;$skipTriggerCreated=$false;$skipWorker=$null
    try {
        $createSkipDb=Invoke-Sql -Query "CREATE DATABASE [$skipDatabaseName]; ALTER DATABASE [$skipDatabaseName] SET AUTO_UPDATE_STATISTICS OFF; ALTER DATABASE [$skipDatabaseName] SET AUTO_CREATE_STATISTICS OFF;"
        if($createSkipDb.ExitCode){throw "Could not create isolated skip/mop-up database: $($createSkipDb.Error)"}
        $skipDatabaseCreated=$true
        New-MaintenanceDatabase $skipMaintenanceName;$skipMaintenanceCreated=$true
        $stage=Invoke-Sql -Db $skipDatabaseName -Query @"
CREATE TABLE dbo.SkipMopUpWork(id int NOT NULL,a int NOT NULL,b int NOT NULL,c int NOT NULL);
INSERT dbo.SkipMopUpWork(id,a,b,c) SELECT TOP(2000) CONVERT(int,ROW_NUMBER() OVER(ORDER BY (SELECT NULL))),1,1,1 FROM sys.all_objects AS x CROSS JOIN sys.all_objects AS y;
CREATE STATISTICS st_SkipMopUp_a ON dbo.SkipMopUpWork(a);
CREATE STATISTICS st_SkipMopUp_b ON dbo.SkipMopUpWork(b);
CREATE STATISTICS st_SkipMopUp_c ON dbo.SkipMopUpWork(c);
UPDATE STATISTICS dbo.SkipMopUpWork WITH FULLSCAN;
UPDATE dbo.SkipMopUpWork SET a=a+1,b=b+1 WHERE id<=1000;
CREATE TABLE dbo.SkipMopUpTriggerState(fired bit NOT NULL);
INSERT dbo.SkipMopUpTriggerState VALUES (0);
"@
        if($stage.ExitCode){throw "Could not stage the skipped-statistic/mop-up fixture: $($stage.Error)"}
        $trigger=Invoke-Sql -Db $skipDatabaseName -Query @"
CREATE TRIGGER [$skipTriggerName] ON DATABASE FOR UPDATE_STATISTICS AS
BEGIN
    SET NOCOUNT ON;
    IF EXISTS (SELECT 1 FROM dbo.SkipMopUpTriggerState WHERE fired=0)
    BEGIN
        UPDATE dbo.SkipMopUpTriggerState SET fired=1;
        DROP STATISTICS dbo.SkipMopUpWork.st_SkipMopUp_b;
        UPDATE dbo.SkipMopUpWork SET c=c+1 WHERE id<=1000;
    END;
END;
"@
        if($trigger.ExitCode){throw "Could not create the deterministic statistics-update fixture trigger: $($trigger.Error)"}
        $skipTriggerCreated=$true
        $markResult=Invoke-Sql -Db $skipMaintenanceName -Query 'SELECT mark=ISNULL(MAX(ID),0) FROM dbo.CommandLog;'
        if($markResult.ExitCode){throw 'Could not mark the skipped-statistic CommandLog.'}
        $mark=[long]$markResult.DataSet.Tables[0].Rows[0]['mark']
        $skipWorker=Invoke-Worker -Database $skipDatabaseName -TimeLimit 300 -Preset 'OLTP_LIGHT' -Tables 'dbo.SkipMopUpWork' -KeepConnection -DebugMode -MopUpPass 'Y' -MaintenanceDatabase $skipMaintenanceName
        $updates=Invoke-Sql -Db $skipMaintenanceName -Query "SELECT StatisticsName,update_count=COUNT_BIG(*) FROM dbo.CommandLog WHERE ID>$mark AND CommandType=N'UPDATE_STATISTICS' AND DatabaseName=N'$skipDatabaseName' GROUP BY StatisticsName;"
        $state=Invoke-Sql -Db $skipDatabaseName -Query "SELECT trigger_fired=(SELECT fired FROM dbo.SkipMopUpTriggerState),dropped_stat=CASE WHEN EXISTS(SELECT 1 FROM sys.stats WHERE object_id=OBJECT_ID(N'dbo.SkipMopUpWork') AND name=N'st_SkipMopUp_b') THEN 0 ELSE 1 END,c_modifications=ISNULL((SELECT modification_counter FROM sys.dm_db_stats_properties(OBJECT_ID(N'dbo.SkipMopUpWork'),(SELECT stats_id FROM sys.stats WHERE object_id=OBJECT_ID(N'dbo.SkipMopUpWork') AND name=N'st_SkipMopUp_c'))),-1);"
        $queueState=Invoke-Sql -Db $skipMaintenanceName -Query "SELECT rows=COUNT_BIG(*),open_claims=COALESCE(SUM(CASE WHEN TableStartTime IS NOT NULL AND TableEndTime IS NULL THEN 1 ELSE 0 END),0),unfinished=COALESCE(SUM(CASE WHEN TableEndTime IS NULL THEN 1 ELSE 0 END),0) FROM dbo.QueueStatistic;"
        if($updates.ExitCode -or $state.ExitCode -or $queueState.ExitCode){throw 'Could not read skipped-statistic, mop-up, and queue state evidence.'}
        $updateRows=@($updates.DataSet.Tables[0].Rows)
        $statUpdateRows=@($updateRows|Where-Object{[string]$_.StatisticsName -in @('st_SkipMopUp_a','st_SkipMopUp_b','st_SkipMopUp_c')})
        $allUpdates=[int64](($statUpdateRows|Measure-Object -Property update_count -Sum).Sum)
        $cUpdated=[int]@($statUpdateRows|Where-Object{[string]$_.StatisticsName -eq 'st_SkipMopUp_c' -and [int]$_.update_count -eq 1}).Count
        $openClaims=[int]$queueState.DataSet.Tables[0].Rows[0]['open_claims']
        $precheckActual=[ordered]@{status=$skipWorker.Summary.Status;stop_reason=$skipWorker.Summary.StopReason;stats_processed=$skipWorker.Summary.StatsProcessed;stats_skipped=$skipWorker.Summary.StatsSkipped;stats_remaining=$skipWorker.Summary.StatsRemaining;return_code=$skipWorker.ReturnCode;trigger_fired=[int]$state.DataSet.Tables[0].Rows[0]['trigger_fired'];dropped_stat=[int]$state.DataSet.Tables[0].Rows[0]['dropped_stat'];updates=@($updateRows|ForEach-Object{@{stat=$_.StatisticsName;count=[int]$_.update_count}});c_updates=$cUpdated;open_claims=$openClaims;unfinished_rows=[int]$queueState.DataSet.Tables[0].Rows[0]['unfinished']}
        $precheckOk=[int]$state.DataSet.Tables[0].Rows[0]['trigger_fired'] -eq 1 -and [int]$state.DataSet.Tables[0].Rows[0]['dropped_stat'] -eq 1 -and
            $allUpdates -eq 2 -and $cUpdated -eq 1 -and $openClaims -eq 0 -and [int]$skipWorker.Summary.StatsRemaining -eq 0

        $catchStage=Invoke-Sql -Db $skipDatabaseName -Query @"
IF NOT EXISTS (SELECT 1 FROM sys.stats WHERE object_id=OBJECT_ID(N'dbo.SkipMopUpWork') AND name=N'st_SkipMopUp_b')
    CREATE STATISTICS st_SkipMopUp_b ON dbo.SkipMopUpWork(b);
UPDATE dbo.SkipMopUpWork SET a=a+1,b=b+1,c=c+1 WHERE id<=1000;
"@
        if($catchStage.ExitCode){throw 'Could not restage the mid-update TOCTOU case.'}
        $dropTrigger=Invoke-Sql -Db $skipDatabaseName -Query "DROP TRIGGER [$skipTriggerName] ON DATABASE;"
        if($dropTrigger.ExitCode){throw 'Could not replace the pre-execution skip trigger for the mid-update case.'}
        $catchTrigger=Invoke-Sql -Db $skipDatabaseName -Query @"
CREATE TRIGGER [$skipTriggerName] ON DATABASE FOR UPDATE_STATISTICS
AS
BEGIN
    DECLARE @command nvarchar(max)=EVENTDATA().value('(/EVENT_INSTANCE/TSQLCommand/CommandText)[1]','nvarchar(max)');
    IF CHARINDEX(N'st_SkipMopUp_b',@command)>0
        EXEC(N'SELECT * FROM dbo.A1o7MissingObject;');
END;
"@
        if($catchTrigger.ExitCode){throw 'Could not create the recognized missing-object error trigger.'}
        $catchMaintenanceName='ParallelSkipCatchHarness_'+[guid]::NewGuid().ToString('N').Substring(0,8)
        New-MaintenanceDatabase $catchMaintenanceName;$catchMaintenanceCreated=$true
        $catchMarkResult=Invoke-Sql -Db $catchMaintenanceName -Query 'SELECT mark=ISNULL(MAX(ID),0) FROM dbo.CommandLog;'
        if($catchMarkResult.ExitCode){throw 'Could not mark the mid-update TOCTOU CommandLog.'}
        $catchMark=[long]$catchMarkResult.DataSet.Tables[0].Rows[0]['mark']
        $catchWorker=$null;$catchWorkerError=$null
        try {
            $catchWorker=Invoke-Worker -Database $skipDatabaseName -TimeLimit 300 -Preset 'OLTP_LIGHT' -Tables 'dbo.SkipMopUpWork' -MopUpPass 'Y' -MaintenanceDatabase $catchMaintenanceName
        } catch { $catchWorkerError=$_.Exception.Message.Replace($Password,'***') }
        $catchRows=Invoke-Sql -Db $catchMaintenanceName -Query "SELECT q.QueueID,qs.StatsCount,qs.StatsUpdated,qs.StatsFailed,qs.StatsSkipped,qs.TableEndTime FROM dbo.Queue AS q JOIN dbo.QueueStatistic AS qs ON qs.QueueID=q.QueueID WHERE q.Parameters LIKE N'%$skipDatabaseName%' AND qs.DatabaseName=N'$skipDatabaseName' AND qs.ObjectName=N'SkipMopUpWork' ORDER BY q.QueueID DESC;"
        $catchLog=Invoke-Sql -Db $catchMaintenanceName -Query "SELECT rows=COUNT_BIG(*),toctou_rows=COALESCE(SUM(CASE WHEN ErrorMessage LIKE N'TOCTOU_SKIP%' THEN 1 ELSE 0 END),0),toctou_208_rows=COALESCE(SUM(CASE WHEN ErrorMessage LIKE N'TOCTOU_SKIP (error 208)%' THEN 1 ELSE 0 END),0),real_updates=COALESCE(SUM(CASE WHEN ErrorMessage IS NULL OR ErrorMessage NOT LIKE N'TOCTOU_SKIP%' THEN 1 ELSE 0 END),0) FROM dbo.CommandLog WHERE ID>$catchMark AND CommandType=N'UPDATE_STATISTICS' AND DatabaseName=N'$skipDatabaseName';"
        $catchState=Invoke-Sql -Db $skipDatabaseName -Query "SELECT stat_exists=CASE WHEN EXISTS(SELECT 1 FROM sys.stats WHERE object_id=OBJECT_ID(N'dbo.SkipMopUpWork') AND name=N'st_SkipMopUp_b') THEN 1 ELSE 0 END;"
        if($catchRows.ExitCode -or $catchRows.DataSet.Tables[0].Rows.Count -lt 1 -or $catchLog.ExitCode -or $catchState.ExitCode){throw 'Could not read mid-update TOCTOU queue totals.'}
        $catchRow=$catchRows.DataSet.Tables[0].Rows[0];$catchEvidence=$catchLog.DataSet.Tables[0].Rows[0]
        $catchTotal=[int]$catchRow['StatsUpdated']+[int]$catchRow['StatsFailed']+[int]$catchRow['StatsSkipped']
        $catchReturned=$null -ne $catchWorker
        $catchOk=$catchReturned -and [int]$catchState.DataSet.Tables[0].Rows[0]['stat_exists'] -eq 1 -and [int]$catchRow['StatsCount'] -eq 3 -and $catchTotal -eq 3 -and [int]$catchRow['StatsUpdated'] -eq 2 -and [int]$catchRow['StatsFailed'] -eq 0 -and [int]$catchRow['StatsSkipped'] -eq 1 -and $catchRow['TableEndTime'] -ne [DBNull]::Value -and [int]$catchEvidence['toctou_rows'] -eq 1 -and [int]$catchEvidence['toctou_208_rows'] -eq 1 -and [int]$catchEvidence['real_updates'] -eq 2 -and [int]$catchWorker.Summary.StatsProcessed -eq 2 -and [int]$catchWorker.Summary.StatsSkipped -eq 1 -and [int]$catchWorker.Summary.StatsRemaining -eq 0
        $catchSummary=$null
        if($catchReturned){$catchSummary=@{status=$catchWorker.Summary.Status;stats_processed=$catchWorker.Summary.StatsProcessed;stats_skipped=$catchWorker.Summary.StatsSkipped;stats_remaining=$catchWorker.Summary.StatsRemaining}}
        $actual=[ordered]@{pre_execution_skip=$precheckActual;mid_update_skip=@{returned=$catchReturned;worker_error=$catchWorkerError;stat_exists=[int]$catchState.DataSet.Tables[0].Rows[0]['stat_exists'];summary=$catchSummary;queue_stats_count=[int]$catchRow['StatsCount'];queue_stats_updated=[int]$catchRow['StatsUpdated'];queue_stats_failed=[int]$catchRow['StatsFailed'];queue_stats_skipped=[int]$catchRow['StatsSkipped'];queue_total=$catchTotal;queue_ended=$catchRow['TableEndTime'] -ne [DBNull]::Value;commandlog_rows=[int]$catchEvidence['rows'];toctou_rows=[int]$catchEvidence['toctou_rows'];toctou_208_rows=[int]$catchEvidence['toctou_208_rows'];real_updates=[int]$catchEvidence['real_updates']}}
        Add-Result 'Skipped statistic closes its claim before parallel mop-up re-entry' $(if($precheckOk -and $catchOk){'PASS'}else{'FAIL'}) ($actual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Skipped statistic closes its claim before parallel mop-up re-entry' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally {
        if($skipWorker -and $skipWorker.Connection){$skipWorker.Connection.Dispose()}
        if($skipTriggerCreated){$null=Invoke-Sql -Db $skipDatabaseName -Query "DROP TRIGGER [$skipTriggerName] ON DATABASE;"}
        if($skipDatabaseCreated){$null=Invoke-Sql -Query "IF DB_ID(N'$skipDatabaseName') IS NOT NULL BEGIN ALTER DATABASE [$skipDatabaseName] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$skipDatabaseName]; END;"}
        if($catchMaintenanceCreated){Remove-MaintenanceDatabase $catchMaintenanceName}
        if($skipMaintenanceCreated){Remove-MaintenanceDatabase $skipMaintenanceName}
    }

    $serialDatabaseName='SerialToctouSkip_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $serialTriggerName='trg_SerialToctouSkip_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $serialMaintenanceName='SerialToctouSkipHarness_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $serialDatabaseCreated=$false;$serialMaintenanceCreated=$false;$serialTriggerCreated=$false
    try {
        $createSerialDb=Invoke-Sql -Query "CREATE DATABASE [$serialDatabaseName]; ALTER DATABASE [$serialDatabaseName] SET AUTO_UPDATE_STATISTICS OFF; ALTER DATABASE [$serialDatabaseName] SET AUTO_CREATE_STATISTICS OFF;"
        if($createSerialDb.ExitCode){throw "Could not create isolated serial TOCTOU database: $($createSerialDb.Error)"}
        $serialDatabaseCreated=$true
        New-MaintenanceDatabase $serialMaintenanceName;$serialMaintenanceCreated=$true
        $serialStage=Invoke-Sql -Db $serialDatabaseName -Query @"
CREATE TABLE dbo.SerialToctouWork(id int NOT NULL,a int NOT NULL,b int NOT NULL,c int NOT NULL);
INSERT dbo.SerialToctouWork(id,a,b,c) SELECT TOP(2000) CONVERT(int,ROW_NUMBER() OVER(ORDER BY (SELECT NULL))),1,1,1 FROM sys.all_objects AS x CROSS JOIN sys.all_objects AS y;
CREATE STATISTICS st_SerialToctou_a ON dbo.SerialToctouWork(a);
CREATE STATISTICS st_SerialToctou_b ON dbo.SerialToctouWork(b);
CREATE STATISTICS st_SerialToctou_c ON dbo.SerialToctouWork(c);
UPDATE STATISTICS dbo.SerialToctouWork WITH FULLSCAN;
UPDATE dbo.SerialToctouWork SET a=a+1,b=b+1,c=c+1 WHERE id<=1000;
"@
        if($serialStage.ExitCode){throw "Could not stage serial TOCTOU fixture: $($serialStage.Error)"}
        $serialTrigger=Invoke-Sql -Db $serialDatabaseName -Query @"
CREATE TRIGGER [$serialTriggerName] ON DATABASE FOR UPDATE_STATISTICS
AS
BEGIN
    DECLARE @command nvarchar(max)=EVENTDATA().value('(/EVENT_INSTANCE/TSQLCommand/CommandText)[1]','nvarchar(max)');
    IF CHARINDEX(N'st_SerialToctou_b',@command)>0
        EXEC(N'SELECT * FROM dbo.A1o7MissingObject;');
END;
"@
        if($serialTrigger.ExitCode){throw "Could not create serial missing-object trigger: $($serialTrigger.Error)"}
        $serialTriggerCreated=$true
        $serialMark=Get-Mark -MaintenanceDatabase $serialMaintenanceName
        $serialWorker=Invoke-Worker -Database $serialDatabaseName -TimeLimit 300 -Preset 'OLTP_LIGHT' -Tables 'dbo.SerialToctouWork' -Parallel 'N' -MaintenanceDatabase $serialMaintenanceName
        $serialEnd=Get-EndSummary -AfterId $serialMark -MaintenanceDatabase $serialMaintenanceName
        $serialLog=Invoke-Sql -Db $serialMaintenanceName -Query "SELECT toctou_rows=COUNT_BIG(*) FROM dbo.CommandLog WHERE ID>$serialMark AND CommandType=N'UPDATE_STATISTICS' AND DatabaseName=N'$serialDatabaseName' AND ErrorMessage LIKE N'TOCTOU_SKIP (error 208)%';"
        if($serialLog.ExitCode){throw 'Could not read serial TOCTOU log evidence.'}
        $serialActual=[ordered]@{
            status=[string]$serialWorker.Summary.Status
            processed=[int]$serialWorker.Summary.StatsProcessed
            succeeded=[int]$serialWorker.Summary.StatsSucceeded
            skipped=[int]$serialWorker.Summary.StatsSkipped
            vanished=[int]$serialEnd['StatsToctou']
            end_rows=[int]$serialEnd['EndRows']
            end_processed=[int]$serialEnd['StatsProcessed']
            end_succeeded=[int]$serialEnd['StatsSucceeded']
            end_skipped=[int]$serialEnd['StatsSkipped']
            end_vanished=[int]$serialEnd['StatsToctou']
            toctou_log_rows=[int]$serialLog.DataSet.Tables[0].Rows[0]['toctou_rows']
        }
        $serialOk=$serialActual.status -eq 'WARNING' -and $serialActual.processed -eq 2 -and $serialActual.succeeded -eq 2 -and $serialActual.skipped -eq 1 -and $serialActual.vanished -eq 1 -and $serialActual.end_rows -eq 1 -and $serialActual.end_processed -eq 2 -and $serialActual.end_succeeded -eq 2 -and $serialActual.end_skipped -eq 1 -and $serialActual.end_vanished -eq 1 -and $serialActual.toctou_log_rows -eq 1
        Add-Result 'Serial vanished update is counted as skipped, not processed' $(if($serialOk){'PASS'}else{'FAIL'}) ($serialActual|ConvertTo-Json -Compress)
    } catch {
        Add-Result 'Serial vanished update is counted as skipped, not processed' 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally {
        if($serialTriggerCreated){$null=Invoke-Sql -Db $serialDatabaseName -Query "DROP TRIGGER [$serialTriggerName] ON DATABASE;"}
        if($serialDatabaseCreated){$null=Invoke-Sql -Query "IF DB_ID(N'$serialDatabaseName') IS NOT NULL BEGIN ALTER DATABASE [$serialDatabaseName] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$serialDatabaseName]; END;"}
        if($serialMaintenanceCreated){Remove-MaintenanceDatabase $serialMaintenanceName}
    }

    Set-StatsStale $databaseName
    $null=Set-DeadQueueOwner $queueId
    $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET TablePriority=CASE ObjectName WHEN N'Orders' THEN 1 WHEN N'Customers' THEN 2 ELSE 3 END,DatabaseName=N'$databaseName' WHERE QueueID=$queueId;"
    if($r.ExitCode){throw 'Could not prepare the fresh-last-table control.'}
    $r=Invoke-Sql -Db $databaseName -Query 'UPDATE STATISTICS dbo.OrderArchive WITH FULLSCAN;'
    if($r.ExitCode){throw 'Could not make the last table fresh for the empty-lookup control.'}
    $freshMark=Get-Mark
    $freshLast=Invoke-Worker $databaseName
    $freshCounts=Get-Counts $databaseName $freshMark
    $freshQueue=Invoke-Sql -Db $maintenanceName -Query "SELECT TableEndTime,StatsUpdated,StatsFailed,StatsSkipped FROM dbo.QueueStatistic WHERE QueueID=$queueId AND ObjectName=N'OrderArchive';"
    if($freshQueue.ExitCode -or $freshQueue.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not read fresh-last-table evidence.'}
    $freshRow=$freshQueue.DataSet.Tables[0].Rows[0]
    $freshUpdated=@($freshCounts|Where-Object{[int]$_.update_count -gt 0})
    $freshChecks=[ordered]@{status=[string]$freshLast.Summary.Status -eq 'SUCCESS';return_code=$freshLast.ReturnCode -eq 0;stop_reason=[string]$freshLast.Summary.StopReason -eq 'PARALLEL_COMPLETE';no_lookup_code=[string]$freshLast.Summary.WarningsCodes -notmatch 'QUEUE_LOOKUP_FAILED';processed=[int]$freshLast.Summary.StatsProcessed -eq 9;update_count=[int](($freshCounts|Measure-Object -Property update_count -Sum).Sum) -eq 9;each_updated_once=$freshUpdated.Count -eq 9 -and @($freshUpdated|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0;archive_ended=$freshRow['TableEndTime'] -ne [DBNull]::Value;archive_updated=[int]$freshRow['StatsUpdated'] -eq 0;archive_failed=[int]$freshRow['StatsFailed'] -eq 0}
    $freshOk=@($freshChecks.Values|Where-Object{$_ -eq $false}).Count -eq 0
    Add-Result 'Fresh last table completes without a lookup error' $(if($freshOk){'PASS'}else{'FAIL'}) (@{checks=$freshChecks;status=$freshLast.Summary.Status;return_code=$freshLast.ReturnCode;stop_reason=$freshLast.Summary.StopReason;processed=$freshLast.Summary.StatsProcessed;updates=[int](($freshCounts|Measure-Object -Property update_count -Sum).Sum);archive_end=$freshRow['TableEndTime'];archive_updated=$freshRow['StatsUpdated'];codes=$freshLast.Summary.WarningsCodes}|ConvertTo-Json -Compress)

    $lookupCheck='Failed lazy table lookup reports an error and leaves work recoverable'
    Set-StatsStale $databaseName
    $null=Set-DeadQueueOwner $queueId
    $missingDatabase='LookupFailureMissing_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET TablePriority=CASE ObjectName WHEN N'Orders' THEN 1 WHEN N'Customers' THEN 2 ELSE 3 END,DatabaseName=N'$missingDatabase' WHERE QueueID=$queueId AND ObjectName=N'OrderArchive';"
    if($r.ExitCode){throw 'Could not inject the missing-database lookup fault.'}
    $lookupMark=Get-Mark
    $failedLookup=Invoke-Worker $databaseName -KeepConnection -FireInfoMessageOnUserErrors
    $failedLookupConnection=$failedLookup.Connection
    $failedCounts=Get-Counts $databaseName $lookupMark
    $failedQueue=Invoke-Sql -Db $maintenanceName -Query "SELECT DatabaseName,ObjectName,TablePriority,TableStartTime,TableEndTime,StatsUpdated,StatsFailed,StatsSkipped FROM dbo.QueueStatistic WHERE QueueID=$queueId ORDER BY TablePriority;"
    $staleArchive=Invoke-Sql -Db $databaseName -Query "SELECT stale=COUNT(*) FROM sys.stats AS s CROSS APPLY sys.dm_db_stats_properties(s.object_id,s.stats_id) AS p WHERE OBJECT_NAME(s.object_id)=N'OrderArchive' AND s.name IN(N'ix_OrderArchive_a',N'st_OrderArchive_b',N'st_OrderArchive_c') AND p.modification_counter>0;"
    if($failedQueue.ExitCode -or $staleArchive.ExitCode){throw 'Could not read failed-lookup evidence.'}
    $failedRow=@($failedQueue.DataSet.Tables[0].Rows|Where-Object{[string]$_['ObjectName'] -eq 'OrderArchive'})[0]
    $priorCounts=@($failedCounts|Where-Object{[string]$_.ObjectName -in @('Orders','Customers')})
    $failedState=[ordered]@{status=$failedLookup.Summary.Status;status_message=$failedLookup.Summary.StatusMessage;stop_reason=$failedLookup.Summary.StopReason;return_code=$failedLookup.ReturnCode;processed=$failedLookup.Summary.StatsProcessed;succeeded=$failedLookup.Summary.StatsSucceeded;failed=$failedLookup.Summary.StatsFailed;remaining=$failedLookup.Summary.StatsRemaining;codes=$failedLookup.Summary.WarningsCodes;update_rows=[int](($failedCounts|Measure-Object -Property update_count -Sum).Sum);prior_rows_once=($priorCounts.Count -eq 9 -and @($priorCounts|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0);queue_rows=$failedQueue.DataSet.Tables[0].Rows.Count;fault_row_end=$failedRow['TableEndTime'];fault_row_updated=$failedRow['StatsUpdated'];fault_row_failed=$failedRow['StatsFailed'];fault_row_skipped=$failedRow['StatsSkipped'];stale_archive_stats=[int]$staleArchive.DataSet.Tables[0].Rows[0]['stale']}
    $lookupOk=[string]$failedLookup.Summary.Status -eq 'ERROR' -and $failedLookup.ReturnCode -ne 0 -and
        [string]$failedLookup.Summary.StopReason -eq 'QUEUE_LOOKUP_FAILED' -and [string]$failedLookup.Summary.WarningsCodes -match '(^|\|)QUEUE_LOOKUP_FAILED($|\|)' -and
        [string]$failedLookup.Summary.StatusMessage -match '\[dbo\]\.\[OrderArchive\]' -and
        [int]$failedLookup.Summary.StatsProcessed -eq 9 -and [int]$failedLookup.Summary.StatsSucceeded -eq 9 -and
        [int]$failedLookup.Summary.StatsFailed -eq 0 -and [int]$failedLookup.Summary.StatsRemaining -eq 3 -and
        $failedState.update_rows -eq 9 -and $failedState.prior_rows_once -and $failedState.queue_rows -eq 3 -and
        [DBNull]::Value.Equals($failedRow['TableEndTime']) -and [int]$failedRow['StatsUpdated'] -eq 0 -and
        [int]$failedRow['StatsFailed'] -eq 0 -and [int]$failedState.stale_archive_stats -eq 3
    Add-Result $lookupCheck $(if($lookupOk){'PASS'}else{'FAIL'}) ($failedState|ConvertTo-Json -Compress)
    $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET DatabaseName=N'$databaseName' WHERE QueueID=$queueId AND ObjectName=N'OrderArchive';"
    if($r.ExitCode){throw 'Could not restore the injected database name.'}
    $failureConnectionStayedOpen=$failedLookupConnection -and $failedLookupConnection.State -eq [System.Data.ConnectionState]::Open
    $recoveryMark=Get-Mark
    $recovery=Invoke-Worker $databaseName
    $recoveryCounts=Get-Counts $databaseName $recoveryMark
    $archiveCounts=@($recoveryCounts|Where-Object{[string]$_.ObjectName -eq 'OrderArchive'})
    $recovered=[int](($archiveCounts|Measure-Object -Property update_count -Sum).Sum)
    $recoveryOk=$failureConnectionStayedOpen -and [string]$recovery.Summary.Status -eq 'SUCCESS' -and $recovery.ReturnCode -eq 0 -and $recovered -eq 3 -and
        $archiveCounts.Count -eq 3 -and @($archiveCounts|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0
    Add-Result 'Cleared lazy lookup fault allows queue recovery' $(if($recoveryOk){'PASS'}else{'FAIL'}) (@{status=$recovery.Summary.Status;return_code=$recovery.ReturnCode;updates=$recovered;failed_connection_open=$failureConnectionStayedOpen}|ConvertTo-Json -Compress)
    $failedLookupConnection.Dispose(); $failedLookupConnection=$null

    $releaseFailureCheck='Instrumented release barrier: failed lookup claim reports and recovers the claim'
    $releaseFailureMaintenanceOriginal=$maintenanceName
    $releaseFailureMaintenanceName='ParallelWorkerReleaseFailure_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $releaseFailureMaintenanceCreated=$false
    $releaseFailureBarrierResource='sp_StatUpdate_test_release_'+[guid]::NewGuid().ToString('N')
    $releaseFailureBarrierConnection=$null;$releaseFailureBarrierCommand=$null;$releaseFailureBarrierHeld=$false
    $releaseFailureRowConnection=$null;$releaseFailureRowTransaction=$null;$releaseFailureRowCommand=$null;$releaseFailureRowReader=$null
    $releaseFailureWorker=$null;$releaseFailureInstrumentedPath=$null
    try {
        New-MaintenanceDatabase $releaseFailureMaintenanceName
        $releaseFailureMaintenanceCreated=$true
        $maintenanceName=$releaseFailureMaintenanceName
        Set-StatsStale $databaseName
        $seed=Invoke-Worker $databaseName
        if([string]$seed.Summary.Status -ne 'SUCCESS' -or $seed.ReturnCode -ne 0){throw 'Could not seed the isolated claim-release failure queue.'}
        $releaseQueue=Invoke-Sql -Db $maintenanceName -Query 'SELECT TOP(1) QueueID FROM dbo.Queue ORDER BY QueueID DESC;'
        if($releaseQueue.ExitCode -or $releaseQueue.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the isolated claim-release queue.'}
        $releaseQueueId=[int]$releaseQueue.DataSet.Tables[0].Rows[0]['QueueID']
        Set-StatsStale $databaseName
        $null=Set-DeadQueueOwner $releaseQueueId
        $missingReleaseDatabase='LookupFailureMissing_'+[guid]::NewGuid().ToString('N').Substring(0,8)
        $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET TablePriority=CASE ObjectName WHEN N'Orders' THEN 1 WHEN N'Customers' THEN 2 ELSE 3 END,DatabaseName=CASE WHEN ObjectName=N'OrderArchive' THEN N'$missingReleaseDatabase' ELSE N'$databaseName' END WHERE QueueID=$releaseQueueId;"
        if($r.ExitCode){throw 'Could not stage the last-table lookup failure.'}
        # A disposable procedure copy pauses before the unchanged release UPDATE and gives that UPDATE a short lock timeout.
        $procedurePath=Join-Path $repoRoot 'sp_StatUpdate.sql'
        $source=[IO.File]::ReadAllText($procedurePath)
        $newline=if($source.Contains("`r`n")){"`r`n"}else{"`n"}
        $anchor=(' '*24)+'IF @lazy_lookup_error_number IS NOT NULL'+$newline+(' '*24)+'BEGIN'+$newline+(' '*28)+'BEGIN TRY'
        if([regex]::Matches($source,[regex]::Escape($anchor)).Count -ne 1){throw 'Could not place the test-only release barrier at one exact lookup-error anchor.'}
        $barrierCode=(' '*24)+'IF @lazy_lookup_error_number IS NOT NULL'+$newline+(' '*24)+'BEGIN'+$newline+
            (' '*28)+'DECLARE @test_barrier_result int;'+$newline+
            (' '*28)+"EXEC @test_barrier_result=sys.sp_getapplock @Resource=N'$releaseFailureBarrierResource',@LockMode=N'Shared',@LockOwner=N'Session',@LockTimeout=30000;"+$newline+
            (' '*28)+"IF @test_barrier_result < 0 THROW 51001, 'Test release barrier was not acquired.', 1;"+$newline+
            (' '*28)+'SET LOCK_TIMEOUT 10000;'+$newline+
            (' '*28)+"EXEC sys.sp_releaseapplock @Resource=N'$releaseFailureBarrierResource',@LockOwner=N'Session';"+$newline+
            (' '*28)+'BEGIN TRY'
        $releaseFailureInstrumentedPath=[IO.Path]::Combine([IO.Path]::GetTempPath(),'stat-update-release-barrier-'+[guid]::NewGuid().ToString('N')+'.sql')
        [IO.File]::WriteAllText($releaseFailureInstrumentedPath,$source.Replace($anchor,$barrierCode),[Text.UTF8Encoding]::new($false))
        Install-Procedure -Path $releaseFailureInstrumentedPath -Database $maintenanceName
        $connectionString="Server=$Server,$Port;Database=$maintenanceName;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
        $releaseFailureBarrierConnection=[System.Data.SqlClient.SqlConnection]::new($connectionString);$releaseFailureBarrierConnection.Open()
        $releaseFailureBarrierCommand=$releaseFailureBarrierConnection.CreateCommand()
        $releaseFailureBarrierCommand.CommandText="DECLARE @lock_result int; EXEC @lock_result=sys.sp_getapplock @Resource=N'$releaseFailureBarrierResource',@LockMode=N'Exclusive',@LockOwner=N'Session',@LockTimeout=0; SELECT @lock_result;"
        if([int]$releaseFailureBarrierCommand.ExecuteScalar() -lt 0){throw 'Could not take the disposable release-barrier application lock.'}
        $releaseFailureBarrierHeld=$true
        $releaseFailureMark=Get-Mark
        $releaseFailureWorker=Start-WorkerAsync $databaseName
        $barrierDeadline=(Get-Date).AddSeconds(20);$barrierWaitSeen=$false
        do {
            $waitState=Invoke-Sql -Db $maintenanceName -Query "SELECT waiting=COUNT(*) FROM sys.dm_tran_locks WHERE request_session_id=$($releaseFailureWorker.SessionId) AND resource_type=N'APPLICATION' AND request_status=N'WAIT';"
            if(-not $waitState.ExitCode -and [int]$waitState.DataSet.Tables[0].Rows[0]['waiting'] -gt 0){$barrierWaitSeen=$true;break}
            Start-Sleep -Milliseconds 100
        } while((Get-Date) -lt $barrierDeadline)
        if(-not $barrierWaitSeen){throw 'The instrumented worker did not reach the release barrier.'}
        $releaseFailureRowConnection=[System.Data.SqlClient.SqlConnection]::new($connectionString);$releaseFailureRowConnection.Open()
        $releaseFailureRowTransaction=$releaseFailureRowConnection.BeginTransaction([System.Data.IsolationLevel]::ReadCommitted)
        $releaseFailureRowCommand=$releaseFailureRowConnection.CreateCommand();$releaseFailureRowCommand.Transaction=$releaseFailureRowTransaction
        $releaseFailureRowCommand.CommandText="SELECT TableStartTime,SessionID,RequestID,RequestStartTime,ClaimLoginTime,LastStatCompletedAt,TableEndTime,StatsUpdated,StatsFailed,StatsSkipped FROM dbo.QueueStatistic WITH (UPDLOCK,HOLDLOCK) WHERE QueueID=$releaseQueueId AND ObjectName=N'OrderArchive';"
        $releaseFailureRowReader=$releaseFailureRowCommand.ExecuteReader()
        $claimBeforeTable=[System.Data.DataTable]::new();$claimBeforeTable.Load($releaseFailureRowReader)
        $releaseFailureRowReader.Dispose();$releaseFailureRowReader=$null
        if($claimBeforeTable.Rows.Count -ne 1){throw 'Could not lock and snapshot the final table claim.'}
        $claimBefore=Get-QueueClaimSnapshot $claimBeforeTable.Rows[0]
        if($claimBefore.SessionID -ne [string]$releaseFailureWorker.SessionId -or $claimBefore.TableEndTime -ne '<NULL>'){throw 'The final table was not held by the worker at the release barrier.'}
        $releaseFailureBarrierCommand.CommandText="EXEC sys.sp_releaseapplock @Resource=N'$releaseFailureBarrierResource',@LockOwner=N'Session';"
        $null=$releaseFailureBarrierCommand.ExecuteNonQuery();$releaseFailureBarrierHeld=$false
        $releaseWaitDeadline=(Get-Date).AddSeconds(15);$releaseLockWaitSeen=$false
        do {
            $waitState=Invoke-Sql -Db $maintenanceName -Query "SELECT waiting=COUNT(*) FROM sys.dm_exec_requests WHERE session_id=$($releaseFailureWorker.SessionId) AND wait_type LIKE N'LCK_M%';"
            if(-not $waitState.ExitCode -and [int]$waitState.DataSet.Tables[0].Rows[0]['waiting'] -gt 0){$releaseLockWaitSeen=$true;break}
            if($releaseFailureWorker.Async.IsCompleted){break}
            Start-Sleep -Milliseconds 100
        } while((Get-Date) -lt $releaseWaitDeadline)
        $workerDeadline=(Get-Date).AddSeconds(20)
        while(-not $releaseFailureWorker.Async.IsCompleted -and (Get-Date) -lt $workerDeadline){Start-Sleep -Milliseconds 100}
        if(-not $releaseFailureWorker.Async.IsCompleted){throw 'The locked release UPDATE did not finish within its session lock timeout.'}
        $workerConnectionStayedOpen=$releaseFailureWorker.Connection.State -eq [System.Data.ConnectionState]::Open
        $claimAfterCommand=$releaseFailureRowConnection.CreateCommand();$claimAfterCommand.Transaction=$releaseFailureRowTransaction
        $claimAfterCommand.CommandText="SELECT TableStartTime,SessionID,RequestID,RequestStartTime,ClaimLoginTime,LastStatCompletedAt,TableEndTime,StatsUpdated,StatsFailed,StatsSkipped FROM dbo.QueueStatistic WHERE QueueID=$releaseQueueId AND ObjectName=N'OrderArchive';"
        $claimAfterReader=$claimAfterCommand.ExecuteReader();$claimAfterTable=[System.Data.DataTable]::new();$claimAfterTable.Load($claimAfterReader);$claimAfterReader.Dispose();$claimAfterCommand.Dispose()
        if($claimAfterTable.Rows.Count -ne 1){throw 'Could not read the unchanged claim while its worker connection remained open.'}
        $claimAfter=Get-QueueClaimSnapshot $claimAfterTable.Rows[0]
        $claimUnchanged=(ConvertTo-Json -InputObject $claimBefore -Compress) -ceq (ConvertTo-Json -InputObject $claimAfter -Compress)
        $releaseFailureResult=Complete-WorkerAsync $releaseFailureWorker;$releaseFailureWorker=$null
        $releaseFailureCounts=Get-Counts $databaseName $releaseFailureMark
        $priorReleaseRows=@($releaseFailureCounts|Where-Object{[string]$_.ObjectName -in @('Orders','Customers')})
        $archiveReleaseRows=@($releaseFailureCounts|Where-Object{[string]$_.ObjectName -eq 'OrderArchive'})
        $earlierTablesOnce=$priorReleaseRows.Count -eq 9 -and @($priorReleaseRows|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0
        $lastTableUntouched=$archiveReleaseRows.Count -eq 3 -and @($archiveReleaseRows|Where-Object{[int]$_.update_count -ne 0}).Count -eq 0
        $statusText=[string]$releaseFailureResult.Summary.StatusMessage
        $warningText=[string]$releaseFailureResult.Summary.Warnings
        $releaseErrorText='claim release failed or its result is unknown: Lock request time out period exceeded'
        $failureAssertions=[ordered]@{
            status_error=[string]$releaseFailureResult.Summary.Status -eq 'ERROR'
            lookup_failure_code=[string]$releaseFailureResult.Summary.StopReason -eq 'QUEUE_LOOKUP_FAILED' -and [string]$releaseFailureResult.Summary.WarningsCodes -match '(^|\|)QUEUE_LOOKUP_FAILED($|\|)'
            return_code_nonzero=$releaseFailureResult.ReturnCode -ne 0
            both_warning_texts=[bool]($warningText -like "*$missingReleaseDatabase*" -and $warningText -like "*$releaseErrorText*" -and $statusText -like "*$missingReleaseDatabase*" -and $statusText -like "*$releaseErrorText*")
            prior_tables_updated_once=$earlierTablesOnce
            last_table_unprocessed=[int]$releaseFailureResult.Summary.StatsProcessed -eq 9 -and [int]$releaseFailureResult.Summary.StatsSucceeded -eq 9 -and [int]$releaseFailureResult.Summary.StatsFailed -eq 0 -and [int]$releaseFailureResult.Summary.StatsSkipped -eq 0 -and [int]$releaseFailureResult.Summary.StatsRemaining -eq 3 -and $lastTableUntouched
            claimed_row_unchanged_while_connected=$workerConnectionStayedOpen -and $releaseLockWaitSeen -and $claimUnchanged -and $claimAfter.TableEndTime -eq '<NULL>' -and $claimAfter.StatsUpdated -eq '0' -and $claimAfter.StatsFailed -eq '0' -and $claimAfter.StatsSkipped -eq '0'
            no_peer_completion=[string]$releaseFailureResult.Summary.WarningsCodes -notmatch 'QUEUE_ALREADY_SATISFIED|QUEUE_COMPLETED_BY_PEER' -and $statusText -notmatch 'completed the queue|already satisfied'
        }
        $releaseFailureRowTransaction.Rollback();$releaseFailureRowTransaction.Dispose();$releaseFailureRowTransaction=$null
        $releaseFailureRowConnection.Dispose();$releaseFailureRowConnection=$null
        $releaseFailureBarrierCommand.Dispose();$releaseFailureBarrierCommand=$null
        $releaseFailureBarrierConnection.Dispose();$releaseFailureBarrierConnection=$null
        Install-Procedure -Path $procedurePath -Database $maintenanceName
        $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET DatabaseName=N'$databaseName' WHERE QueueID=$releaseQueueId AND ObjectName=N'OrderArchive';"
        if($r.ExitCode){throw 'Could not restore the failed lookup row for recovery.'}
        $recoveryAfterReleaseFailure=Invoke-Worker $databaseName
        $recoveredReleaseCounts=Get-Counts $databaseName $releaseFailureMark
        $recoveredArchive=@($recoveredReleaseCounts|Where-Object{[string]$_.ObjectName -eq 'OrderArchive'})
        $recoveryAfterReleaseOk=[string]$recoveryAfterReleaseFailure.Summary.Status -eq 'SUCCESS' -and $recoveryAfterReleaseFailure.ReturnCode -eq 0 -and
            [int]$recoveryAfterReleaseFailure.Summary.StatsProcessed -eq 3 -and [int]$recoveryAfterReleaseFailure.Summary.StatsSucceeded -eq 3 -and
            [int]$recoveryAfterReleaseFailure.Summary.StatsFailed -eq 0 -and [int]$recoveryAfterReleaseFailure.Summary.StatsSkipped -eq 0 -and
            [int](($recoveredReleaseCounts|Measure-Object -Property update_count -Sum).Sum) -eq 12 -and @($recoveredReleaseCounts|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0 -and
            $recoveredArchive.Count -eq 3 -and @($recoveredArchive|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0
        $releaseFailureOk=@($failureAssertions.Values|Where-Object{$_ -eq $false}).Count -eq 0 -and $recoveryAfterReleaseOk
        Add-Result $releaseFailureCheck $(if($releaseFailureOk){'PASS'}else{'FAIL'}) (@{failure=$failureAssertions;recovery_status=$recoveryAfterReleaseFailure.Summary.Status;recovery_return=$recoveryAfterReleaseFailure.ReturnCode;recovered_updates=[int](($recoveredReleaseCounts|Measure-Object -Property update_count -Sum).Sum);all_updates_once=@($recoveredReleaseCounts|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0}|ConvertTo-Json -Compress)
    } catch {
        Add-Result $releaseFailureCheck 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally {
        if($releaseFailureBarrierHeld -and $releaseFailureBarrierCommand){try{$releaseFailureBarrierCommand.CommandText="EXEC sys.sp_releaseapplock @Resource=N'$releaseFailureBarrierResource',@LockOwner=N'Session';";$null=$releaseFailureBarrierCommand.ExecuteNonQuery()}catch{}}
        if($releaseFailureWorker){try{$releaseFailureWorker.Command.Cancel()}catch{};try{$releaseFailureWorker.Command.Dispose()}catch{};try{$releaseFailureWorker.Connection.Dispose()}catch{}}
        if($releaseFailureRowReader){$releaseFailureRowReader.Dispose()}
        if($releaseFailureRowTransaction){try{$releaseFailureRowTransaction.Rollback()}catch{};$releaseFailureRowTransaction.Dispose()}
        if($releaseFailureRowCommand){$releaseFailureRowCommand.Dispose()}
        if($releaseFailureRowConnection){$releaseFailureRowConnection.Dispose()}
        if($releaseFailureBarrierCommand){$releaseFailureBarrierCommand.Dispose()}
        if($releaseFailureBarrierConnection){$releaseFailureBarrierConnection.Dispose()}
        if($releaseFailureMaintenanceCreated){Remove-MaintenanceDatabase $releaseFailureMaintenanceName}
        if($releaseFailureInstrumentedPath){Remove-Item -LiteralPath $releaseFailureInstrumentedPath -Force -ErrorAction SilentlyContinue}
        $maintenanceName=$releaseFailureMaintenanceOriginal
    }

    $originalMaintenanceName=$maintenanceName;$originalQueueId=$queueId
    $isolatedMaintenanceName='ParallelWorkerFailFast_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    try {
        New-MaintenanceDatabase $isolatedMaintenanceName
        $maintenanceName=$isolatedMaintenanceName
        Set-StatsStale $databaseName
        $seedFailFast=Invoke-Worker $databaseName -FailFast 'Y' -MopUpPass 'Y'
        if([string]$seedFailFast.Summary.Status -ne 'SUCCESS' -or $seedFailFast.ReturnCode -ne 0){throw 'Could not seed the isolated FailFast/mop-up queue.'}
        $q=Invoke-Sql -Db $maintenanceName -Query "SELECT TOP(1) QueueID FROM dbo.Queue WHERE Parameters LIKE N'%$databaseName%' ORDER BY QueueID DESC;"
        if($q.ExitCode -or $q.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not find the isolated FailFast/mop-up queue.'}
        $queueId=[int]$q.DataSet.Tables[0].Rows[0]['QueueID']
        Set-StatsStale $databaseName
        $null=Set-DeadQueueOwner $queueId
        $missingDatabase='LookupFailureMissing_'+[guid]::NewGuid().ToString('N').Substring(0,8)
        $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET TablePriority=CASE ObjectName WHEN N'Orders' THEN 1 WHEN N'Customers' THEN 2 ELSE 3 END,DatabaseName=N'$missingDatabase' WHERE QueueID=$queueId;"
        if($r.ExitCode){throw 'Could not inject lookup faults for every queued table.'}
        $allFaultsMark=Get-Mark
        $firstFault=Invoke-Worker $databaseName -FailFast 'Y' -MopUpPass 'Y' -FireInfoMessageOnUserErrors
        $retryFault=Invoke-Worker $databaseName -FailFast 'Y' -MopUpPass 'Y' -FireInfoMessageOnUserErrors
        $allFaultCounts=Get-Counts $databaseName $allFaultsMark
        $allFaultRows=Invoke-Sql -Db $maintenanceName -Query "SELECT TableEndTime,StatsUpdated,StatsFailed,StatsSkipped FROM dbo.QueueStatistic WHERE QueueID=$queueId;"
        if($allFaultRows.ExitCode){throw 'Could not read all-lookup-fail queue evidence.'}
        $allFaultState=[ordered]@{first_status=$firstFault.Summary.Status;first_return=$firstFault.ReturnCode;first_reason=$firstFault.Summary.StopReason;first_codes=$firstFault.Summary.WarningsCodes;first_processed=$firstFault.Summary.StatsProcessed;first_failed=$firstFault.Summary.StatsFailed;retry_status=$retryFault.Summary.Status;retry_return=$retryFault.ReturnCode;retry_reason=$retryFault.Summary.StopReason;retry_codes=$retryFault.Summary.WarningsCodes;retry_processed=$retryFault.Summary.StatsProcessed;retry_failed=$retryFault.Summary.StatsFailed;update_rows=[int](($allFaultCounts|Measure-Object -Property update_count -Sum).Sum);queue_rows=$allFaultRows.DataSet.Tables[0].Rows.Count;ended_rows=[int]@($allFaultRows.DataSet.Tables[0].Rows|Where-Object{$_['TableEndTime'] -ne [DBNull]::Value}).Count;updated=[int](($allFaultRows.DataSet.Tables[0].Rows|Measure-Object -Property StatsUpdated -Sum).Sum);failed=[int](($allFaultRows.DataSet.Tables[0].Rows|Measure-Object -Property StatsFailed -Sum).Sum);skipped=[int](($allFaultRows.DataSet.Tables[0].Rows|Measure-Object -Property StatsSkipped -Sum).Sum)}
        $allFaultOk=@($firstFault,$retryFault|Where-Object{$_.Summary.Status -eq 'ERROR' -and $_.ReturnCode -ne 0 -and $_.Summary.StopReason -eq 'QUEUE_LOOKUP_FAILED' -and [string]$_.Summary.WarningsCodes -match '(^|\|)QUEUE_LOOKUP_FAILED($|\|)' -and [string]$_.Summary.WarningsCodes -notmatch 'QUEUE_ALREADY_SATISFIED' -and [int]$_.Summary.StatsProcessed -eq 0 -and [int]$_.Summary.StatsFailed -eq 0}).Count -eq 2 -and
            $allFaultState.update_rows -eq 0 -and $allFaultState.queue_rows -eq 3 -and $allFaultState.ended_rows -eq 0 -and $allFaultState.updated -eq 0 -and $allFaultState.failed -eq 0 -and $allFaultState.skipped -eq 0
        Add-Result 'Repeated lazy lookup failure stops before updates' $(if($allFaultOk){'PASS'}else{'FAIL'}) ($allFaultState|ConvertTo-Json -Compress)
    } finally {
        $maintenanceName=$originalMaintenanceName;$queueId=$originalQueueId
        Remove-MaintenanceDatabase $isolatedMaintenanceName
    }

    $originalMaintenanceName=$maintenanceName
    $serialMaintenanceName='ParallelWorkerSerial_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    try {
        New-MaintenanceDatabase $serialMaintenanceName
        $maintenanceName=$serialMaintenanceName
        Set-StatsStale $databaseName
        $serialMark=Get-Mark
        $serial=Invoke-Worker $databaseName -Parallel 'N' -MopUpPass 'Y'
        $serialCounts=Get-Counts $databaseName $serialMark
        $serialUpdated=@($serialCounts|Where-Object{[int]$_.update_count -eq 1})
        $serialOk=[string]$serial.Summary.Status -eq 'SUCCESS' -and $serial.ReturnCode -eq 0 -and [int]$serial.Summary.StatsProcessed -eq 12 -and
            [int](($serialCounts|Measure-Object -Property update_count -Sum).Sum) -eq 12 -and $serialUpdated.Count -eq 12 -and
            [string]$serial.Summary.WarningsCodes -notmatch 'QUEUE_LOOKUP_FAILED'
        Add-Result 'Serial mode remains independent of lazy queue lookup errors' $(if($serialOk){'PASS'}else{'FAIL'}) (@{status=$serial.Summary.Status;return_code=$serial.ReturnCode;processed=$serial.Summary.StatsProcessed;update_count=[int](($serialCounts|Measure-Object -Property update_count -Sum).Sum);updated_once=$serialUpdated.Count;codes=$serial.Summary.WarningsCodes}|ConvertTo-Json -Compress)
    } finally {
        $maintenanceName=$originalMaintenanceName
        Remove-MaintenanceDatabase $serialMaintenanceName
    }

    $discoveryCheck='Discovering worker recovers a released lookup claim from its own list'
    $decoyName='ParallelWorkerDecoy_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $decoyCreated=$false;$decoyConnection=$null;$discoveringWorker=$null
    try {
        $r=Invoke-Sql -Query "CREATE DATABASE [$decoyName];"
        if($r.ExitCode){throw 'Could not create the decoy database for discovery scheduling.'}
        $decoyCreated=$true
        $r=Invoke-Sql -Db $decoyName -Query 'CREATE TABLE dbo.Decoy (id int NOT NULL PRIMARY KEY, value int NULL); INSERT dbo.Decoy VALUES (1,1); UPDATE STATISTICS dbo.Decoy WITH FULLSCAN;'
        if($r.ExitCode){throw 'Could not create the decoy table for discovery scheduling.'}
        $databaseList="$databaseName,$decoyName"
        $tableList='dbo.Orders,dbo.Customers,dbo.OrderArchive,dbo.Decoy'
        Set-StatsStale $databaseName
        $seed=Invoke-Worker -Database $databaseList -Tables $tableList
        if([string]$seed.Summary.Status -ne 'SUCCESS' -or $seed.ReturnCode -ne 0){throw 'Could not seed the shared queue for the discovery recovery case.'}
        $q=Invoke-Sql -Db $maintenanceName -Query "SELECT TOP(1) QueueID FROM dbo.Queue WHERE Parameters LIKE N'%$databaseList%' ORDER BY QueueID DESC;"
        if($q.ExitCode -or $q.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not find the shared queue for the discovery recovery case.'}
        $discoveryQueueId=[int]$q.DataSet.Tables[0].Rows[0]['QueueID']
        $decoyConnection=[System.Data.SqlClient.SqlConnection]::new("Server=$Server,$Port;Database=$decoyName;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30")
        $decoyConnection.Open()
        $decoyLock=$decoyConnection.CreateCommand();$decoyLock.CommandText='BEGIN TRANSACTION; ALTER TABLE dbo.Decoy ADD held int NULL;';$null=$decoyLock.ExecuteNonQuery()
        $decoySessionCommand=$decoyConnection.CreateCommand();$decoySessionCommand.CommandText='SELECT @@SPID;';$decoySession=[int]$decoySessionCommand.ExecuteScalar();$decoySessionCommand.Dispose()
        Set-StatsStale $databaseName
        $discoverMark=Get-Mark
        $discoveringWorker=Start-WorkerAsync $databaseList $tableList
        $waitDeadline=(Get-Date).AddSeconds(30);$discoveryWaiting=$false
        do {
            $waitState=Invoke-Sql -Db $maintenanceName -Query "SELECT waiting=COUNT(*) FROM sys.dm_exec_requests WHERE session_id=$($discoveringWorker.SessionId) AND blocking_session_id=$decoySession AND wait_type LIKE N'LCK_M_SCH_S%';"
            if(-not $waitState.ExitCode -and [int]$waitState.DataSet.Tables[0].Rows[0]['waiting'] -gt 0){$discoveryWaiting=$true;break}
            Start-Sleep -Milliseconds 100
        } while((Get-Date) -lt $waitDeadline)
        if(-not $discoveryWaiting){throw 'The discovering worker did not wait on the decoy schema lock.'}

        $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET TablePriority=CASE ObjectName WHEN N'Orders' THEN 1 WHEN N'Customers' THEN 2 ELSE 3 END,TableStartTime=SYSDATETIME(),TableEndTime=NULL,SessionID=32000,RequestID=NULL,RequestStartTime=NULL,ClaimLoginTime=NULL,LastStatCompletedAt=NULL,StatsUpdated=0,StatsFailed=0,StatsSkipped=0,DatabaseName=CASE WHEN ObjectName=N'OrderArchive' THEN N'$missingDatabase' ELSE N'$databaseName' END WHERE QueueID=$discoveryQueueId; SELECT changed=@@ROWCOUNT;"
        if($r.ExitCode -or [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 3){throw 'Could not stage the three dead-owner queue rows.'}
        $joiner=Invoke-Worker -Database $databaseList -Tables $tableList -KeepConnection -FireInfoMessageOnUserErrors
        $joinerConnection=$joiner.Connection
        $joinCounts=Get-Counts $databaseName $discoverMark
        $faultQueue=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET DatabaseName=N'$databaseName' WHERE QueueID=$discoveryQueueId AND ObjectName=N'OrderArchive'; SELECT changed=@@ROWCOUNT;"
        if($faultQueue.ExitCode -or [int]$faultQueue.DataSet.Tables[$faultQueue.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 1){throw 'Could not restore the injected lookup database name before recovery.'}
        $decoyLock.CommandText='ROLLBACK TRANSACTION;';$null=$decoyLock.ExecuteNonQuery()
        $decoyLock.Dispose();$decoyLock=$null
        $decoyConnection.Dispose();$decoyConnection=$null
        $discoverDeadline=(Get-Date).AddSeconds(90)
        while(-not $discoveringWorker.Async.IsCompleted -and (Get-Date) -lt $discoverDeadline){Start-Sleep -Milliseconds 100}
        if(-not $discoveringWorker.Async.IsCompleted){throw 'The discovering worker did not finish after the decoy lock was released.'}
        $discoverer=Complete-WorkerAsync $discoveringWorker;$discoveringWorker=$null
        $recoveredCounts=Get-Counts $databaseName $discoverMark
        $provenance=Invoke-Sql -Db $maintenanceName -Query "SELECT ObjectName,FromMopUp=ExtendedInfo.value('(/ExtendedInfo/FromMopUp/text())[1]','bit') FROM dbo.CommandLog WHERE ID>$discoverMark AND CommandType=N'UPDATE_STATISTICS' AND DatabaseName=N'$databaseName' ORDER BY ID;"
        if($provenance.ExitCode){throw 'Could not read update provenance for the discovery recovery case.'}
        $joinerUpdates=[int](($joinCounts|Measure-Object -Property update_count -Sum).Sum)
        $recoveredTotal=[int](($recoveredCounts|Measure-Object -Property update_count -Sum).Sum)
        $archiveUpdates=@($recoveredCounts|Where-Object{[string]$_.ObjectName -eq 'OrderArchive'})
        $joinerFailed=[string]$joiner.Summary.Status -eq 'ERROR' -and $joiner.ReturnCode -ne 0 -and [string]$joiner.Summary.StopReason -eq 'QUEUE_LOOKUP_FAILED' -and [int]$joiner.Summary.StatsProcessed -eq 9 -and [int]$joiner.Summary.StatsSucceeded -eq 9
        $discovererRecovered=[string]$discoverer.Summary.Status -eq 'SUCCESS' -and $discoverer.ReturnCode -eq 0 -and [int]$discoverer.Summary.StatsProcessed -eq 3 -and [string]$discoverer.Summary.WarningsCodes -notmatch 'QUEUE_COMPLETED_BY_PEER|QUEUE_ALREADY_SATISFIED'
        $provenanceOk=$provenance.DataSet.Tables[0].Rows.Count -eq 12 -and @($provenance.DataSet.Tables[0].Rows|Where-Object{[string]$_['ObjectName'] -eq 'OrderArchive' -and $_['FromMopUp'] -eq [DBNull]::Value}).Count -eq 3 -and @($provenance.DataSet.Tables[0].Rows|Where-Object{[string]$_['ObjectName'] -ne 'OrderArchive' -and [int]$_['FromMopUp'] -eq 1}).Count -eq 9
        $discoveryOk=$joinerFailed -and $joinerUpdates -eq 9 -and $discovererRecovered -and $recoveredTotal -eq 12 -and $archiveUpdates.Count -eq 3 -and @($archiveUpdates|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0 -and $provenanceOk
        Add-Result $discoveryCheck $(if($discoveryOk){'PASS'}else{'FAIL'}) (@{joiner_status=$joiner.Summary.Status;joiner_return=$joiner.ReturnCode;joiner_processed=$joiner.Summary.StatsProcessed;joiner_updates=$joinerUpdates;discoverer_status=$discoverer.Summary.Status;discoverer_return=$discoverer.ReturnCode;discoverer_processed=$discoverer.Summary.StatsProcessed;discoverer_codes=$discoverer.Summary.WarningsCodes;all_updates_once=$recoveredTotal -eq 12;archive_updates=$archiveUpdates.Count;provenance_ok=$provenanceOk}|ConvertTo-Json -Compress)
        $joinerConnection.Dispose()
    } catch {
        Add-Result $discoveryCheck 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally {
        if($discoveringWorker){try{$discoveringWorker.Command.Cancel()}catch{};try{$discoveringWorker.Command.Dispose()}catch{};try{$discoveringWorker.Connection.Dispose()}catch{}}
        if($decoyConnection){try{$decoyConnection.Dispose()}catch{}}
        if($decoyCreated){Remove-MaintenanceDatabase $decoyName}
    }

    $successorMaintenanceOriginal=$maintenanceName
    $successorMaintenanceName='ParallelWorkerSuccessor_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    New-MaintenanceDatabase $successorMaintenanceName
    $successorMaintenanceCreated=$true
    $maintenanceName=$successorMaintenanceName
    Set-StatsStale $databaseName
    $seed=Invoke-Worker -Database $databaseName
    if([string]$seed.Summary.Status -ne 'SUCCESS' -or $seed.ReturnCode -ne 0){throw 'Could not seed the isolated successor-ownership queue.'}
    $successorQueue=Invoke-Sql -Db $maintenanceName -Query 'SELECT TOP(1) QueueID FROM dbo.Queue ORDER BY QueueID DESC;'
    if($successorQueue.ExitCode -or $successorQueue.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not find the isolated successor-ownership queue.'}
    $queueId=[int]$successorQueue.DataSet.Tables[0].Rows[0]['QueueID']
    Set-StatsStale $databaseName
    $null=Set-DeadQueueOwner $queueId
    $missingDatabase='LookupFailureMissing_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET TablePriority=CASE ObjectName WHEN N'Orders' THEN 1 WHEN N'Customers' THEN 2 ELSE 3 END,DatabaseName=CASE WHEN ObjectName=N'OrderArchive' THEN N'$missingDatabase' ELSE N'$databaseName' END WHERE QueueID=$queueId;"
    if($r.ExitCode){throw 'Could not prepare the successor-ownership fixture.'}
    $procedurePath=Join-Path $repoRoot 'sp_StatUpdate.sql'
    $source=[IO.File]::ReadAllText($procedurePath)
    $newline=if($source.Contains("`r`n")){"`r`n"}else{"`n"}
    $anchor=(' '*24)+'IF @lazy_lookup_error_number IS NOT NULL'+$newline+(' '*24)+'BEGIN'+$newline+(' '*28)+'BEGIN TRY'
    if([regex]::Matches($source,[regex]::Escape($anchor)).Count -ne 1){throw 'Could not place the disposable successor barrier at one exact lookup-error anchor.'}
    $resource='sp_StatUpdate_lookup_owner_'+[guid]::NewGuid().ToString('N')
    $barrierCode=(' '*24)+'IF @lazy_lookup_error_number IS NOT NULL'+$newline+(' '*24)+'BEGIN'+$newline+
        (' '*28)+'DECLARE @test_barrier_result int;'+$newline+
        (' '*28)+"EXEC @test_barrier_result = sys.sp_getapplock @Resource=N'$resource', @LockMode=N'Shared', @LockOwner=N'Session', @LockTimeout=30000;"+$newline+
        (' '*28)+"IF @test_barrier_result < 0 THROW 51001, 'Test lookup barrier was not acquired.', 1;"+$newline+
        (' '*28)+"EXEC sys.sp_releaseapplock @Resource=N'$resource', @LockOwner=N'Session';"+$newline+
        (' '*28)+'BEGIN TRY'
    $instrumentedPath=[IO.Path]::Combine([IO.Path]::GetTempPath(), 'stat-update-barrier-'+[guid]::NewGuid().ToString('N')+'.sql')
    [IO.File]::WriteAllText($instrumentedPath,$source.Replace($anchor,$barrierCode),[Text.UTF8Encoding]::new($false))
    $barrierConnection=$null;$barrierWorker=$null;$barrierHeld=$false
    try {
        Install-Procedure $instrumentedPath $maintenanceName
        $connectionString="Server=$Server,$Port;Database=$maintenanceName;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
        $barrierConnection=[System.Data.SqlClient.SqlConnection]::new($connectionString);$barrierConnection.Open()
        $lockCommand=$barrierConnection.CreateCommand();$lockCommand.CommandText="DECLARE @lock_result int; EXEC @lock_result=sys.sp_getapplock @Resource=N'$resource',@LockMode=N'Exclusive',@LockOwner=N'Session',@LockTimeout=0; SELECT @lock_result;"
        if([int]$lockCommand.ExecuteScalar() -lt 0){throw 'Could not take the test-only queue ownership barrier.'}
        $barrierHeld=$true
        $spidCommand=$barrierConnection.CreateCommand();$spidCommand.CommandText='SELECT @@SPID;';$successorSession=[int]$spidCommand.ExecuteScalar();$spidCommand.Dispose()
        $barrierMark=Get-Mark
        $barrierWorker=Start-WorkerAsync $databaseName
        $deadline=(Get-Date).AddSeconds(20);$waiting=$false
        do {
            $waitState=Invoke-Sql -Db $maintenanceName -Query "SELECT waiting=COUNT(*) FROM sys.dm_tran_locks WHERE request_session_id=$($barrierWorker.SessionId) AND resource_type=N'APPLICATION' AND request_status=N'WAIT';"
            if(-not $waitState.ExitCode -and [int]$waitState.DataSet.Tables[0].Rows[0]['waiting'] -gt 0){$waiting=$true;break}
            Start-Sleep -Milliseconds 100
        } while((Get-Date) -lt $deadline)
        if(-not $waiting){throw 'The instrumented worker did not reach the lookup-release barrier.'}

        $r=Invoke-Sql -Db $maintenanceName -Query "DECLARE @successor_start datetime2(7)=SYSDATETIME(); UPDATE dbo.QueueStatistic SET TableStartTime=@successor_start,SessionID=$successorSession,RequestID=NULL,RequestStartTime=NULL,ClaimLoginTime=SYSDATETIME(),LastStatCompletedAt=NULL WHERE QueueID=$queueId AND ObjectName=N'OrderArchive' AND TableEndTime IS NULL; SELECT changed=@@ROWCOUNT;"
        if($r.ExitCode -or [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 1){throw 'Could not establish a distinct successor claim.'}
        $beforeResult=Invoke-Sql -Db $maintenanceName -Query "SELECT TableStartTime,SessionID,RequestID,RequestStartTime,ClaimLoginTime,LastStatCompletedAt,TableEndTime,StatsUpdated,StatsFailed,StatsSkipped FROM dbo.QueueStatistic WHERE QueueID=$queueId AND ObjectName=N'OrderArchive';"
        if($beforeResult.ExitCode -or $beforeResult.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not snapshot the successor claim.'}
        $successorBefore=Get-QueueClaimSnapshot $beforeResult.DataSet.Tables[0].Rows[0]
        $lockCommand.CommandText="EXEC sys.sp_releaseapplock @Resource=N'$resource', @LockOwner=N'Session';"
        $null=$lockCommand.ExecuteNonQuery();$barrierHeld=$false
        $workerDeadline=(Get-Date).AddSeconds(35)
        while(-not $barrierWorker.Async.IsCompleted -and (Get-Date) -lt $workerDeadline){Start-Sleep -Milliseconds 100}
        if(-not $barrierWorker.Async.IsCompleted){throw 'The lookup worker did not finish after releasing the barrier.'}
        $barrierResult=Complete-WorkerAsync $barrierWorker;$barrierWorker=$null
        $afterResult=Invoke-Sql -Db $maintenanceName -Query "SELECT TableStartTime,SessionID,RequestID,RequestStartTime,ClaimLoginTime,LastStatCompletedAt,TableEndTime,StatsUpdated,StatsFailed,StatsSkipped FROM dbo.QueueStatistic WHERE QueueID=$queueId AND ObjectName=N'OrderArchive';"
        $barrierCounts=Get-Counts $databaseName $barrierMark
        if($afterResult.ExitCode -or $afterResult.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not read the post-release successor claim.'}
        $successorAfter=Get-QueueClaimSnapshot $afterResult.DataSet.Tables[0].Rows[0]
        $successorUnchanged=(ConvertTo-Json -InputObject $successorBefore -Compress) -ceq (ConvertTo-Json -InputObject $successorAfter -Compress)
        $successorOk=[string]$barrierResult.Summary.Status -eq 'ERROR' -and $barrierResult.ReturnCode -ne 0 -and [string]$barrierResult.Summary.StopReason -eq 'QUEUE_LOOKUP_FAILED' -and
            [string]$barrierResult.Summary.StatusMessage -like '*claim ownership was lost, queue row left unchanged*' -and $successorUnchanged -and
            [int](($barrierCounts|Measure-Object -Property update_count -Sum).Sum) -eq 9 -and @($barrierCounts|Where-Object{[int]$_.update_count -gt 1}).Count -eq 0
        Add-Result 'Lookup failure cannot release a successor claim' $(if($successorOk){'PASS'}else{'FAIL'}) (@{status=$barrierResult.Summary.Status;status_message=$barrierResult.Summary.StatusMessage;return_code=$barrierResult.ReturnCode;stop_reason=$barrierResult.Summary.StopReason;processed=$barrierResult.Summary.StatsProcessed;succeeded=$barrierResult.Summary.StatsSucceeded;remaining=$barrierResult.Summary.StatsRemaining;successor_unchanged=$successorUnchanged;before=$successorBefore;after=$successorAfter;updates=[int](($barrierCounts|Measure-Object -Property update_count -Sum).Sum)}|ConvertTo-Json -Compress)
    } finally {
        if($barrierHeld -and $barrierConnection){try{$lockCommand.CommandText="EXEC sys.sp_releaseapplock @Resource=N'$resource', @LockOwner=N'Session';";$null=$lockCommand.ExecuteNonQuery()}catch{}}
        if($barrierWorker){try{$barrierWorker.Command.Cancel()}catch{};try{$barrierWorker.Command.Dispose()}catch{};try{$barrierWorker.Connection.Dispose()}catch{}}
        if($lockCommand){$lockCommand.Dispose()}
        if($barrierConnection){$barrierConnection.Dispose()}
        Remove-Item -LiteralPath $instrumentedPath -Force -ErrorAction SilentlyContinue
    }

    foreach($claimMode in @('successor','released')) {
        $claimLossName=if($claimMode -eq 'successor'){'Late worker cannot overwrite a successor queue claim'}else{'Late worker continues after its queue claim is released'}
        $claimTrigger='dbo.trg_LateParallelWorkerClaimLoss'
        $claimResource='sp_StatUpdate_claim_loss_'+[guid]::NewGuid().ToString('N')
        $claimBarrierConnection=$null;$claimBarrierCommand=$null;$claimBarrierHeld=$false;$claimWorker=$null
        try {
            $null=Ensure-CompletedQueue $databaseName $queueId
            Reset-QueueClaims $queueId
            Set-StatsStale $databaseName
            $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET DatabaseName=N'$databaseName',TablePriority=CASE ObjectName WHEN N'Orders' THEN 1 WHEN N'Customers' THEN 2 ELSE 3 END WHERE QueueID=$queueId; SELECT changed=@@ROWCOUNT;"
            if($r.ExitCode -or [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 3){throw 'Could not restore all table identities in the claim-loss fixture.'}
            $null=Set-DeadQueueOwner $queueId
            $connectionString="Server=$Server,$Port;Database=$maintenanceName;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
            $claimBarrierConnection=[System.Data.SqlClient.SqlConnection]::new($connectionString);$claimBarrierConnection.Open()
            $claimBarrierCommand=$claimBarrierConnection.CreateCommand()
            $claimBarrierCommand.CommandText='SELECT successor_session=@@SPID,successor_login=CONVERT(varchar(23),login_time,121) FROM sys.dm_exec_sessions WHERE session_id=@@SPID;'
            $successorIdentity=$claimBarrierCommand.ExecuteReader()
            try { if(-not $successorIdentity.Read()){throw 'Could not read the live successor session identity.'};$successorSession=[int]$successorIdentity['successor_session'];$successorLogin=[string]$successorIdentity['successor_login'] } finally { $successorIdentity.Dispose() }
            $sentinelStart='2098-01-02T03:04:05.1234567'
            $sentinelCompleted='2098-01-02T03:04:08'
            $claimMutation=if($claimMode -eq 'successor') {
                "UPDATE dbo.QueueStatistic SET TableStartTime=CONVERT(datetime2(7),'$sentinelStart'),SessionID=$successorSession,RequestID=NULL,RequestStartTime=NULL,ClaimLoginTime=CONVERT(datetime,'$successorLogin',121),LastStatCompletedAt=CONVERT(datetime2(7),'$sentinelCompleted'),TableEndTime=NULL,StatsUpdated=7,StatsFailed=8,StatsSkipped=9 WHERE QueueID=$queueId AND ObjectName=N'Orders';"
            } else {
                "UPDATE dbo.QueueStatistic SET TableStartTime=NULL,SessionID=NULL,RequestID=NULL,RequestStartTime=NULL,ClaimLoginTime=NULL,LastStatCompletedAt=NULL,TableEndTime=NULL,StatsUpdated=0,StatsFailed=0,StatsSkipped=0 WHERE QueueID=$queueId AND ObjectName=N'Orders';"
            }
            $triggerSql=@"
CREATE TRIGGER $claimTrigger ON dbo.CommandLog AFTER UPDATE AS
BEGIN
    SET NOCOUNT ON;
    IF EXISTS (SELECT 1 FROM inserted WHERE CommandType=N'UPDATE_STATISTICS' AND EndTime IS NOT NULL AND DatabaseName=N'$databaseName' AND ObjectName=N'Orders' AND StatisticsName=N'st_Orders_e')
    BEGIN
        $claimMutation
        DECLARE @test_lock_result int;
        EXEC @test_lock_result=sys.sp_getapplock @Resource=N'$claimResource',@LockMode=N'Shared',@LockOwner=N'Session',@LockTimeout=30000;
        IF @test_lock_result<0 THROW 51010,'Queue claim fixture barrier failed.',1;
        EXEC sys.sp_releaseapplock @Resource=N'$claimResource',@LockOwner=N'Session';
    END;
END;
"@
            $r=Invoke-Sql -Db $maintenanceName -Query $triggerSql
            if($r.ExitCode){throw "Could not create the $claimMode queue-claim fixture: $($r.Error)"}
            $claimBarrierCommand.CommandText="DECLARE @lock_result int; EXEC @lock_result=sys.sp_getapplock @Resource=N'$claimResource',@LockMode=N'Exclusive',@LockOwner=N'Session',@LockTimeout=0; SELECT @lock_result;"
            if([int]$claimBarrierCommand.ExecuteScalar() -lt 0){throw 'Could not take the queue-claim fixture barrier.'}
            $claimBarrierHeld=$true
            $claimMark=Get-Mark
            $claimWorker=Start-WorkerAsync $databaseName
            $deadline=(Get-Date).AddSeconds(45);$triggerWaiting=$false
            do {
                $waitState=Invoke-Sql -Db $maintenanceName -Query "SELECT waiting=COUNT(*) FROM sys.dm_tran_locks WHERE request_session_id=$($claimWorker.SessionId) AND resource_type=N'APPLICATION' AND request_status=N'WAIT';"
                if(-not $waitState.ExitCode -and [int]$waitState.DataSet.Tables[0].Rows[0]['waiting'] -gt 0){$triggerWaiting=$true;break}
                Start-Sleep -Milliseconds 100
            } while((Get-Date) -lt $deadline)
            if(-not $triggerWaiting){throw "The $claimMode queue-claim fixture did not reach its barrier after updating the first table."}
            $stagedClaimResult=Invoke-Sql -Db $maintenanceName -Query "SELECT TableStartTime,SessionID,RequestID,RequestStartTime,ClaimLoginTime,LastStatCompletedAt,TableEndTime,StatsUpdated,StatsFailed,StatsSkipped FROM dbo.QueueStatistic WITH (NOLOCK) WHERE QueueID=$queueId AND ObjectName=N'Orders';"
            if($stagedClaimResult.ExitCode -or $stagedClaimResult.DataSet.Tables[0].Rows.Count -ne 1){throw "Could not verify the $claimMode claim mutation while its fixture barrier was held."}
            $stagedClaim=Get-QueueClaimSnapshot $stagedClaimResult.DataSet.Tables[0].Rows[0]
            $claimBarrierCommand.CommandText="EXEC sys.sp_releaseapplock @Resource=N'$claimResource',@LockOwner=N'Session';"
            $null=$claimBarrierCommand.ExecuteNonQuery();$claimBarrierHeld=$false
            $deadline=(Get-Date).AddSeconds(60)
            while(-not $claimWorker.Async.IsCompleted -and (Get-Date) -lt $deadline){Start-Sleep -Milliseconds 100}
            if(-not $claimWorker.Async.IsCompleted){throw "The $claimMode queue-claim worker did not finish after releasing the barrier."}
            $claimResult=Complete-WorkerAsync $claimWorker;$claimWorker=$null
            $claimJsonStatus=Get-EndJsonStatus $claimMark
            $claimCounts=Get-Counts $databaseName $claimMark
            $claimUpdates=[int](($claimCounts|Measure-Object -Property update_count -Sum).Sum)
            $claimRowResult=Invoke-Sql -Db $maintenanceName -Query "SELECT TableStartTime,SessionID,RequestID,RequestStartTime,ClaimLoginTime,LastStatCompletedAt,TableEndTime,StatsUpdated,StatsFailed,StatsSkipped FROM dbo.QueueStatistic WHERE QueueID=$queueId AND ObjectName=N'Orders';"
            if($claimRowResult.ExitCode -or $claimRowResult.DataSet.Tables[0].Rows.Count -ne 1){throw "Could not read the $claimMode queue row after the worker finished."}
            $claimRow=Get-QueueClaimSnapshot $claimRowResult.DataSet.Tables[0].Rows[0]
            if($claimMode -eq 'successor') {
                $claimRowPreserved=$claimRow.TableStartTime -eq ([datetime]::Parse($sentinelStart).ToString('O')) -and $claimRow.SessionID -eq [string]$successorSession -and $claimRow.RequestID -eq '<NULL>' -and $claimRow.RequestStartTime -eq '<NULL>' -and $claimRow.ClaimLoginTime -eq ([datetime]::Parse($successorLogin).ToString('O')) -and $claimRow.LastStatCompletedAt -eq ([datetime]::Parse($sentinelCompleted).ToString('O')) -and $claimRow.TableEndTime -eq '<NULL>' -and $claimRow.StatsUpdated -eq '7' -and $claimRow.StatsFailed -eq '8' -and $claimRow.StatsSkipped -eq '9'
                $claimOk=$claimRowPreserved -and [string]$claimResult.Summary.Status -eq 'WARNING' -and $claimJsonStatus -eq 'WARNING' -and $claimResult.ReturnCode -eq 0 -and [string]$claimResult.Summary.WarningsCodes -match '(^|\|)QUEUE_CLAIM_LOST($|\|)' -and $claimUpdates -eq 12 -and @($claimCounts|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0
            } else {
                $claimOk=[string]$claimResult.Summary.Status -eq 'WARNING' -and $claimJsonStatus -eq 'WARNING' -and $claimResult.ReturnCode -eq 0 -and [string]$claimResult.Summary.WarningsCodes -match '(^|\|)QUEUE_CLAIM_LOST($|\|)' -and $claimUpdates -eq 12 -and @($claimCounts|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0 -and [int]$claimResult.Summary.StatsRemaining -eq 0 -and [string]$claimResult.Summary.Warnings -notmatch 'SILENT_NOOP'
                $claimRowPreserved=$null
            }
            Add-Result $claimLossName $(if($claimOk){'PASS'}else{'FAIL'}) (@{mode=$claimMode;status=$claimResult.Summary.Status;json_status=$claimJsonStatus;return_code=$claimResult.ReturnCode;warnings_codes=$claimResult.Summary.WarningsCodes;stats_processed=$claimResult.Summary.StatsProcessed;stats_succeeded=$claimResult.Summary.StatsSucceeded;stats_remaining=$claimResult.Summary.StatsRemaining;updates=$claimUpdates;all_updates_once=@($claimCounts|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0;staged_row=$stagedClaim;row_preserved=$claimRowPreserved;row=$claimRow}|ConvertTo-Json -Compress)
        } catch {
            Add-Result $claimLossName 'FAIL' $_.Exception.Message.Replace($Password,'***')
        } finally {
            if($claimBarrierHeld -and $claimBarrierCommand){try{$claimBarrierCommand.CommandText="EXEC sys.sp_releaseapplock @Resource=N'$claimResource',@LockOwner=N'Session';";$null=$claimBarrierCommand.ExecuteNonQuery()}catch{}}
            if($claimWorker){try{$claimWorker.Command.Cancel()}catch{};try{$claimWorker.Command.Dispose()}catch{};try{$claimWorker.Connection.Dispose()}catch{}}
            if($claimBarrierCommand){$claimBarrierCommand.Dispose()}
            if($claimBarrierConnection){$claimBarrierConnection.Dispose()}
            $r=Invoke-Sql -Db $maintenanceName -Query "DROP TRIGGER IF EXISTS $claimTrigger;"
            if($r.ExitCode){throw "Could not remove the $claimMode queue-claim fixture trigger."}
        }
    }

    $failedPeerName='Parallel peer failures are reported instead of credited as clean completion'
    $failedPeerMaintenanceOriginal=$maintenanceName;$failedPeerMaintenanceName='ParallelPeerFailures_'+[guid]::NewGuid().ToString('N').Substring(0,8);$failedPeerMaintenanceCreated=$false;$joinerOwner=$null
    try {
        New-MaintenanceDatabase $failedPeerMaintenanceName;$failedPeerMaintenanceCreated=$true;$maintenanceName=$failedPeerMaintenanceName
        Set-StatsStale $databaseName
        $seed=Invoke-Worker $databaseName
        if([string]$seed.Summary.Status -ne 'SUCCESS' -or $seed.ReturnCode -ne 0){throw 'Could not seed the failed-peer queue.'}
        $q=Invoke-Sql -Db $maintenanceName -Query "SELECT TOP(1) QueueID FROM dbo.Queue WHERE Parameters LIKE N'%$databaseName%' ORDER BY QueueID DESC;"
        if($q.ExitCode -or $q.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the failed-peer queue.'}
        $failedPeerQueueId=[int]$q.DataSet.Tables[0].Rows[0]['QueueID']
        $joinerOwner=Invoke-Worker $databaseName -KeepConnection
        if([string]$joinerOwner.Summary.Status -ne 'SUCCESS' -or $joinerOwner.ReturnCode -ne 0){throw 'Could not establish a live queue owner for the failed-peer joiner case.'}
        Set-StatsStale $databaseName
        $r=Invoke-Sql -Db $maintenanceName -Query "UPDATE dbo.QueueStatistic SET TableEndTime=DATEADD(HOUR,1,SYSDATETIME()),StatsUpdated=0,StatsFailed=StatsCount,StatsSkipped=0 WHERE QueueID=$failedPeerQueueId; SELECT changed=@@ROWCOUNT;"
        if($r.ExitCode -or [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 3){throw 'Could not stage completed rows with failed peer statistics.'}
        $failedPeerMark=Get-Mark
        $failedPeer=Invoke-Worker $databaseName
        $failedPeerJsonStatus=Get-EndJsonStatus $failedPeerMark
        $failedPeerCounts=Get-Counts $databaseName $failedPeerMark
        $failedPeerUpdates=[int](($failedPeerCounts|Measure-Object -Property update_count -Sum).Sum)
        $failedPeerText=[string]$failedPeer.Summary.Warnings
        $joinedExistingQueue=@($failedPeer.Messages|Where-Object{$_ -match 'Joined existing queue'}).Count -gt 0
        $failedPeerOk=$joinedExistingQueue -and $failedPeerUpdates -eq 0 -and [string]$failedPeer.Summary.Status -eq 'WARNING' -and $failedPeerJsonStatus -eq 'WARNING' -and $failedPeer.ReturnCode -eq 0 -and [string]$failedPeer.Summary.WarningsCodes -match '(^|\|)QUEUE_COMPLETED_BY_PEER($|\|)' -and $failedPeerText -match '12' -and $failedPeerText -match 'QUEUE_COMPLETED_BY_PEER' -and [string]$failedPeer.Summary.WarningsCodes -notmatch 'QUEUE_ALREADY_SATISFIED'
        Add-Result $failedPeerName $(if($failedPeerOk){'PASS'}else{'FAIL'}) (@{joined_existing_queue=$joinedExistingQueue;status=$failedPeer.Summary.Status;json_status=$failedPeerJsonStatus;return_code=$failedPeer.ReturnCode;warnings_codes=$failedPeer.Summary.WarningsCodes;warnings=$failedPeerText;updates=$failedPeerUpdates;stale_statistics=12;ok=$failedPeerOk}|ConvertTo-Json -Compress)
    } catch {
        Add-Result $failedPeerName 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally {
        if($joinerOwner -and $joinerOwner.Connection){$joinerOwner.Connection.Dispose()}
        $maintenanceName=$failedPeerMaintenanceOriginal
        if($failedPeerMaintenanceCreated){Remove-MaintenanceDatabase $failedPeerMaintenanceName}
    }

    $combinedName='Failed statistic remains ERROR when the queue claim is lost'
    $combinedMaintenanceOriginal=$maintenanceName;$combinedMaintenanceName='ClaimFailureCombined_'+[guid]::NewGuid().ToString('N').Substring(0,8);$combinedMaintenanceCreated=$false
    $combinedDatabaseTrigger='trg_LateParallelWorkerCombinedFailure_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $combinedLogTrigger='dbo.trg_LateParallelWorkerCombinedClaim_'+[guid]::NewGuid().ToString('N').Substring(0,8)
    $combinedDatabaseTriggerCreated=$false;$combinedLogTriggerCreated=$false;$combinedSuccessorConnection=$null
    try {
        New-MaintenanceDatabase $combinedMaintenanceName;$combinedMaintenanceCreated=$true;$maintenanceName=$combinedMaintenanceName
        Set-StatsStale $databaseName
        $combinedSeed=Invoke-Worker $databaseName
        if([string]$combinedSeed.Summary.Status -ne 'SUCCESS' -or $combinedSeed.ReturnCode -ne 0){throw 'Could not seed the combined claim-loss queue.'}
        $combinedQueueResult=Invoke-Sql -Db $maintenanceName -Query "SELECT TOP(1) QueueID FROM dbo.Queue WHERE Parameters LIKE N'%$databaseName%' ORDER BY QueueID DESC;"
        if($combinedQueueResult.ExitCode -or $combinedQueueResult.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the combined claim-loss queue.'}
        $combinedQueueId=[int]$combinedQueueResult.DataSet.Tables[0].Rows[0]['QueueID']
        Reset-QueueClaims $combinedQueueId
        Set-StatsStale $databaseName

        $combinedConnectionString="Server=$Server,$Port;Database=$maintenanceName;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
        $combinedSuccessorConnection=[System.Data.SqlClient.SqlConnection]::new($combinedConnectionString);$combinedSuccessorConnection.Open()
        $combinedIdentityCommand=$combinedSuccessorConnection.CreateCommand()
        $combinedIdentityCommand.CommandText='SELECT successor_session=@@SPID,successor_login=CONVERT(varchar(23),login_time,121) FROM sys.dm_exec_sessions WHERE session_id=@@SPID;'
        $combinedIdentityReader=$combinedIdentityCommand.ExecuteReader()
        try { if(-not $combinedIdentityReader.Read()){throw 'Could not read the combined successor session identity.'};$combinedSuccessorSession=[int]$combinedIdentityReader['successor_session'];$combinedSuccessorLogin=[string]$combinedIdentityReader['successor_login'] } finally { $combinedIdentityReader.Dispose();$combinedIdentityCommand.Dispose() }
        $combinedSentinelStart='2098-02-03T04:05:06.1234567';$combinedSentinelCompleted='2098-02-03T04:05:07'
        $combinedDatabaseTriggerSql=@"
CREATE TRIGGER [$combinedDatabaseTrigger] ON DATABASE FOR UPDATE_STATISTICS
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @command nvarchar(max)=EVENTDATA().value('(/EVENT_INSTANCE/TSQLCommand/CommandText)[1]','nvarchar(max)');
    IF CHARINDEX(N'[st_Orders_e]',@command)>0
        THROW 51100,'Injected one-stat failure for the claim-loss regression.',1;
END;
"@
        $r=Invoke-Sql -Db $databaseName -Query $combinedDatabaseTriggerSql
        if($r.ExitCode){throw 'Could not create the combined one-stat failure trigger.'};$combinedDatabaseTriggerCreated=$true
        $combinedLogTriggerSql=@"
CREATE TRIGGER $combinedLogTrigger ON dbo.CommandLog AFTER UPDATE AS
BEGIN
    SET NOCOUNT ON;
    IF EXISTS (SELECT 1 FROM inserted WHERE CommandType=N'UPDATE_STATISTICS' AND ErrorNumber=51100 AND DatabaseName=N'$databaseName' AND ObjectName=N'Orders' AND StatisticsName=N'st_Orders_e')
        UPDATE qs
        SET TableStartTime=CONVERT(datetime2(7),'$combinedSentinelStart'),SessionID=$combinedSuccessorSession,
            RequestID=NULL,RequestStartTime=NULL,ClaimLoginTime=CONVERT(datetime,'$combinedSuccessorLogin',121),
            LastStatCompletedAt=CONVERT(datetime2(7),'$combinedSentinelCompleted'),TableEndTime=NULL,
            StatsUpdated=7,StatsFailed=8,StatsSkipped=9
        FROM dbo.QueueStatistic AS qs
        WHERE qs.QueueID=$combinedQueueId AND qs.ObjectName=N'Orders';
END;
"@
        $r=Invoke-Sql -Db $maintenanceName -Query $combinedLogTriggerSql
        if($r.ExitCode){throw 'Could not create the combined failed-log claim mutation trigger.'};$combinedLogTriggerCreated=$true

        $combinedMark=Get-Mark
        $combinedResult=Invoke-Worker $databaseName -FireInfoMessageOnUserErrors
        $combinedJsonStatus=Get-EndJsonStatus $combinedMark
        $combinedErrorResult=Invoke-Sql -Db $maintenanceName -Query "SELECT error_number=ErrorNumber FROM dbo.CommandLog WHERE ID>$combinedMark AND CommandType=N'UPDATE_STATISTICS' AND StatisticsName=N'st_Orders_e' AND ErrorNumber=51100;"
        $combinedRowResult=Invoke-Sql -Db $maintenanceName -Query "SELECT TableStartTime,SessionID,RequestID,RequestStartTime,ClaimLoginTime,LastStatCompletedAt,TableEndTime,StatsUpdated,StatsFailed,StatsSkipped FROM dbo.QueueStatistic WHERE QueueID=$combinedQueueId AND ObjectName=N'Orders';"
        if($combinedErrorResult.ExitCode -or $combinedRowResult.ExitCode -or $combinedRowResult.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not read the combined claim-loss evidence.'}
        $combinedErrorCount=$combinedErrorResult.DataSet.Tables[0].Rows.Count
        $combinedRow=Get-QueueClaimSnapshot $combinedRowResult.DataSet.Tables[0].Rows[0]
        $combinedRowPreserved=$combinedRow.TableStartTime -eq ([datetime]::Parse($combinedSentinelStart).ToString('O')) -and $combinedRow.SessionID -eq [string]$combinedSuccessorSession -and $combinedRow.RequestID -eq '<NULL>' -and $combinedRow.RequestStartTime -eq '<NULL>' -and $combinedRow.ClaimLoginTime -eq ([datetime]::Parse($combinedSuccessorLogin).ToString('O')) -and $combinedRow.LastStatCompletedAt -eq ([datetime]::Parse($combinedSentinelCompleted).ToString('O')) -and $combinedRow.TableEndTime -eq '<NULL>' -and $combinedRow.StatsUpdated -eq '7' -and $combinedRow.StatsFailed -eq '8' -and $combinedRow.StatsSkipped -eq '9'
        $combinedOk=$combinedErrorCount -eq 1 -and [string]$combinedResult.Summary.Status -eq 'ERROR' -and $combinedJsonStatus -eq 'ERROR' -and [int]$combinedResult.Summary.StatsFailed -eq 1 -and [string]$combinedResult.Summary.StatusMessage -match 'Failed: 1 stat\(s\)' -and [string]$combinedResult.Summary.WarningsCodes -match '(^|\|)QUEUE_CLAIM_LOST($|\|)' -and $combinedRowPreserved
        Add-Result $combinedName $(if($combinedOk){'PASS'}else{'FAIL'}) (@{status=$combinedResult.Summary.Status;json_status=$combinedJsonStatus;return_code=$combinedResult.ReturnCode;stats_failed=$combinedResult.Summary.StatsFailed;status_message=$combinedResult.Summary.StatusMessage;warnings_codes=$combinedResult.Summary.WarningsCodes;failed_log_rows=$combinedErrorCount;successor_row_preserved=$combinedRowPreserved;row=$combinedRow}|ConvertTo-Json -Compress)
    } catch {
        Add-Result $combinedName 'FAIL' $_.Exception.Message.Replace($Password,'***')
    } finally {
        if($combinedLogTriggerCreated){$r=Invoke-Sql -Db $maintenanceName -Query "DROP TRIGGER IF EXISTS $combinedLogTrigger;";if($r.ExitCode){throw 'Could not remove the combined failed-log claim mutation trigger.'}}
        if($combinedDatabaseTriggerCreated){$r=Invoke-Sql -Db $databaseName -Query "DROP TRIGGER [$combinedDatabaseTrigger] ON DATABASE;";if($r.ExitCode){throw 'Could not remove the combined one-stat failure trigger.'}}
        if($combinedSuccessorConnection){$combinedSuccessorConnection.Dispose()}
        $maintenanceName=$combinedMaintenanceOriginal
        if($combinedMaintenanceCreated){Remove-MaintenanceDatabase $combinedMaintenanceName}
    }
} catch { $result='FAIL'; $detail=$_.Exception.Message.Replace($Password,'***') }
finally {
    if($failedLookupConnection){$failedLookupConnection.Dispose()}
    if($databaseCreated){$r=Invoke-Sql -Query "ALTER DATABASE [$databaseName] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$databaseName];";if($r.ExitCode){$result='FAIL';$detail+='; target test database cleanup failed.'}}
    if($successorMaintenanceCreated){$maintenanceName=$successorMaintenanceOriginal;Remove-MaintenanceDatabase $successorMaintenanceName}
    if($maintenanceCreated){$r=Invoke-Sql -Query "ALTER DATABASE [$maintenanceName] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$maintenanceName];";if($r.ExitCode){$result='FAIL';$detail+='; maintenance test database cleanup failed.'}}
}

$previewDatabaseName='ParallelPreview_'+[guid]::NewGuid().ToString('N').Substring(0,8)
$previewTables='dbo.Orders,dbo.Customers,dbo.OrderArchive'
$previewDatabaseCreated=$false;$previewMaintenanceOriginal=$maintenanceName;$previewMaintenanceName='ParallelPreviewHarness_'+[guid]::NewGuid().ToString('N').Substring(0,8)
$previewMaintenanceCreated=$false;$previewQueueHolder=$null;$previewQueueSeedConnection=$null
try {
    $r=Invoke-Sql -Query "CREATE DATABASE [$previewDatabaseName]; ALTER DATABASE [$previewDatabaseName] SET AUTO_UPDATE_STATISTICS OFF;"
    if($r.ExitCode){throw "Could not create preview target database: $($r.Error)"};$previewDatabaseCreated=$true
    $previewSchema=@"
CREATE TABLE dbo.Orders(id int NOT NULL PRIMARY KEY,a int NOT NULL,b int NOT NULL,c int NOT NULL,d int NOT NULL,e int NOT NULL);
CREATE TABLE dbo.Customers(id int NOT NULL PRIMARY KEY,a int NOT NULL,b int NOT NULL,c int NOT NULL,d int NOT NULL);
CREATE TABLE dbo.OrderArchive(id int NOT NULL PRIMARY KEY,a int NOT NULL,b int NOT NULL,c int NOT NULL);
;WITH n AS (SELECT TOP (20000) rn=ROW_NUMBER() OVER (ORDER BY (SELECT 1)) FROM sys.all_columns x CROSS JOIN sys.all_columns y)
INSERT dbo.Orders SELECT rn,rn%1000,rn%500,rn%100,rn%250,rn%750 FROM n;
INSERT dbo.Customers SELECT id,a,b,c,d FROM dbo.Orders; INSERT dbo.OrderArchive SELECT id,a,b,c FROM dbo.Orders;
CREATE INDEX ix_Orders_a ON dbo.Orders(a); CREATE INDEX ix_Orders_b ON dbo.Orders(b);
CREATE STATISTICS st_Orders_c ON dbo.Orders(c); CREATE STATISTICS st_Orders_d ON dbo.Orders(d); CREATE STATISTICS st_Orders_e ON dbo.Orders(e);
CREATE INDEX ix_Customers_a ON dbo.Customers(a); CREATE INDEX ix_Customers_b ON dbo.Customers(b);
CREATE STATISTICS st_Customers_c ON dbo.Customers(c); CREATE STATISTICS st_Customers_d ON dbo.Customers(d);
CREATE INDEX ix_OrderArchive_a ON dbo.OrderArchive(a); CREATE STATISTICS st_OrderArchive_b ON dbo.OrderArchive(b); CREATE STATISTICS st_OrderArchive_c ON dbo.OrderArchive(c);
UPDATE STATISTICS dbo.Orders WITH FULLSCAN; UPDATE STATISTICS dbo.Customers WITH FULLSCAN; UPDATE STATISTICS dbo.OrderArchive WITH FULLSCAN;
"@
    $r=Invoke-Sql -Db $previewDatabaseName -Query $previewSchema
    if($r.ExitCode){throw "Could not seed preview target statistics: $($r.Error)"}

    New-MaintenanceDatabase $previewMaintenanceName;$previewMaintenanceCreated=$true;$maintenanceName=$previewMaintenanceName
    Set-StatsStale $previewDatabaseName;$previewMark=Get-Mark
    $queueSeed=Invoke-Worker -Database $previewDatabaseName -Tables $previewTables -Parallel 'Y' -KeepConnection
    if([string]$queueSeed.Summary.Status -ne 'SUCCESS' -or $queueSeed.ReturnCode -ne 0){throw 'Could not seed a real parallel queue for the preview check.'}
    $previewQueueSeedConnection=$queueSeed.Connection
    $queueSeedRow=Invoke-Sql -Db $maintenanceName -Query "SELECT TOP(1) QueueID FROM dbo.Queue WHERE Parameters LIKE N'%$previewDatabaseName%' ORDER BY QueueID DESC;"
    if($queueSeedRow.ExitCode -or $queueSeedRow.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not identify the seeded preview queue.'}
    $previewQueueId=[int]$queueSeedRow.DataSet.Tables[0].Rows[0]['QueueID']
    Set-StatsStale $previewDatabaseName;$previewMark=Get-Mark
    $resetQueue=Invoke-Sql -Db $maintenanceName -Query @"
UPDATE dbo.QueueStatistic
SET TablePriority=CASE ObjectName WHEN N'Orders' THEN 1 WHEN N'Customers' THEN 2 ELSE 3 END,
    TableStartTime=NULL,SessionID=NULL,RequestID=NULL,RequestStartTime=NULL,
    ClaimLoginTime=NULL,LastStatCompletedAt=NULL,TableEndTime=NULL,
    StatsUpdated=0,StatsFailed=0,StatsSkipped=0
WHERE QueueID=$previewQueueId;
SELECT changed=@@ROWCOUNT;
"@
    if($resetQueue.ExitCode -or [int]$resetQueue.DataSet.Tables[$resetQueue.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 3){throw 'Could not stage the seeded queue rows.'}
    $previewQueueHolder=Start-QueueHolder -QueueId $previewQueueId -Mode Idle -TableCount 1
    $stagedQueue=Invoke-Sql -Db $maintenanceName -Query "SELECT claimed=SUM(CASE WHEN SessionID=$($previewQueueHolder.SessionId) AND TableStartTime IS NOT NULL AND TableEndTime IS NULL THEN 1 ELSE 0 END),unclaimed=SUM(CASE WHEN TableStartTime IS NULL AND TableEndTime IS NULL THEN 1 ELSE 0 END) FROM dbo.QueueStatistic WHERE QueueID=$previewQueueId;"
    if($stagedQueue.ExitCode -or [int]$stagedQueue.DataSet.Tables[0].Rows[0]['claimed'] -ne 1 -or [int]$stagedQueue.DataSet.Tables[0].Rows[0]['unclaimed'] -ne 2){throw 'Could not stage one live idle claim and two unclaimed queue rows.'}

    $beforeQueue=Invoke-Sql -Db $maintenanceName -Query "SELECT HeaderJson=COALESCE((SELECT q.* FROM dbo.Queue AS q WHERE q.QueueID=$previewQueueId FOR JSON PATH,INCLUDE_NULL_VALUES),'[]'),StatisticJson=COALESCE((SELECT qs.* FROM dbo.QueueStatistic AS qs WHERE qs.QueueID=$previewQueueId ORDER BY qs.TablePriority,qs.DatabaseName,qs.SchemaName,qs.ObjectName FOR JSON PATH,INCLUDE_NULL_VALUES),'[]');"
    if($beforeQueue.ExitCode -or $beforeQueue.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not snapshot all live queue columns before preview.'}
    $previewCall=Invoke-Worker -Database $previewDatabaseName -Tables $previewTables -Parallel 'Y' -Execute 'N'
    $afterQueue=Invoke-Sql -Db $maintenanceName -Query "SELECT HeaderJson=COALESCE((SELECT q.* FROM dbo.Queue AS q WHERE q.QueueID=$previewQueueId FOR JSON PATH,INCLUDE_NULL_VALUES),'[]'),StatisticJson=COALESCE((SELECT qs.* FROM dbo.QueueStatistic AS qs WHERE qs.QueueID=$previewQueueId ORDER BY qs.TablePriority,qs.DatabaseName,qs.SchemaName,qs.ObjectName FOR JSON PATH,INCLUDE_NULL_VALUES),'[]');"
    $previewRows=Invoke-Sql -Db $maintenanceName -Query "SELECT rows_for_preview=COUNT(*),ended=COALESCE(SUM(CASE WHEN TableEndTime IS NOT NULL THEN 1 ELSE 0 END),0),zero_counts=COALESCE(SUM(CASE WHEN StatsUpdated=0 AND StatsFailed=0 AND StatsSkipped=0 THEN 1 ELSE 0 END),0) FROM dbo.QueueStatistic WHERE QueueID=$previewQueueId AND SessionID=$($previewCall.SessionId);"
    $countsDuringPreview=Get-Counts $previewDatabaseName $previewMark
    $staleDuringPreview=Invoke-Sql -Db $previewDatabaseName -Query @"
SELECT stale=COUNT(*) FROM sys.stats AS s CROSS APPLY sys.dm_db_stats_properties(s.object_id,s.stats_id) AS p
WHERE p.modification_counter >= 500 AND ((OBJECT_NAME(s.object_id)=N'Orders' AND s.name IN (N'ix_Orders_a',N'ix_Orders_b',N'st_Orders_c',N'st_Orders_d',N'st_Orders_e')) OR (OBJECT_NAME(s.object_id)=N'Customers' AND s.name IN (N'ix_Customers_a',N'ix_Customers_b',N'st_Customers_c',N'st_Customers_d')) OR (OBJECT_NAME(s.object_id)=N'OrderArchive' AND s.name IN (N'ix_OrderArchive_a',N'st_OrderArchive_b',N'st_OrderArchive_c')));
"@
    if($afterQueue.ExitCode -or $previewRows.ExitCode -or $staleDuringPreview.ExitCode){throw 'Could not capture all post-preview queue and stale-stat evidence.'}
    $queueUnchanged=[string]$beforeQueue.DataSet.Tables[0].Rows[0]['HeaderJson'] -ceq [string]$afterQueue.DataSet.Tables[0].Rows[0]['HeaderJson'] -and [string]$beforeQueue.DataSet.Tables[0].Rows[0]['StatisticJson'] -ceq [string]$afterQueue.DataSet.Tables[0].Rows[0]['StatisticJson']
    $previewUpdateCount=[int](($countsDuringPreview|Measure-Object -Property update_count -Sum).Sum)
    $previewCandidateText=$previewCall.Messages -join "`n"
    $previewListedCandidates=@($previewCall.Candidates).Count -eq [int]$previewCall.Summary.StatsFound -and @($previewCall.Candidates|Where-Object{$_ -match 'dbo\.(Orders|Customers|OrderArchive)\.'}).Count -ge 12
    $previewIgnoredLine=$previewCandidateText -match 'Parallel mode is ignored in preview'

    Stop-QueueHolder $previewQueueHolder;$previewQueueHolder=$null
    if($previewQueueSeedConnection){$previewQueueSeedConnection.Dispose();$previewQueueSeedConnection=$null}
    $realWorkerResult=Invoke-Worker -Database $previewDatabaseName -Tables $previewTables -Parallel 'Y' -Execute 'Y'
    $finalCounts=Get-Counts $previewDatabaseName $previewMark
    $finalUpdateCount=[int](($finalCounts|Measure-Object -Property update_count -Sum).Sum)
    $finalUpdatedOnce=@($finalCounts|Where-Object{[int]$_.update_count -eq 1}).Count
    $previewRowsForWorker=@($previewRows.DataSet.Tables[0].Rows|Select-Object -First 1)
    $previewRowCount=[int]$previewRowsForWorker[0]['rows_for_preview'];$previewEndedCount=[int]$previewRowsForWorker[0]['ended'];$previewZeroCount=[int]$previewRowsForWorker[0]['zero_counts']
    $previewCheckOk=$queueUnchanged -and [int]$previewCall.ReturnCode -eq 0 -and $previewListedCandidates -and $previewIgnoredLine -and $previewUpdateCount -eq 0 -and [int]$staleDuringPreview.DataSet.Tables[0].Rows[0]['stale'] -eq 12 -and $previewRowCount -eq 0 -and
        [string]$realWorkerResult.Summary.Status -eq 'SUCCESS' -and $realWorkerResult.ReturnCode -eq 0 -and $finalUpdateCount -eq 12 -and $finalUpdatedOnce -eq 12 -and @($finalCounts|Where-Object{[int]$_.update_count -ne 1}).Count -eq 0
    Add-Result 'Parallel preview leaves a live queue unchanged for its real worker' $(if($previewCheckOk){'PASS'}else{'FAIL'}) (@{queue_unchanged=$queueUnchanged;live_idle_claim_staged=$true;preview_return=$previewCall.ReturnCode;preview_found=$previewCall.Summary.StatsFound;candidate_count=$previewCall.Candidates.Count;preview_listed_candidates=$previewListedCandidates;parallel_ignored_line=$previewIgnoredLine;preview_rows=$previewRowCount;preview_ended_rows=$previewEndedCount;preview_zero_count_rows=$previewZeroCount;updates_during_preview=$previewUpdateCount;stale_during_preview=[int]$staleDuringPreview.DataSet.Tables[0].Rows[0]['stale'];real_worker_status=$realWorkerResult.Summary.Status;real_worker_return=$realWorkerResult.ReturnCode;final_updates=$finalUpdateCount;final_stats_updated_once=$finalUpdatedOnce;before_header=$beforeQueue.DataSet.Tables[0].Rows[0]['HeaderJson'];after_header=$afterQueue.DataSet.Tables[0].Rows[0]['HeaderJson'];before_stat_rows=$beforeQueue.DataSet.Tables[0].Rows[0]['StatisticJson'];after_stat_rows=$afterQueue.DataSet.Tables[0].Rows[0]['StatisticJson']}|ConvertTo-Json -Compress)
} catch {
    Add-Result 'Parallel preview leaves a live queue unchanged for its real worker' 'FAIL' $_.Exception.Message.Replace($Password,'***')
} finally {
    if($previewQueueHolder){Stop-QueueHolder $previewQueueHolder}
    $maintenanceName=$previewMaintenanceOriginal
    if($previewQueueSeedConnection){$previewQueueSeedConnection.Dispose()}
    if($previewMaintenanceCreated){Remove-MaintenanceDatabase $previewMaintenanceName}
}

$emptyPreviewMaintenanceOriginal=$maintenanceName;$emptyPreviewMaintenanceName='ParallelPreviewEmptyHarness_'+[guid]::NewGuid().ToString('N').Substring(0,8);$emptyPreviewMaintenanceCreated=$false
try {
    New-MaintenanceDatabase $emptyPreviewMaintenanceName;$emptyPreviewMaintenanceCreated=$true;$maintenanceName=$emptyPreviewMaintenanceName
    $dropQueue=Invoke-Sql -Db $maintenanceName -Query 'DROP TABLE dbo.Queue;'
    if($dropQueue.ExitCode){throw 'Could not stage a maintenance database without a queue table.'}
    Set-StatsStale $previewDatabaseName
    $emptyPreview=Invoke-Worker -Database $previewDatabaseName -Tables $previewTables -Parallel 'Y' -Execute 'N'
    $emptyState=Invoke-Sql -Db $maintenanceName -Query @"
DECLARE @queue_table_exists bit=CASE WHEN OBJECT_ID(N'dbo.Queue',N'U') IS NULL THEN 0 ELSE 1 END;
DECLARE @per_table_exists bit=CASE WHEN OBJECT_ID(N'dbo.QueueStatistic',N'U') IS NULL THEN 0 ELSE 1 END;
DECLARE @queue_rows bigint=0,@per_table_rows bigint=0;
IF @queue_table_exists=1 EXEC sys.sp_executesql N'SELECT @n=COUNT_BIG(*) FROM dbo.Queue;',N'@n bigint OUTPUT',@n=@queue_rows OUTPUT;
IF @per_table_exists=1 EXEC sys.sp_executesql N'SELECT @n=COUNT_BIG(*) FROM dbo.QueueStatistic;',N'@n bigint OUTPUT',@n=@per_table_rows OUTPUT;
SELECT queue_table_exists=@queue_table_exists,queue_rows=@queue_rows,per_table_queue_exists=@per_table_exists,per_table_queue_rows=@per_table_rows;
"@
    if($emptyState.ExitCode -or $emptyState.DataSet.Tables[0].Rows.Count -ne 1){throw 'Could not inspect the empty queue after preview.'}
    $emptyRow=$emptyState.DataSet.Tables[0].Rows[0];$emptyMessages=$emptyPreview.Messages -join "`n"
    $emptyCandidates=@($emptyPreview.Candidates|Where-Object{$_ -match 'Orders\.|Customers\.|OrderArchive\.'}).Count -eq 12
    $emptyCheckOk=[int]$emptyPreview.ReturnCode -eq 0 -and [int]$emptyPreview.Summary.StatsFound -eq 12 -and $emptyCandidates -and $emptyMessages -match 'Parallel mode is ignored in preview' -and [int64]$emptyRow['queue_rows'] -eq 0 -and [int]$emptyRow['queue_table_exists'] -eq 0 -and [int]$emptyRow['per_table_queue_exists'] -eq 0 -and [int64]$emptyRow['per_table_queue_rows'] -eq 0
    Add-Result 'Parallel preview without an existing queue leaves no queue rows' $(if($emptyCheckOk){'PASS'}else{'FAIL'}) (@{return_code=$emptyPreview.ReturnCode;stats_found=$emptyPreview.Summary.StatsFound;candidate_count=$emptyPreview.Candidates.Count;parallel_ignored_line=$emptyMessages -match 'Parallel mode is ignored in preview';queue_table_exists=[int]$emptyRow['queue_table_exists'];queue_rows=[int64]$emptyRow['queue_rows'];per_table_queue_exists=[int]$emptyRow['per_table_queue_exists'];per_table_queue_rows=[int64]$emptyRow['per_table_queue_rows']}|ConvertTo-Json -Compress)
} catch {
    Add-Result 'Parallel preview without an existing queue leaves no queue rows' 'FAIL' $_.Exception.Message.Replace($Password,'***')
} finally {
    $maintenanceName=$emptyPreviewMaintenanceOriginal
    if($emptyPreviewMaintenanceCreated){Remove-MaintenanceDatabase $emptyPreviewMaintenanceName}
    if($previewDatabaseCreated){$r=Invoke-Sql -Query "ALTER DATABASE [$previewDatabaseName] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$previewDatabaseName];";if($r.ExitCode){throw 'Preview target database cleanup failed.'}}
}

if($ResultsPath){$evidence|ConvertTo-Json -Depth 5|Set-Content -LiteralPath (Join-Path (Split-Path -Parent $ResultsPath) 'late-worker-state-evidence.json') -Encoding utf8}
$endedAt=Get-Date;$duration=[Math]::Max(1,[long](($endedAt-$script:RunStartedAt).TotalMilliseconds))
$null=$results.Add([PSCustomObject]@{Test=$checkName;Result=$result;Detail=$detail;DurationMs=$duration})
Write-Host "  [$result] $checkName$(if($detail){" ($detail)"})" -ForegroundColor $(if($result -eq 'PASS'){'Green'}else{'Red'})
if($ResultsPath){
    $alive=Invoke-Sql -Query 'SELECT CONVERT(nvarchar(64), SERVERPROPERTY(N''ProductVersion'')) AS ProductVersion;'
    $isAlive=$alive.ExitCode -eq 0;$build=if($isAlive){[string]$alive.DataSet.Tables[0].Rows[0]['ProductVersion']}else{'unavailable'}
    $checks=@($results|ForEach-Object{$c=[ordered]@{check=$_.Test;result=$_.Result;duration_ms=[long]$_.DurationMs};if($_.Result -ne 'PASS'){$c.reason=[string]$_.Detail};$c})
    Import-Module (Join-Path $PSScriptRoot 'ReleaseResults.psm1') -Force
    [void](Write-ReleaseRunList -Path $ResultsPath -Commit $commit -SqlVersion $Version -SqlBuild $build -ServerAliveAtEnd $isAlive -Suite 'LateParallelWorker' -ExpectedCount 34 -Checks $checks -StartedAt $script:RunStartedAt -EndedAt $endedAt -DurationMs $duration)
}
if(@($results|Where-Object Result -ne 'PASS').Count -gt 0){exit 1}
