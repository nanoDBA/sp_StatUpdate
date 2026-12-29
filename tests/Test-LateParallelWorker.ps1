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
function Invoke-Worker {
    param([string]$Database, [int]$TimeLimit = -1, [int]$BatchLimit = 0, [string]$Preset = 'DEFAULT', [string]$Tables = '')
    $cs = "Server=$Server,$Port;Database=$maintenanceName;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $connection = [System.Data.SqlClient.SqlConnection]::new($cs); $command = $null; $reader = $null
    $messages=[System.Collections.Generic.List[string]]::new()
    $handler=[System.Data.SqlClient.SqlInfoMessageEventHandler]{param($sender,$eventArgs) foreach($err in $eventArgs.Errors){[void]$messages.Add([string]$err.Message)}}
    $connection.add_InfoMessage($handler)
    try {
        $connection.Open(); $command = $connection.CreateCommand(); $command.CommandTimeout = 300
        $timeArgument = if ($TimeLimit -lt 0) { 'NULL' } else { [string]$TimeLimit }
        $batchArgument = if ($BatchLimit -gt 0) { [string]$BatchLimit } else { 'NULL' }
        $tablesArgument = if ($Tables) { "N'$Tables'" } else { 'NULL' }
        $command.CommandText = @"
DECLARE @procedure_return_code int;
DECLARE @warnings_codes nvarchar(max);
EXEC @procedure_return_code = dbo.sp_StatUpdate
    @Preset = N'$Preset', @Databases = N'$Database', @Tables = $tablesArgument,
    @StatsInParallel = N'Y', @SortOrder = N'QUERY_STORE',
    @QueryStore = N'OFF', @ModificationThreshold = 1, @StatisticsSample = 1,
    @TimeLimit = $timeArgument, @BatchLimit = $batchArgument,
    @WarningsCodesOut = @warnings_codes OUTPUT;
SELECT ProcedureReturnCode = @procedure_return_code, WarningsCodes = @warnings_codes;
"@
        $data = [System.Data.DataSet]::new(); $reader = $command.ExecuteReader()
        do { $table = [System.Data.DataTable]::new(); $table.Load($reader); $null = $data.Tables.Add($table) } while (-not $reader.IsClosed)
        $row = $null
        $returnCode = $null
        $warningsCodes = $null
        foreach ($table in $data.Tables) {
            if ($table.Columns.Contains('Status') -and $table.Rows.Count) { $row = $table.Rows[0] }
            if ($table.Columns.Contains('ProcedureReturnCode') -and $table.Rows.Count) {
                $returnCode = [int]$table.Rows[0]['ProcedureReturnCode']
                if ($table.Columns.Contains('WarningsCodes') -and $table.Rows[0]['WarningsCodes'] -ne [DBNull]::Value) {
                    $warningsCodes = [string]$table.Rows[0]['WarningsCodes']
                }
            }
        }
        if (-not $row) { throw 'The procedure did not return its summary row.' }
        if ($null -eq $returnCode) { throw 'The procedure return code was not captured.' }
        $summary = [ordered]@{}
        foreach ($name in @('Status','StatusMessage','StopReason','StatsFound','StatsProcessed','StatsRemaining','WarningsCodes')) {
            if ($row.Table.Columns.Contains($name)) { $value=$row[$name]; $summary[$name]=if ($value -eq [DBNull]::Value) { $null } else { $value } }
        }
        $summary['WarningsCodes'] = $warningsCodes
        return [PSCustomObject]@{ Summary=$summary; ReturnCode=$returnCode; Messages=@($messages.ToArray()) }
    } finally { if ($reader) { $reader.Dispose() }; if ($command) { $command.Dispose() }; $connection.Dispose() }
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
    $r=Invoke-Sql -Db $maintenanceName -Query 'SELECT max_id=ISNULL(MAX(ID),0) FROM dbo.CommandLog;'
    if ($r.ExitCode) { throw "Could not mark CommandLog: $($r.Error)" }; return [long]$r.DataSet.Tables[0].Rows[0]['max_id']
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
function Get-Counts {
    param([string]$Database,[long]$AfterId)
    $r=Invoke-Sql -Db $maintenanceName -Query @"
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
    param([int]$QueueId)
    $r=Invoke-Sql -Db $maintenanceName -Query @"
UPDATE dbo.QueueStatistic
SET TableStartTime=NULL,TableEndTime=NULL,SessionID=NULL,RequestID=NULL,RequestStartTime=NULL,
    ClaimLoginTime=NULL,LastStatCompletedAt=NULL,StatsUpdated=0,StatsFailed=0,StatsSkipped=0
WHERE QueueID=$QueueId;
SELECT changed=@@ROWCOUNT;
"@
    if($r.ExitCode -or [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['changed'] -ne 3){throw 'Could not reset all queue claims for a worker-state case.'}
}
function Set-DeadQueueOwner {
    param([int]$QueueId)
    $r=Invoke-Sql -Db $maintenanceName -Query @"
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
    if($r.ExitCode -or $r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows.Count -ne 1 -or [int]$r.DataSet.Tables[$r.DataSet.Tables.Count-1].Rows[0]['queue_rows'] -ne 3){throw 'Could not create three unfinished rows owned by a gone session.'}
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
    param([int]$QueueId,[ValidateSet('Running','Idle','Busy')][string]$Mode,[int]$TableCount=3)
    $lastAmbiguousRequest = ''
    for($attempt=1;$attempt -le 5;$attempt++) {
    $connection=$null;$holder=$null;$claim=$null;$wait=$null
    try {
        $cs="Server=$Server,$Port;Database=$maintenanceName;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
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
    ORDER BY ObjectName
)
UPDATE holder_tables
SET TableStartTime=SYSDATETIME(),SessionID=@@SPID,RequestID=@request_id,RequestStartTime=@request_start,
    ClaimLoginTime=@login_time,LastStatCompletedAt=SYSDATETIME()
;
IF @@ROWCOUNT<>$TableCount THROW 51000,'Holder claimed an unexpected number of unfinished tables.',1;
"@
        if($Mode -eq 'Running') {
            $claim.CommandText += "`nWAITFOR DELAY '00:00:30';"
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
            $r=Invoke-Sql -Db $maintenanceName -Query @"
SELECT claimed=COUNT(*),exact_active=COUNT(exact_request.session_id),active_request=COUNT(any_request.session_id)
FROM dbo.QueueStatistic AS qs
OUTER APPLY (SELECT TOP(1) r.session_id FROM sys.dm_exec_requests AS r WHERE r.session_id=qs.SessionID AND r.request_id=qs.RequestID AND r.start_time=qs.RequestStartTime AND r.start_time<=qs.TableStartTime) AS exact_request
OUTER APPLY (SELECT TOP(1) r.session_id FROM sys.dm_exec_requests AS r WHERE r.session_id=qs.SessionID) AS any_request
WHERE qs.QueueID=$QueueId AND qs.TableEndTime IS NULL AND qs.SessionID=$spid;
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
            Start-Sleep -Milliseconds 200
        } while((Get-Date) -lt $deadline)
        if($lastAmbiguousRequest -match "^attempt $attempt ") {
            Stop-QueueHolder $holder
            $holder=$null
            continue
        }
        if([int]$state.claimed -ne $TableCount){throw "Holder did not claim all requested tables (mode=$Mode)."}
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
function Add-Result {
    param([string]$Name,[string]$Value,[string]$Detail)
    $null=$results.Add([PSCustomObject]@{Test=$Name;Result=$Value;Detail=$Detail;DurationMs=1})
    Write-Host "  [$Value] $Name$(if($Detail){" ($Detail)"})" -ForegroundColor $(if($Value -eq 'PASS'){'Green'}else{'Red'})
}

$checkName='Late parallel worker reports peer-completed queue without duplicate updates'
$result='FAIL'; $detail=''; $databaseName='ParallelWorkerState_'+[guid]::NewGuid().ToString('N').Substring(0,8)
$maintenanceName='ParallelWorkerStateHarness_'+[guid]::NewGuid().ToString('N').Substring(0,8)
$databaseCreated=$false; $maintenanceCreated=$false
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

    Set-StatsStale $databaseName; $unfinished=Invoke-Worker $databaseName 0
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

    $holder=$null
    try {
        Reset-QueueClaims $queueId
        Set-StatsStale $databaseName
        $mark=Get-Mark
        $holder=Start-QueueHolder -QueueId $queueId -Mode Running -TableCount 1
        $worker=Invoke-Worker $databaseName 0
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
            $worker=Invoke-Worker $databaseName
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
            $worker=Invoke-Worker $databaseName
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
} catch { $detail=$_.Exception.Message.Replace($Password,'***') }
finally {
    if($databaseCreated){$r=Invoke-Sql -Query "ALTER DATABASE [$databaseName] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$databaseName];";if($r.ExitCode){$result='FAIL';$detail+='; target test database cleanup failed.'}}
    if($maintenanceCreated){$r=Invoke-Sql -Query "ALTER DATABASE [$maintenanceName] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$maintenanceName];";if($r.ExitCode){$result='FAIL';$detail+='; maintenance test database cleanup failed.'}}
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
    [void](Write-ReleaseRunList -Path $ResultsPath -Commit $commit -SqlVersion $Version -SqlBuild $build -ServerAliveAtEnd $isAlive -Suite 'LateParallelWorker' -ExpectedCount 12 -Checks $checks -StartedAt $script:RunStartedAt -EndedAt $endedAt -DurationMs $duration)
}
if(@($results|Where-Object Result -ne 'PASS').Count -gt 0){exit 1}
