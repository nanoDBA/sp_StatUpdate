<#
.SYNOPSIS
    Mop-up discovery and queue-publication failures are reported as errors.
#>
[CmdletBinding()]
param(
    [string]$Server = '127.0.0.1',
    [string]$Password = $(if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $env:SPSTATUPDATE_TEST_SQL_PASSWORD } else { '' }),
    [string[]]$Versions = @('2019','2022','2025'),
    [switch]$SkipSetup,
    [string]$ResultsPath = ''
)

$ErrorActionPreference = 'Stop'
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot = Split-Path -Parent $scriptDir
Import-Module (Join-Path $scriptDir 'StructuredLegacyResults.psm1') -Force
if (-not $Password) { throw 'Release-gate SQL credentials are unavailable.' }
$ports = @{ '2019' = 1434; '2022' = 1432; '2025' = 1431 }
$majors = @{ '2019' = 15; '2022' = 16; '2025' = 17 }
$runStarted = Get-Date
$results = [System.Collections.ArrayList]::new()

function Record {
    param([string]$Name,[bool]$Pass,[string]$Detail)
    $result = [pscustomobject]@{ Test=$Name; Result=$(if($Pass){'PASS'}else{'FAIL'}); Detail=$Detail; DurationMs=0 }
    [void]$script:results.Add($result)
    Write-Host ('  [{0}] {1} ({2})' -f $result.Result,$Name,$Detail) -ForegroundColor $(if($Pass){'Green'}else{'Red'})
}

function Invoke-Sql {
    param([string]$Query,[string]$Database='master',[int]$Timeout=120)
    $cs = "Server=$Server,$port;Database=$Database;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=15"
    $conn = [System.Data.SqlClient.SqlConnection]::new($cs)
    $messages = [System.Collections.ArrayList]::new(); $cmd=$null; $reader=$null
    try {
        $conn.add_InfoMessage({ param($s,$e); [void]$messages.Add($e.Message) })
        $conn.FireInfoMessageEventOnUserErrors = $true
        $conn.Open(); $cmd=$conn.CreateCommand(); $cmd.CommandText=$Query; $cmd.CommandTimeout=$Timeout
        $data=[System.Data.DataSet]::new(); $reader=$cmd.ExecuteReader()
        do { $table=[System.Data.DataTable]::new(); $table.Load($reader); [void]$data.Tables.Add($table) } while (-not $reader.IsClosed)
        return [pscustomobject]@{ ExitCode=0; DataSet=$data; Messages=@($messages) }
    } catch {
        return [pscustomobject]@{ ExitCode=1; DataSet=$null; Messages=@($messages) + [string]$_.Exception.Message }
    } finally { if($reader){$reader.Dispose()}; if($cmd){$cmd.Dispose()}; $conn.Dispose() }
}

function New-WorkDatabase {
    param([string]$Name,[bool]$Priority,[bool]$MopOnly)
    $created = Invoke-Sql "CREATE DATABASE [$Name];"
    if ($created.ExitCode -ne 0) { throw "Could not create isolated test database $Name." }
    $sql = if ($Priority) {
@"
CREATE TABLE dbo.Work (id int IDENTITY PRIMARY KEY, priority_value int NOT NULL, mop_value int NOT NULL);
INSERT dbo.Work(priority_value,mop_value) SELECT TOP (5000) 1,1 FROM sys.all_columns a CROSS JOIN sys.all_columns b;
CREATE STATISTICS st_priority ON dbo.Work(priority_value);
UPDATE STATISTICS dbo.Work;
UPDATE TOP (4000) dbo.Work SET priority_value=priority_value+1;
"@
    } else {
@"
CREATE TABLE dbo.Work (id int IDENTITY PRIMARY KEY, mop_value int NOT NULL);
INSERT dbo.Work(mop_value) SELECT TOP (1000) 1 FROM sys.all_columns a CROSS JOIN sys.all_columns b;
CREATE STATISTICS st_mopup ON dbo.Work(mop_value);
UPDATE STATISTICS dbo.Work;
"@
    }
    $null = Invoke-Sql $sql $Name
    if ($MopOnly) { $null = Invoke-Sql 'UPDATE TOP (10) dbo.Work SET mop_value=mop_value+1;' $Name }
}

function New-PauseTrigger {
    param([string]$DatabaseName,[string]$ObjectName='Work')
    $sql = @"
CREATE OR ALTER TRIGGER dbo.tr_MopFailurePause ON dbo.CommandLog AFTER INSERT AS
BEGIN
    IF EXISTS (SELECT 1 FROM inserted WHERE CommandType=N'UPDATE_STATISTICS' AND DatabaseName=N'$DatabaseName' AND ObjectName=N'$ObjectName' AND EndTime IS NULL)
        WAITFOR DELAY '00:00:15';
END;
"@
    $null = Invoke-Sql $sql
}

function Start-ProcedureJob {
    param([string]$Databases,[string]$Parallel='N',[int]$Threshold=100)
    Start-Job -ScriptBlock {
        param($server,$port,$password,$databases,$parallel,$threshold)
        $cs="Server=$server,$port;Database=master;User Id=sa;Password=$password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=15"
        $conn=[System.Data.SqlClient.SqlConnection]::new($cs);$cmd=$null;$reader=$null;$messages=[System.Collections.ArrayList]::new();$rows=[System.Collections.ArrayList]::new()
        try {
            $conn.add_InfoMessage({param($s,$e);[void]$messages.Add($e.Message)});$conn.FireInfoMessageEventOnUserErrors=$true
            $conn.Open();$cmd=$conn.CreateCommand();$cmd.CommandTimeout=300
            $cmd.CommandText="DECLARE @rc int,@stop nvarchar(50),@warn nvarchar(max),@found int,@processed int,@failed int,@remaining int; EXEC @rc=dbo.sp_StatUpdate @Databases=N'$databases',@MopUpPass=N'Y',@StatsInParallel=N'$parallel',@ModificationThreshold=$threshold,@MopUpMinRemainingSeconds=1,@TimeLimit=300,@LogToTable=N'Y',@Execute=N'Y',@StopReasonOut=@stop OUTPUT,@WarningsCodesOut=@warn OUTPUT,@StatsFoundOut=@found OUTPUT,@StatsProcessedOut=@processed OUTPUT,@StatsFailedOut=@failed OUTPUT,@StatsRemainingOut=@remaining OUTPUT; SELECT @rc AS ReturnCode,@stop AS StopReason,@warn AS WarningsCodes,@found AS StatsFound,@processed AS StatsProcessed,@failed AS StatsFailed,@remaining AS StatsRemaining;"
            $reader=$cmd.ExecuteReader()
            do { while($reader.Read()){$row=[ordered]@{};for($i=0;$i -lt $reader.FieldCount;$i++){$v=$reader.GetValue($i);$row[$reader.GetName($i)]=if($v -is [DBNull]){$null}else{$v}};[void]$rows.Add([pscustomobject]$row)} } while($reader.NextResult())
            [pscustomobject]@{Rows=@($rows);Messages=@($messages);SqlError=$null}
        } catch { [pscustomobject]@{Rows=@($rows);Messages=@($messages);SqlError=$_.Exception.Message} }
        finally {if($reader){$reader.Dispose()};if($cmd){$cmd.Dispose()};$conn.Dispose()}
    } -ArgumentList $Server,$port,$Password,$Databases,$Parallel,$Threshold
}

function Invoke-OfflineDiscoveryCase {
    param([string]$Suffix,[string[]]$DatabaseNames,[string]$Parallel='N',[string]$ThirdDatabase='')
    $primary=$DatabaseNames[0];$failedDb=$DatabaseNames[1]
    $scanNames=@($DatabaseNames)
    New-WorkDatabase -Name $primary -Priority $true -MopOnly $false
    New-WorkDatabase -Name $failedDb -Priority $false -MopOnly $true
    if ($ThirdDatabase) { New-WorkDatabase -Name $ThirdDatabase -Priority $false -MopOnly $true; $scanNames += $ThirdDatabase }
    if ($Parallel -eq 'Y') {
        $null=Invoke-Sql @"
IF OBJECT_ID(N'dbo.Queue',N'U') IS NULL CREATE TABLE dbo.Queue(QueueID int IDENTITY NOT NULL PRIMARY KEY,SchemaName sysname NULL,ObjectName sysname NOT NULL,Parameters nvarchar(max) NULL,QueueStartTime datetime2(7) NULL,SessionID smallint NULL,RequestID int NULL,RequestStartTime datetime NULL,ParameterFingerprint int NULL);
"@
    }
    New-PauseTrigger -DatabaseName $primary
    $job=Start-ProcedureJob -Databases ($scanNames -join ',') -Parallel $Parallel
    try {
        $seen=$false;$deadline=[DateTime]::UtcNow.AddSeconds(30)
        while([DateTime]::UtcNow -lt $deadline -and $job.State -eq 'Running'){
            $probe=Invoke-Sql "SELECT TOP(1) ID FROM dbo.CommandLog WITH (NOLOCK) WHERE CommandType=N'UPDATE_STATISTICS' AND DatabaseName=N'$primary' AND EndTime IS NULL ORDER BY ID DESC;"
            if($probe.ExitCode -eq 0 -and $probe.DataSet.Tables[0].Rows.Count -gt 0){$seen=$true;break};Start-Sleep -Milliseconds 250
        }
        if(-not $seen){$jobOutput=Receive-Job $job -ErrorAction SilentlyContinue|ConvertTo-Json -Depth 4 -Compress;throw "Could not observe the trigger-paused primary update ($Suffix); $jobOutput"}
        $null=Invoke-Sql "ALTER DATABASE [$failedDb] SET OFFLINE WITH ROLLBACK IMMEDIATE;"
        Wait-Job $job -Timeout 90 | Out-Null
        if($job.State -eq 'Running'){Stop-Job $job;throw "Mop-up discovery procedure did not finish ($Suffix)."}
        $outcome=Receive-Job $job
    } finally {
        $null=Invoke-Sql 'DROP TRIGGER dbo.tr_MopFailurePause;'
        $null=Invoke-Sql "ALTER DATABASE [$failedDb] SET ONLINE;"
        Remove-Job $job -Force -ErrorAction SilentlyContinue
    }
    $text=(@($outcome.Messages)|ForEach-Object{[string]$_}) -join "`n"
    $sum=@($outcome.Rows|Where-Object{$_.PSObject.Properties['Status']})|Select-Object -Last 1
    $ret=@($outcome.Rows|Where-Object{$_.PSObject.Properties['ReturnCode']})|Select-Object -Last 1
    $db1Updates=if($sum -and $sum.PSObject.Properties['StatsSucceeded']){[int]$sum.StatsSucceeded}else{-1}
    $failedDbStale=Invoke-Sql "SELECT p.modification_counter FROM sys.stats s CROSS APPLY sys.dm_db_stats_properties(s.object_id,s.stats_id) p WHERE OBJECT_NAME(s.object_id)=N'Work' AND s.name=N'st_mopup';" $failedDb
    $stale=if($failedDbStale.ExitCode -eq 0 -and $failedDbStale.DataSet.Tables[0].Rows.Count -gt 0){[int]$failedDbStale.DataSet.Tables[0].Rows[0].modification_counter}else{-1}
    [pscustomobject]@{Summary=$sum;Return=$ret;Messages=$text;PrimaryUpdates=$db1Updates;FailedDbStale=$stale}
}

function Invoke-QueuePublicationCase {
    $db='MopQueueTest'
    $null=Invoke-Sql "CREATE DATABASE [$db];"
    $null=Invoke-Sql @"
IF OBJECT_ID(N'dbo.Queue',N'U') IS NULL CREATE TABLE dbo.Queue(QueueID int IDENTITY NOT NULL PRIMARY KEY,SchemaName sysname NULL,ObjectName sysname NOT NULL,Parameters nvarchar(max) NULL,QueueStartTime datetime2(7) NULL,SessionID smallint NULL,RequestID int NULL,RequestStartTime datetime NULL,ParameterFingerprint int NULL);
"@
    $warm=Invoke-Sql "EXEC dbo.sp_StatUpdate @Databases=N'$db',@MopUpPass=N'Y',@StatsInParallel=N'Y',@TimeLimit=300,@LogToTable=N'Y',@Execute=N'Y';"
    if (-not $warm.DataSet -or (Invoke-Sql "SELECT OBJECT_ID(N'dbo.QueueStatistic',N'U') AS QueueStatisticId;").DataSet.Tables[0].Rows[0].QueueStatisticId -is [DBNull]) {
        throw 'Parallel warmup did not create QueueStatistic.'
    }
    $fixture=@"
CREATE TABLE dbo.P(id int IDENTITY PRIMARY KEY,priority_value int NOT NULL,mop_value int NOT NULL);
INSERT dbo.P(priority_value,mop_value) SELECT TOP (5000) 1,1 FROM sys.all_columns a CROSS JOIN sys.all_columns b;
CREATE STATISTICS st_priority ON dbo.P(priority_value);
CREATE STATISTICS st_P_mopup ON dbo.P(mop_value);
UPDATE STATISTICS dbo.P;
UPDATE TOP (4000) dbo.P SET priority_value=priority_value+1;
UPDATE TOP (10) dbo.P SET mop_value=mop_value+1;
CREATE TABLE dbo.M(id int IDENTITY PRIMARY KEY,mop_value int NOT NULL);
INSERT dbo.M(mop_value) SELECT TOP (1000) 1 FROM sys.all_columns a CROSS JOIN sys.all_columns b;
CREATE STATISTICS st_M_mopup ON dbo.M(mop_value);
UPDATE STATISTICS dbo.M;
UPDATE TOP (10) dbo.M SET mop_value=mop_value+1;
"@
    $null=Invoke-Sql $fixture $db
    $null=Invoke-Sql @"
DELETE FROM dbo.QueueStatistic;
DELETE FROM dbo.Queue;
ALTER TABLE dbo.QueueStatistic WITH NOCHECK ADD CONSTRAINT CK_MopQueueRejectM CHECK(ObjectName<>N'M');
"@
    $null=Invoke-Sql @"
CREATE OR ALTER TRIGGER dbo.tr_MopQueuePause ON dbo.CommandLog AFTER INSERT AS
BEGIN
    IF EXISTS(SELECT 1 FROM inserted WHERE CommandType=N'UPDATE_STATISTICS' AND DatabaseName=N'MopQueueTest' AND ObjectName=N'P' AND EndTime IS NULL)
        WAITFOR DELAY '00:00:15';
END;
"@
    $job=Start-ProcedureJob -Databases $db -Parallel 'Y'
    try {
        $claim=$null;$deadline=[DateTime]::UtcNow.AddSeconds(30)
        while([DateTime]::UtcNow -lt $deadline -and $job.State -eq 'Running'){
            $probe=Invoke-Sql "SELECT TOP(1) QueueID,TableStartTime FROM dbo.QueueStatistic WITH(NOLOCK) WHERE ObjectName=N'P' AND TableStartTime IS NOT NULL ORDER BY QueueID DESC;"
            if($probe.ExitCode -eq 0 -and $probe.DataSet.Tables.Count -gt 0 -and $probe.DataSet.Tables[0].Rows.Count -gt 0){$claim=$probe.DataSet.Tables[0].Rows[0];break};Start-Sleep -Milliseconds 250
        }
        if(-not $claim){$detail=Receive-Job $job -ErrorAction SilentlyContinue|ConvertTo-Json -Depth 3 -Compress;throw "Could not observe claimed queue row P; $detail"}
        Wait-Job $job -Timeout 90|Out-Null
        if($job.State -eq 'Running'){Stop-Job $job;throw 'Queue publication procedure did not finish.'}
        $outcome=Receive-Job $job
    } finally { $null=Invoke-Sql 'DROP TRIGGER dbo.tr_MopQueuePause;'; Remove-Job $job -Force -ErrorAction SilentlyContinue }
    $summary=@($outcome.Rows|Where-Object{$_.PSObject.Properties['Status']})|Select-Object -Last 1
    $ret=@($outcome.Rows|Where-Object{$_.PSObject.Properties['ReturnCode']})|Select-Object -Last 1
    $qid=[int]$claim.QueueID
    $qstate=Invoke-Sql "SELECT RowsForRun=(SELECT COUNT(*) FROM dbo.QueueStatistic WHERE QueueID=$qid),EndedP=(SELECT COUNT(*) FROM dbo.QueueStatistic WHERE QueueID=$qid AND ObjectName=N'P' AND TableEndTime IS NOT NULL),RowsForM=(SELECT COUNT(*) FROM dbo.QueueStatistic WHERE QueueID=$qid AND ObjectName=N'M'),MopLockCount=(SELECT COUNT(*) FROM sys.dm_tran_locks WHERE resource_type=N'APPLICATION' AND resource_description LIKE N'%MopUp%');"
    if($qstate.ExitCode -ne 0 -or -not $qstate.DataSet -or $qstate.DataSet.Tables.Count -eq 0 -or $qstate.DataSet.Tables[0].Rows.Count -eq 0){throw "Queue state query failed: $($qstate.Messages -join '; ')"}
    $qrow=$qstate.DataSet.Tables[0].Rows[0]
    $stats=Invoke-Sql "SELECT Stale=COUNT(*) FROM sys.stats s CROSS APPLY sys.dm_db_stats_properties(s.object_id,s.stats_id) p WHERE (OBJECT_NAME(s.object_id)=N'P' AND s.name=N'st_P_mopup' OR OBJECT_NAME(s.object_id)=N'M' AND s.name=N'st_M_mopup') AND p.modification_counter>0;" $db
    $null=Invoke-Sql 'ALTER TABLE dbo.QueueStatistic DROP CONSTRAINT CK_MopQueueRejectM;'
    $recoveryJob=Start-ProcedureJob -Databases $db -Parallel 'Y'
    Wait-Job $recoveryJob -Timeout 90|Out-Null
    if($recoveryJob.State -eq 'Running'){Stop-Job $recoveryJob;throw 'Queue recovery procedure did not finish.'}
    $recovery=Receive-Job $recoveryJob;Remove-Job $recoveryJob -Force -ErrorAction SilentlyContinue
    $recoveryStats=Invoke-Sql "SELECT Stale=COUNT(*) FROM sys.stats s CROSS APPLY sys.dm_db_stats_properties(s.object_id,s.stats_id) p WHERE (OBJECT_NAME(s.object_id)=N'P' AND s.name=N'st_P_mopup' OR OBJECT_NAME(s.object_id)=N'M' AND s.name=N'st_M_mopup') AND p.modification_counter>0;" $db
    [pscustomobject]@{Summary=$summary;Return=$ret;Messages=(@($outcome.Messages)|ForEach-Object{[string]$_}) -join "`n";QueueID=$qid;QueueRows=[int]$qrow.RowsForRun;EndedP=[int]$qrow.EndedP;RowsForM=[int]$qrow.RowsForM;MopLockCount=[int]$qrow.MopLockCount;Stale=[int]$stats.DataSet.Tables[0].Rows[0].Stale;RecoveryStale=[int]$recoveryStats.DataSet.Tables[0].Rows[0].Stale}
}

foreach ($version in $Versions) {
    if (-not $ports.ContainsKey($version)) { throw "Unsupported SQL version '$version'." }
    $port=$ports[$version]
    Write-Host "Mop-up failure cases: SQL $version"

    $c1=Invoke-OfflineDiscoveryCase -Suffix 'serial' -DatabaseNames @('MopC1A','MopC1B')
    $codes=[string]$c1.Return.WarningsCodes
    Record 'C1 serial discovery error is surfaced' ($c1.Summary.Status -eq 'ERROR' -and [int]$c1.Return.ReturnCode -ne 0) "status=$($c1.Summary.Status); rc=$($c1.Return.ReturnCode)"
    Record 'C1 serial failure warning and stop reason are set' ($codes -match '(^|\|)MOPUP_DISCOVERY_FAILED(\||$)' -and $c1.Return.StopReason -eq 'MOPUP_DISCOVERY_FAILED') "codes=$codes; stop=$($c1.Return.StopReason)"
    Record 'C1 names the failed database and avoids the all-current claim' ($c1.Messages.Contains('MopC1B') -and $c1.Messages -notmatch 'All stats are current') "failed_db_named=$($c1.Messages.Contains('MopC1B')); all_current=$($c1.Messages -match 'All stats are current')"
    Record 'C1 counts the primary database update once' ($c1.PrimaryUpdates -eq 1) "primary_update_rows=$($c1.PrimaryUpdates)"
    Record 'C1 leaves the unscanned mop-up statistic stale' ($c1.FailedDbStale -gt 0) "modification_counter=$($c1.FailedDbStale)"

    $c2=Invoke-OfflineDiscoveryCase -Suffix 'third database continues' -DatabaseNames @('MopC2A','MopC2B') -ThirdDatabase 'MopC2C'
    $c2codes=[string]$c2.Return.WarningsCodes
    $c2count=[int]$c2.Summary.StatsSucceeded - 1
    Record 'C2 reports the discovery failure while scanning later databases' ($c2.Summary.Status -eq 'ERROR' -and $c2codes -match 'MOPUP_DISCOVERY_FAILED') "status=$($c2.Summary.Status); codes=$c2codes"
    Record 'C2 continues mop-up work in the third database' ($c2count -eq 1 -and $c2.Messages.Contains('MopC2C')) "mop_up_update_count=$c2count; succeeded=$($c2.Summary.StatsSucceeded); third_database_seen=$($c2.Messages.Contains('MopC2C'))"

    $c3=Invoke-OfflineDiscoveryCase -Suffix 'parallel' -DatabaseNames @('MopC3A','MopC3B') -Parallel 'Y'
    $c3codes=[string]$c3.Return.WarningsCodes
    Record 'C3 parallel leader reports discovery failure' ($c3.Summary.Status -eq 'ERROR' -and [int]$c3.Return.ReturnCode -ne 0) "status=$($c3.Summary.Status); rc=$($c3.Return.ReturnCode)"
    Record 'C3 parallel leader records the warning and failed database' ($c3codes -match 'MOPUP_DISCOVERY_FAILED' -and $c3.Messages.Contains('MopC3B')) "codes=$c3codes; failed_db_named=$($c3.Messages.Contains('MopC3B'))"

    $d=Invoke-QueuePublicationCase
    $dcodes=[string]$d.Return.WarningsCodes
    Record 'D queue publication failure is surfaced' ($d.Summary.Status -eq 'ERROR' -and [int]$d.Return.ReturnCode -ne 0) "status=$($d.Summary.Status); rc=$($d.Return.ReturnCode)"
    Record 'D queue failure warning and stop reason are set' ($dcodes -match '(^|\|)MOPUP_QUEUE_FAILED(\||$)' -and $d.Return.StopReason -eq 'MOPUP_QUEUE_FAILED') "codes=$dcodes; stop=$($d.Return.StopReason)"
    Record 'D failed publication preserves the ended primary row' ($d.EndedP -eq 1) "ended_primary_rows=$($d.EndedP); queue_id=$($d.QueueID)"
    Record 'D failed publication leaves no partial mop-up row and releases its lock' ($d.RowsForM -eq 0 -and $d.MopLockCount -eq 0) "rows_for_M=$($d.RowsForM); lock_count=$($d.MopLockCount)"
    Record 'D recovery updates the statistics left stale by the failed publication' ($d.Stale -gt 0 -and $d.RecoveryStale -eq 0) "stale_before_recovery=$($d.Stale); stale_after_recovery=$($d.RecoveryStale)"
}

if ($ResultsPath) {
    if ($Versions.Count -ne 1 -or $results.Count -ne 14) { throw "MopUpFailures expected 14 checks for one version; got versions=$($Versions.Count), checks=$($results.Count)." }
    $version=$Versions[0];$port=$ports[$version]
    $sqlStatus=Get-StructuredSqlStatus -Server $Server -Port $port -Password $Password -ExpectedMajor $majors[$version]
    $commit=(& git -C $repoRoot rev-parse HEAD).Trim()
    Write-StructuredLegacyResults -Path $ResultsPath -Commit $commit -SqlVersion $version -SqlBuild $sqlStatus.Build -ServerAliveAtEnd $sqlStatus.Alive -Suite 'MopUpFailures' -ExpectedCount 14 -Results @($results) -StartedAt $runStarted -EndedAt (Get-Date)
}

if (@($results|Where-Object{$_.Result -eq 'FAIL'}).Count -gt 0) { exit 1 }
exit 0
