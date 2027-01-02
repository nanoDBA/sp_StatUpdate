[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Server,
    [Parameter(Mandatory)][int]$Port,
    [Parameter(Mandatory)][ValidateSet('2019','2022','2025')][string]$Version,
    [string]$Password = $(if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $env:SPSTATUPDATE_TEST_SQL_PASSWORD } else { '' }),
    [string]$ResultsPath = ''
)

$ErrorActionPreference = 'Stop'
if (-not $Password) { throw 'Release-gate SQL credentials are unavailable.' }
$repoRoot = Split-Path -Parent $PSScriptRoot
$commit = (& git -C $repoRoot rev-parse HEAD).Trim()
if ($LASTEXITCODE -ne 0 -or $commit -notmatch '^[0-9a-f]{40}$') { throw 'Could not identify the tested source commit.' }
$startedAt = Get-Date
$results = [System.Collections.Generic.List[object]]::new()
$createdJobs = [System.Collections.Generic.List[object]]::new()
$createdSchedules = [System.Collections.Generic.List[int]]::new()
$maintenanceName = 'AgentParallel_' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$targetName = 'AgentTarget_' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$failureName = 'AgentFailure_' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$suffix = [guid]::NewGuid().ToString('N').Substring(0, 6)
$createdDatabases = [System.Collections.Generic.List[string]]::new()
$script:LastCheckAt = $startedAt
$script:SqlBuild = ''
$fatal = ''
$cleanupDetail = ''
$evidence = [ordered]@{ version = $Version; staggered = $null; failure = $null; no_processing = $null }

function Invoke-Sql {
    param([string]$Query, [string]$Database = 'master', [int]$Timeout = 300)
    $connection = $null; $command = $null; $reader = $null
    try {
        $connectionString = "Server=$Server,$Port;Database=$Database;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
        $connection = [System.Data.SqlClient.SqlConnection]::new($connectionString)
        $connection.Open()
        $command = $connection.CreateCommand()
        $command.CommandText = $Query
        $command.CommandTimeout = $Timeout
        $data = [System.Data.DataSet]::new()
        $reader = $command.ExecuteReader()
        do {
            $table = [System.Data.DataTable]::new()
            $table.Load($reader)
            [void]$data.Tables.Add($table)
        } while (-not $reader.IsClosed)
        return $data
    } catch {
        $message = [string]$_.Exception.Message
        if ($Password) { $message = $message.Replace($Password, '***') }
        throw $message
    } finally {
        if ($reader) { $reader.Dispose() }
        if ($command) { $command.Dispose() }
        if ($connection) { $connection.Dispose() }
    }
}

function Add-Check {
    param([string]$Name, [bool]$Passed, [string]$Detail)
    $now = Get-Date
    $duration = [Math]::Max(1, [long](($now - $script:LastCheckAt).TotalMilliseconds))
    $script:LastCheckAt = $now
    $status = if ($Passed) { 'PASS' } else { 'FAIL' }
    $results.Add([pscustomobject]@{ Test = $Name; Result = $status; Detail = $Detail; DurationMs = $duration })
    Write-Host "  [$status] $Name$(if ($Detail) { " ($Detail)" })" -ForegroundColor $(if ($Passed) { 'Green' } else { 'Red' })
}

function Install-Procedure {
    $sql = [IO.File]::ReadAllText((Join-Path $repoRoot 'sp_StatUpdate.sql'))
    $testBarrier = @'
IF OBJECT_ID(N'dbo.AgentBarrierControl', N'U') IS NOT NULL
BEGIN
    DECLARE @test_start_barrier time(3) = (SELECT BarrierTime FROM dbo.AgentBarrierControl WHERE ControlID=1);
    IF @test_start_barrier IS NOT NULL
    BEGIN
        INSERT dbo.AgentBarrierReady(JobName) VALUES(@JobName);
        DECLARE @test_start_text nvarchar(12)=CONVERT(nvarchar(8),@test_start_barrier,108)+N'.'+RIGHT(N'000'+CONVERT(nvarchar(3),DATEPART(MILLISECOND,@test_start_barrier)),3);
        EXEC(N'WAITFOR TIME '''+@test_start_text+N''';');
    END;
END;
'@
    $barrierMarker = '(?m)^(?<indent>[ \t]*)DECLARE(?=\r?\n[ \t]*@start_time datetime2\(7\) = SYSDATETIME\(\),)'
    if (-not [regex]::IsMatch($sql,$barrierMarker)) { throw 'Could not locate the procedure start-time declaration for the test-only barrier.' }
    $sql = [regex]::Replace($sql,$barrierMarker,($testBarrier+"`r`n`$0"),1)
    $batches = [regex]::Split($sql, '(?mi)^\s*GO\s*$') | Where-Object { $_.Trim().Length -gt 0 }
    $connectionString = "Server=$Server,$Port;Database=$maintenanceName;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $connection = [System.Data.SqlClient.SqlConnection]::new($connectionString)
    try {
        $connection.Open()
        foreach ($batch in $batches) {
            $command = $connection.CreateCommand()
            try { $command.CommandText = $batch; $command.CommandTimeout = 300; [void]$command.ExecuteNonQuery() }
            finally { $command.Dispose() }
        }
    } finally { $connection.Dispose() }
}

function Add-AgentJob {
    param([string]$JobName, [string]$Database, [string]$Tables, [int]$LockTimeout = -1, [int]$TimeLimit = 120, [int]$BatchLimit = -1)
    $escapedJob = $JobName.Replace("'", "''")
    $escapedDatabase = $Database.Replace("'", "''")
    $escapedTables = $Tables.Replace("'", "''")
    $lockClause = if ($LockTimeout -ge 0) { "@LockTimeout = $LockTimeout," } else { '' }
    $batchClause = if ($BatchLimit -gt 0) { "@BatchLimit = $BatchLimit," } else { '' }
    $step = @"
DECLARE @return_code int, @stop_reason nvarchar(100), @found int, @processed int, @failed int, @remaining int;
EXEC @return_code = dbo.sp_StatUpdate
    @Databases = N'$escapedDatabase',
    @Tables = N'$escapedTables',
    @StatsInParallel = N'Y',
    @SortOrder = N'MODIFICATION_COUNTER',
    @ModificationThreshold = 1,
    @StatisticsSample = 100,
    @TimeLimit = $TimeLimit,
    $batchClause
    $lockClause
    @Execute = N'Y',
    @LogToTable = N'Y',
    @JobName = N'$escapedJob',
    @StopReasonOut = @stop_reason OUTPUT,
    @StatsFoundOut = @found OUTPUT,
    @StatsProcessedOut = @processed OUTPUT,
    @StatsFailedOut = @failed OUTPUT,
    @StatsRemainingOut = @remaining OUTPUT;
INSERT dbo.AgentJobOutcome(JobName, ReturnCode, StopReason, StatsFound, StatsProcessed, StatsFailed, StatsRemaining, CapturedAt)
VALUES (N'$escapedJob', @return_code, @stop_reason, @found, @processed, @failed, @remaining, SYSDATETIME());
"@
    $step = $step.Replace("    ,`r`n", "`r`n")
    $sql = @"
DECLARE @job_id uniqueidentifier;
EXEC msdb.dbo.sp_add_job @job_name=N'$escapedJob', @enabled=1, @owner_login_name=N'sa', @job_id=@job_id OUTPUT;
EXEC msdb.dbo.sp_add_jobstep @job_id=@job_id, @step_name=N'Run statistics procedure', @subsystem=N'TSQL',
    @database_name=N'$maintenanceName', @command=N'$($step.Replace("'", "''"))',
    @retry_attempts=0, @on_success_action=1, @on_fail_action=2;
EXEC msdb.dbo.sp_add_jobserver @job_id=@job_id;
SELECT JobId=CONVERT(nvarchar(36), @job_id);
"@
    $data = Invoke-Sql -Query $sql
    $id = [guid]$data.Tables[0].Rows[0]['JobId']
    $job = [pscustomobject]@{ Name = $JobName; Id = $id }
    $createdJobs.Add($job)
    return $job
}

function Start-AgentJobs {
    param([object[]]$Jobs, [int]$StaggerSeconds = 0)
    $statements = [System.Collections.Generic.List[string]]::new()
    for ($i = 0; $i -lt $Jobs.Count; $i++) {
        $statements.Add("EXEC msdb.dbo.sp_start_job @job_id=N'$($Jobs[$i].Id)';")
        if ($StaggerSeconds -gt 0 -and $i -lt ($Jobs.Count - 1)) {
            $statements.Add("WAITFOR DELAY '00:00:$('{0:D2}' -f $StaggerSeconds)';")
        }
    }
    [void](Invoke-Sql -Query ($statements -join "`n"))
}

function New-AgentOneTimeSchedule {
    param([object[]]$Jobs, [string]$Round)
    $timing = Invoke-Sql -Query @"
DECLARE @start datetime = DATEADD(SECOND, 20, GETDATE());
SELECT StartDate=CONVERT(int, CONVERT(char(8), @start, 112)),
       StartTime=DATEPART(HOUR, @start)*10000+DATEPART(MINUTE, @start)*100+DATEPART(SECOND, @start);
"@
    $date = [int]$timing.Tables[0].Rows[0]['StartDate']
    $time = [int]$timing.Tables[0].Rows[0]['StartTime']
    $scheduleName = "StatUpdate parallel $Round $suffix"
    $created = Invoke-Sql -Query @"
DECLARE @schedule_id int;
EXEC msdb.dbo.sp_add_schedule
    @schedule_name=N'$scheduleName', @enabled=1, @freq_type=1, @freq_interval=1,
    @active_start_date=$date, @active_start_time=$time, @schedule_id=@schedule_id OUTPUT;
SELECT ScheduleId=@schedule_id;
"@
    $scheduleId = [int]$created.Tables[0].Rows[0]['ScheduleId']
    $createdSchedules.Add($scheduleId)
    foreach ($job in $Jobs) {
        [void](Invoke-Sql -Query "EXEC msdb.dbo.sp_attach_schedule @job_id=N'$($job.Id)', @schedule_id=$scheduleId;")
    }
    return [pscustomobject]@{ Id = $scheduleId; Date = $date; Time = $time }
}

function Get-SharedBarrierTime {
    $timing = Invoke-Sql -Query @"
DECLARE @barrier datetime=DATEADD(SECOND,30,CONVERT(datetime,CONVERT(char(19),GETDATE(),120)));
SET @barrier=DATEADD(MILLISECOND,300,@barrier);
SELECT BarrierTime=CONVERT(char(8),@barrier,108)+N'.'+RIGHT(N'000'+CONVERT(nvarchar(3),DATEPART(MILLISECOND,@barrier)),3);
"@
    return [string]$timing.Tables[0].Rows[0]['BarrierTime']
}

function Wait-SharedBarrierReady {
    param([int]$Expected = 4, [int]$TimeoutSeconds = 20)
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    do {
        $data = Invoke-Sql -Database $maintenanceName -Query 'SELECT ReadyCount=COUNT(*) FROM dbo.AgentBarrierReady;'
        $count = [int]$data.Tables[0].Rows[0]['ReadyCount']
        if ($count -eq $Expected) { return $count }
        Start-Sleep -Milliseconds 100
    } while ((Get-Date) -lt $deadline)
    if ($count -ne $Expected) { throw "Only $count of $Expected SQL sessions reached the shared start barrier." }
    return $count
}

function Invoke-ParallelProcedureRound {
    param([object[]]$Jobs, [int]$TimeoutSeconds = 240)
    $connectionString = "Server=$Server,$Port;Database=$maintenanceName;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $worker = {
        param([string]$ConnectionString, [string]$JobName, [string]$Database, [string]$Tables, [int]$TimeLimit)
        $connection=[System.Data.SqlClient.SqlConnection]::new($ConnectionString)
        $command=$null
        try {
            $connection.Open()
            $command=$connection.CreateCommand()
            $command.CommandTimeout=240
            $command.CommandText=@"
SET NOCOUNT ON;
DECLARE @return_code int, @stop_reason nvarchar(100), @found int, @processed int, @failed int, @remaining int;
EXEC @return_code=dbo.sp_StatUpdate
    @Databases=N'$Database',
    @Tables=N'$Tables',
    @StatsInParallel=N'Y',
    @SortOrder=N'MODIFICATION_COUNTER',
    @ModificationThreshold=1,
    @StatisticsSample=100,
    @TimeLimit=$TimeLimit,
    @Execute=N'Y',
    @LogToTable=N'Y',
    @JobName=N'$JobName',
    @StopReasonOut=@stop_reason OUTPUT,
    @StatsFoundOut=@found OUTPUT,
    @StatsProcessedOut=@processed OUTPUT,
    @StatsFailedOut=@failed OUTPUT,
    @StatsRemainingOut=@remaining OUTPUT;
INSERT dbo.AgentJobOutcome(JobName,ReturnCode,StopReason,StatsFound,StatsProcessed,StatsFailed,StatsRemaining,CapturedAt)
VALUES(N'$JobName',@return_code,@stop_reason,@found,@processed,@failed,@remaining,SYSDATETIME());
"@
            [void]$command.ExecuteNonQuery()
            [pscustomobject]@{ JobName=$JobName; Succeeded=$true; Error='' }
        } catch {
            $message=[string]$_.Exception.Message
            if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $message=$message.Replace($env:SPSTATUPDATE_TEST_SQL_PASSWORD,'***') }
            [pscustomobject]@{ JobName=$JobName; Succeeded=$false; Error=$message }
        } finally {
            if ($command) { $command.Dispose() }
            $connection.Dispose()
        }
    }
    $threadJobs=@()
    try {
        foreach ($job in $Jobs) {
            $threadJobs += Start-ThreadJob -ScriptBlock $worker -ArgumentList @($connectionString,$job.Name,$targetName,((1..4 | ForEach-Object { 'dbo.AgentTarget{0:D2}' -f $_ }) -join ', '),120)
        }
        $deadline=(Get-Date).AddSeconds(20)
        $readyCount=0
        do {
            $ready=Invoke-Sql -Database $maintenanceName -Query 'SELECT ReadyCount=COUNT(*) FROM dbo.AgentBarrierReady;'
            $readyCount=[int]$ready.Tables[0].Rows[0]['ReadyCount']
            if ($readyCount -eq $Jobs.Count) { break }
            Start-Sleep -Milliseconds 100
        } while ((Get-Date) -lt $deadline)
        if ($readyCount -ne $Jobs.Count) { throw "Only $readyCount of $($Jobs.Count) client sessions reached the shared start barrier." }
        $finished=Wait-Job -Job $threadJobs -Timeout $TimeoutSeconds
        if (@($finished).Count -ne $threadJobs.Count) { throw 'Parallel SQL procedure calls did not finish before the test timeout.' }
        $results=@(Receive-Job -Job $threadJobs -ErrorAction Stop)
        $failed=@($results | Where-Object { -not $_.Succeeded })
        if ($failed.Count) { throw (($failed | ForEach-Object { "$($_.JobName): $($_.Error)" }) -join '; ') }
        return $results
    } finally {
        $running=@($threadJobs | Where-Object State -eq 'Running')
        if ($running.Count) { Stop-Job -Job $running -ErrorAction SilentlyContinue }
        if ($threadJobs.Count) { Remove-Job -Job $threadJobs -Force -ErrorAction SilentlyContinue }
    }
}

function Get-AgentState {
    param([object[]]$Jobs)
    $ids = ($Jobs | ForEach-Object { "CONVERT(uniqueidentifier, N'$($_.Id)')" }) -join ','
    $sql = @"
DECLARE @session_id int = (SELECT MAX(session_id) FROM msdb.dbo.syssessions);
SELECT j.name, a.run_requested_date, a.run_requested_source, a.start_execution_date, a.stop_execution_date
FROM msdb.dbo.sysjobs AS j
OUTER APPLY (
    SELECT TOP (1) run_requested_date, run_requested_source, start_execution_date, stop_execution_date
    FROM msdb.dbo.sysjobactivity AS x
    WHERE x.job_id=j.job_id AND x.session_id=@session_id
    ORDER BY x.start_execution_date DESC
) AS a
WHERE j.job_id IN ($ids);
"@
    $data = Invoke-Sql -Query $sql
    return @($data.Tables[0].Rows | ForEach-Object {
        [pscustomobject]@{
            Name = [string]$_.name
            Requested = if ($_.run_requested_date -eq [DBNull]::Value) { $null } else { [datetime]$_.run_requested_date }
            RequestSource = if ($_.run_requested_source -eq [DBNull]::Value) { $null } else { [string]$_.run_requested_source }
            Started = if ($_.start_execution_date -eq [DBNull]::Value) { $null } else { [datetime]$_.start_execution_date }
            Stopped = if ($_.stop_execution_date -eq [DBNull]::Value) { $null } else { [datetime]$_.stop_execution_date }
        }
    })
}

function Get-AgentScheduleState {
    param([object[]]$Jobs)
    $ids = ($Jobs | ForEach-Object { "CONVERT(uniqueidentifier, N'$($_.Id)')" }) -join ','
    $data = Invoke-Sql -Query @"
SELECT j.name,s.schedule_id,s.freq_type,s.active_start_date,s.active_start_time
FROM msdb.dbo.sysjobs AS j
JOIN msdb.dbo.sysjobschedules AS js ON js.job_id=j.job_id
JOIN msdb.dbo.sysschedules AS s ON s.schedule_id=js.schedule_id
WHERE j.job_id IN ($ids);
"@
    return @($data.Tables[0].Rows | ForEach-Object {
        [pscustomobject]@{ Name=[string]$_.name; ScheduleId=[int]$_.schedule_id; FrequencyType=[int]$_.freq_type; StartDate=[int]$_.active_start_date; StartTime=[int]$_.active_start_time }
    })
}

function Wait-AgentJobs {
    param([object[]]$Jobs, [int]$TimeoutSeconds = 240)
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    do {
        $state = @(Get-AgentState -Jobs $Jobs)
        if ($state.Count -eq $Jobs.Count -and @($state | Where-Object { $null -ne $_.Started -and $null -ne $_.Stopped }).Count -eq $Jobs.Count) { return $state }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)
    throw "SQL Agent jobs did not all finish within $TimeoutSeconds seconds: $(@($state | Where-Object { $null -eq $_.Stopped } | ForEach-Object Name) -join ', ')"
}

function Get-JobHistory {
    param([object[]]$Jobs, [int]$StepId = 0)
    $ids = ($Jobs | ForEach-Object { "CONVERT(uniqueidentifier, N'$($_.Id)')" }) -join ','
    $data = Invoke-Sql -Query @"
SELECT j.name, h.run_status, h.message
FROM msdb.dbo.sysjobs AS j
OUTER APPLY (
    SELECT TOP (1) run_status, message
    FROM msdb.dbo.sysjobhistory AS x
    WHERE x.job_id=j.job_id AND x.step_id=$StepId
    ORDER BY x.instance_id DESC
) AS h
WHERE j.job_id IN ($ids);
"@
    return @($data.Tables[0].Rows | ForEach-Object {
        [pscustomobject]@{ Name = [string]$_.name; Status = if ($_.run_status -eq [DBNull]::Value) { $null } else { [int]$_.run_status }; Message = [string]$_.message }
    })
}

function Get-RunEvidence {
    param([object[]]$Jobs, [long]$Mark, [switch]$Direct)
    $names = ($Jobs | ForEach-Object { "N'$($_.Name.Replace("'", "''"))'" }) -join ','
    $outcomes = Invoke-Sql -Database $maintenanceName -Query "SELECT JobName,ReturnCode,StopReason,StatsFound,StatsProcessed,StatsFailed,StatsRemaining FROM dbo.AgentJobOutcome WHERE JobName IN ($names) ORDER BY JobName;"
    $history = if ($Direct) { @($Jobs | ForEach-Object { [pscustomobject]@{ Name=$_.Name; Status=1; Message='direct SQL session completed' } }) } else { @(Get-JobHistory -Jobs $Jobs) }
    $state = if ($Direct) { @() } else { @(Get-AgentState -Jobs $Jobs) }
    $summarySql = @"
;WITH WorkerStarts AS
(
    SELECT DISTINCT
        RunLabel=s.ExtendedInfo.value('(/Parameters/RunLabel/text())[1]','nvarchar(128)'),
        JobName=s.ExtendedInfo.value('(/Parameters/JobName/text())[1]','nvarchar(128)')
    FROM dbo.CommandLog AS s
    WHERE s.ID>$Mark AND s.CommandType=N'SP_STATUPDATE_START'
      AND s.ExtendedInfo.value('(/Parameters/JobName/text())[1]','nvarchar(128)') IN ($names)
), EndRows AS
(
    /* RunLabel has second-level precision. Read each END row once instead of
       multiplying it by every START row that shares the label. */
    SELECT
        SummaryId=e.ID,
        RunLabel=e.ExtendedInfo.value('(/Summary/RunLabel/text())[1]','nvarchar(128)'),
        SummaryStatus=JSON_VALUE(e.ExtendedInfo.value('(/Summary/JsonSummary/text())[1]','nvarchar(500)'), '$.status'),
        WarningsCodes=e.ExtendedInfo.value('(/Summary/WarningsCodes/text())[1]','nvarchar(500)'),
        StatsFound=e.ExtendedInfo.value('(/Summary/StatsFound/text())[1]','int'),
        StatsProcessed=e.ExtendedInfo.value('(/Summary/StatsProcessed/text())[1]','int'),
        StatsFailed=e.ExtendedInfo.value('(/Summary/StatsFailed/text())[1]','int'),
        StatsRemaining=e.ExtendedInfo.value('(/Summary/StatsRemaining/text())[1]','int'),
        StopReason=e.ExtendedInfo.value('(/Summary/StopReason/text())[1]','nvarchar(50)')
    FROM dbo.CommandLog AS e
    WHERE e.ID>$Mark AND e.CommandType=N'SP_STATUPDATE_END'
)
SELECT
    JobName=names.JobNames,
    e.RunLabel,
    e.SummaryId,
    e.SummaryStatus,
    e.WarningsCodes,
    e.StatsFound,
    e.StatsProcessed,
    e.StatsFailed,
    e.StatsRemaining,
    e.StopReason
FROM EndRows AS e
CROSS APPLY
(
    SELECT JobNames=STRING_AGG(CONVERT(nvarchar(max),w.JobName), N', ')
    FROM WorkerStarts AS w
    WHERE w.RunLabel=e.RunLabel
) AS names
WHERE EXISTS (SELECT 1 FROM WorkerStarts AS w WHERE w.RunLabel=e.RunLabel)
ORDER BY e.SummaryId;
"@
    $summaries = Invoke-Sql -Database $maintenanceName -Query $summarySql
    $runIdentitySql = @"
SELECT
    JobName=s.ExtendedInfo.value('(/Parameters/JobName/text())[1]','nvarchar(128)'),
    RunLabel=s.ExtendedInfo.value('(/Parameters/RunLabel/text())[1]','nvarchar(100)'),
    StartTime=s.StartTime,
    StartRows=(SELECT COUNT(*) FROM dbo.CommandLog AS s2
               WHERE s2.ID>$Mark AND s2.CommandType=N'SP_STATUPDATE_START'
                 AND s2.ExtendedInfo.value('(/Parameters/RunLabel/text())[1]','nvarchar(100)')=s.ExtendedInfo.value('(/Parameters/RunLabel/text())[1]','nvarchar(100)')),
    EndRows=(SELECT COUNT(*) FROM dbo.CommandLog AS e
             WHERE e.ID>$Mark AND e.CommandType=N'SP_STATUPDATE_END'
               AND e.ExtendedInfo.value('(/Summary/RunLabel/text())[1]','nvarchar(100)')=s.ExtendedInfo.value('(/Parameters/RunLabel/text())[1]','nvarchar(100)')),
    StatisticRows=(SELECT COUNT(*) FROM dbo.CommandLog AS u
                   WHERE u.ID>$Mark AND u.CommandType=N'UPDATE_STATISTICS'
                     AND u.ExtendedInfo.value('(/ExtendedInfo/RunLabel/text())[1]','nvarchar(100)')=s.ExtendedInfo.value('(/Parameters/RunLabel/text())[1]','nvarchar(100)'))
FROM dbo.CommandLog AS s
WHERE s.ID>$Mark AND s.CommandType=N'SP_STATUPDATE_START'
  AND s.ExtendedInfo.value('(/Parameters/JobName/text())[1]','nvarchar(128)') IN ($names)
ORDER BY s.ID;
"@
    $runIdentities = Invoke-Sql -Database $maintenanceName -Query $runIdentitySql
    $countsSql = @(
        'SELECT e.ObjectName,e.StatisticsName,UpdateCount=COUNT(c.ID),ErrorCount=SUM(CASE WHEN c.ErrorNumber IS NULL OR c.ErrorNumber=0 THEN 0 ELSE 1 END)'
        'FROM dbo.AgentExpectedStats AS e LEFT JOIN dbo.CommandLog AS c ON c.DatabaseName=N''' + $targetName + ''' AND c.ObjectName=e.ObjectName AND c.StatisticsName=e.StatisticsName AND c.CommandType=N''UPDATE_STATISTICS'' AND c.ID>' + $Mark
        'GROUP BY e.ObjectName,e.StatisticsName ORDER BY e.ObjectName,e.StatisticsName;'
    ) -join "`n"
    $counts = Invoke-Sql -Database $maintenanceName -Query $countsSql
    return [pscustomobject]@{ Outcomes = @($outcomes.Tables[0].Rows); History = $history; State = $state; Summaries = @($summaries.Tables[0].Rows); RunIdentities = @($runIdentities.Tables[0].Rows); Counts = @($counts.Tables[0].Rows) }
}

function Set-StatsStale {
    $updates = @()
    foreach ($n in 1..4) {
        $table = 'AgentTarget{0:D2}' -f $n
        $assignments = (1..8 | ForEach-Object { "c$_ = c$_ + 1" }) -join ', '
        $updates += "UPDATE dbo.[$table] SET $assignments WHERE id <= 10000;"
    }
    [void](Invoke-Sql -Database $targetName -Query ($updates -join "`n"))
    $expected = @()
    foreach ($n in 1..4) {
        $table = 'AgentTarget{0:D2}' -f $n
        $check = Invoke-Sql -Database $targetName -Query "SELECT s.name FROM sys.stats AS s WHERE s.object_id=OBJECT_ID(N'dbo.$table') AND s.name LIKE N'st_$table%';"
        foreach ($row in $check.Tables[0].Rows) { $expected += "(N'$table',N'$($row.name)')" }
    }
    if ($expected.Count -ne 32) { throw "Expected 32 test statistics after setup; found $($expected.Count)." }
    $values = $expected -join ','
    [void](Invoke-Sql -Database $maintenanceName -Query "TRUNCATE TABLE dbo.AgentExpectedStats; INSERT dbo.AgentExpectedStats(ObjectName,StatisticsName) SELECT v.ObjectName,v.StatisticsName FROM (VALUES $values) AS v(ObjectName,StatisticsName);")
}

function Get-CommandLogMark {
    $data = Invoke-Sql -Database $maintenanceName -Query 'SELECT Mark=ISNULL(MAX(ID),0) FROM dbo.CommandLog;'
    return [long]$data.Tables[0].Rows[0]['Mark']
}

function New-FixtureDatabase {
    param([string]$Name, [bool]$FailureFixture = $false)
    [void](Invoke-Sql -Query "CREATE DATABASE [$Name]; ALTER DATABASE [$Name] SET AUTO_UPDATE_STATISTICS OFF;")
    $createdDatabases.Add($Name)
    if ($FailureFixture) {
        [void](Invoke-Sql -Database $Name -Query @'
CREATE TABLE dbo.AgentFailureTarget(id int NOT NULL PRIMARY KEY,c1 int NOT NULL);
CREATE TABLE dbo.AgentLaterTarget(id int NOT NULL PRIMARY KEY,c1 int NOT NULL);
;WITH n AS (SELECT TOP (20000) rn=CONVERT(int,ROW_NUMBER() OVER (ORDER BY (SELECT NULL))) FROM sys.all_objects a CROSS JOIN sys.all_objects b)
INSERT dbo.AgentFailureTarget SELECT rn,rn%97 FROM n;
INSERT dbo.AgentLaterTarget SELECT id,c1 FROM dbo.AgentFailureTarget;
CREATE STATISTICS st_AgentFailureTarget_c1 ON dbo.AgentFailureTarget(c1);
CREATE STATISTICS st_AgentLaterTarget_c1 ON dbo.AgentLaterTarget(c1);
UPDATE STATISTICS dbo.AgentFailureTarget WITH FULLSCAN;
UPDATE STATISTICS dbo.AgentLaterTarget WITH FULLSCAN;
UPDATE dbo.AgentFailureTarget SET c1=c1+1 WHERE id<=10000;
UPDATE dbo.AgentLaterTarget SET c1=c1+1 WHERE id=1;
'@)
        return
    }
    $parts = [System.Collections.Generic.List[string]]::new()
    foreach ($n in 1..4) {
        $table = 'AgentTarget{0:D2}' -f $n
        $cols = (1..8 | ForEach-Object { "c$_ int NOT NULL" }) -join ','
        $parts.Add("CREATE TABLE dbo.[$table](id int NOT NULL PRIMARY KEY,$cols);")
        $select = (1..8 | ForEach-Object { "CONVERT(int,(rn*$_)%997)" }) -join ','
        $parts.Add(";WITH n AS (SELECT TOP (50000) rn=CONVERT(int,ROW_NUMBER() OVER (ORDER BY (SELECT NULL))) FROM sys.all_objects a CROSS JOIN sys.all_objects b) INSERT dbo.[$table] SELECT rn,$select FROM n;")
        foreach ($col in 1..8) { $parts.Add("CREATE STATISTICS [st_${table}_$col] ON dbo.[$table](c$col);") }
        $parts.Add("UPDATE STATISTICS dbo.[$table] WITH FULLSCAN;")
    }
    [void](Invoke-Sql -Database $Name -Query ($parts -join "`n"))
}

function New-RunJobs {
    param([string]$Round, [string]$Database, [string]$Tables, [int]$Count = 4, [int]$LockTimeout = -1, [int]$TimeLimit = 120, [int]$BatchLimit = -1)
    $jobs = @()
    foreach ($i in 1..$Count) {
        $name = "StatUpdate parallel $($Round.ToLowerInvariant()) $i $suffix"
        $jobs += Add-AgentJob -JobName $name -Database $Database -Tables $Tables -LockTimeout $LockTimeout -TimeLimit $TimeLimit -BatchLimit $BatchLimit
    }
    return $jobs
}

function Format-JobFailures {
    param([object]$Evidence)
    $parts = @()
    foreach ($history in $Evidence.History) {
        if ($history.Status -ne 1) { $parts += "$($history.Name) history=$($history.Status): $($history.Message)" }
    }
    foreach ($outcome in $Evidence.Outcomes) {
        if ([int]$outcome.ReturnCode -ne 0 -or [int]$outcome.StatsFailed -ne 0) { $parts += "$($outcome.JobName) return=$($outcome.ReturnCode) failed=$($outcome.StatsFailed) stop=$($outcome.StopReason)" }
    }
    foreach ($summary in $Evidence.Summaries) {
        if ([string]$summary.SummaryStatus -eq 'ERROR') { $parts += "$($summary.JobName) summary=ERROR warnings=$($summary.WarningsCodes) stop=$($summary.StopReason)" }
    }
    if ($parts.Count) { return $parts -join '; ' }
    return 'all Agent histories succeeded; all procedure summaries returned success with no failed statistics'
}

function Invoke-Round {
    param([string]$Round, [int]$StaggerSeconds = 0)
    $isSameSecond = $Round -like 'SameSecond*'
    $isEntryBarrier = $Round -like 'EntryBarrier*'
    Set-StatsStale
    $mark = Get-CommandLogMark
    $tables = (1..4 | ForEach-Object { 'dbo.AgentTarget{0:D2}' -f $_ }) -join ', '
    $barrierTime = if ($isEntryBarrier) { Get-SharedBarrierTime } else { '' }
    $jobs = @()
    $schedule = $null
    $barrierReadyCount = 0
    if ($isEntryBarrier) {
        [void](Invoke-Sql -Database $maintenanceName -Query 'TRUNCATE TABLE dbo.AgentBarrierReady;')
        $jobs = @(1..4 | ForEach-Object { [pscustomobject]@{ Name="StatUpdate parallel $($Round.ToLowerInvariant()) $_ $suffix"; Id=$null } })
        [void](Invoke-Sql -Database $maintenanceName -Query "UPDATE dbo.AgentBarrierControl SET BarrierTime=CONVERT(time(3),N'$barrierTime') WHERE ControlID=1;")
        [void](Invoke-ParallelProcedureRound -Jobs $jobs)
        $barrierReadyCount = Wait-SharedBarrierReady -Expected $jobs.Count
        [void](Invoke-Sql -Database $maintenanceName -Query 'UPDATE dbo.AgentBarrierControl SET BarrierTime=NULL WHERE ControlID=1;')
    } else {
        $jobs = @(New-RunJobs -Round $Round -Database $targetName -Tables $tables)
        if ($isSameSecond) {
            $schedule = New-AgentOneTimeSchedule -Jobs $jobs -Round $Round
        } else {
            Start-AgentJobs -Jobs $jobs -StaggerSeconds $StaggerSeconds
        }
    }
    $state = if ($isEntryBarrier) { @() } else { @(Wait-AgentJobs -Jobs $jobs) }
    $ev = Get-RunEvidence -Jobs $jobs -Mark $mark -Direct:$isEntryBarrier
    $roundKey = if ($isSameSecond) { 'same_second_' + $Round.Substring(10).ToLowerInvariant() } elseif ($isEntryBarrier) { 'entry_barrier_' + $Round.Substring(12).ToLowerInvariant() } else { $Round.ToLowerInvariant() }
    $roundEvidence = [ordered]@{
        scheduled_start = if ($schedule) { "$($schedule.Date)/$($schedule.Time)" } else { $null }
        barrier_time = if ($isEntryBarrier) { $barrierTime } else { $null }
        starts = @($state | ForEach-Object { [ordered]@{ job = $_.Name; requested = if ($_.Requested) { $_.Requested.ToString('o') } else { $null }; request_source = $_.RequestSource; start = if ($_.Started) { $_.Started.ToString('o') } else { $null }; stop = if ($_.Stopped) { $_.Stopped.ToString('o') } else { $null } } })
        history = @($ev.History | ForEach-Object { [ordered]@{ job = $_.Name; status = $_.Status; message = $_.Message } })
        outcomes = @($ev.Outcomes | ForEach-Object { [ordered]@{ job = $_.JobName; return_code = $_.ReturnCode; found = $_.StatsFound; processed = $_.StatsProcessed; failed = $_.StatsFailed; remaining = $_.StatsRemaining; stop_reason = $_.StopReason } })
        summaries = @($ev.Summaries | ForEach-Object { [ordered]@{ job = $_.JobName; run_label = $_.RunLabel; summary_id = $_.SummaryId; status = $_.SummaryStatus; warning_codes = $_.WarningsCodes; found = $_.StatsFound; processed = $_.StatsProcessed; failed = $_.StatsFailed; remaining = $_.StatsRemaining; stop_reason = $_.StopReason } })
        statistic_updates = @($ev.Counts | ForEach-Object { [ordered]@{ object = $_.ObjectName; statistic = $_.StatisticsName; count = $_.UpdateCount; error_count = $_.ErrorCount } })
    }
    $success = $ev.History.Count -eq 4 -and @($ev.History | Where-Object Status -ne 1).Count -eq 0 -and
        $ev.Outcomes.Count -eq 4 -and @($ev.Outcomes | Where-Object { [int]$_.ReturnCode -ne 0 -or [int]$_.StatsFailed -ne 0 }).Count -eq 0 -and
        $ev.Summaries.Count -eq 4 -and @($ev.Summaries | Where-Object SummaryStatus -eq 'ERROR').Count -eq 0
    $allOnce = $success -and $ev.Counts.Count -eq 32 -and @($ev.Counts | Where-Object { [int]$_.UpdateCount -ne 1 -or [int]$_.ErrorCount -ne 0 }).Count -eq 0
    $roundEvidence['run_success'] = $success
    $roundEvidence['all_once'] = $allOnce
    if ($isEntryBarrier) {
        $barrierState = $barrierReadyCount -eq 4
        $timing = $barrierTime -match '^\d{2}:\d{2}:\d{2}\.\d{3}$' -and $barrierState
        $identityRows = @($ev.RunIdentities)
        $runLabelCount = @($identityRows | ForEach-Object { [string]$_.RunLabel } | Sort-Object -Unique).Count
        $identityCountsOk = $identityRows.Count -eq 4 -and @($identityRows | Where-Object { [int]$_.StartRows -ne 1 -or [int]$_.EndRows -ne 1 }).Count -eq 0
        $identityStatsOk = $identityRows.Count -eq 4 -and (($identityRows | Measure-Object -Property StatisticRows -Sum).Sum -eq 32)
        $prefixes = @()
        $identityFormatOk = $identityRows.Count -eq 4
        foreach ($identity in $identityRows) {
            $label = [string]$identity.RunLabel
            if ($label -match '^(.+_\d{8}_\d{6})(?:_\d{3}_\d+)?$') { $prefixes += $Matches[1] } else { $prefixes += $label }
            if ($label.Length -gt 100 -or $label -notmatch '^.+_\d{8}_\d{6}_\d{3}_\d+$') {
                $identityFormatOk = $false
            }
        }
        $startPrefixCount = @($prefixes | Sort-Object -Unique).Count
        $identityValid = $identityRows.Count -eq 4 -and $runLabelCount -eq 4 -and $startPrefixCount -eq 1 -and
            $identityCountsOk -and $identityStatsOk -and $identityFormatOk -and $allOnce
        $roundEvidence['run_label_identity'] = [ordered]@{
            run_rows=$identityRows.Count
            distinct_labels=$runLabelCount
            shared_start_prefix_count=$startPrefixCount
            one_start_one_end=$identityCountsOk
            stats_owned_by_each_run=$identityStatsOk
            suffix_shape_ok=$identityFormatOk
            valid=$identityValid
        }
        $roundEvidence['barrier'] = [ordered]@{ time=$barrierTime; ready_rows=$barrierReadyCount; all_sessions_ready=$barrierState }
        $roundEvidence['barrier_valid'] = $timing
        [void](Add-Member -InputObject $ev -NotePropertyName BarrierValid -NotePropertyValue $timing -Force)
        [void](Add-Member -InputObject $ev -NotePropertyName RunIdentityValid -NotePropertyValue $identityValid -Force)
    } elseif ($isSameSecond) {
        $requestedSeconds = @($state | Where-Object Requested | ForEach-Object { $_.Requested.ToString('yyyy-MM-dd HH:mm:ss') } | Sort-Object -Unique)
        $sourcesAreSchedules = $state.Count -eq 4 -and @($state | Where-Object { $_.RequestSource -notin @('1','SOURCE_SCHEDULER') }).Count -eq 0
        $scheduleRows = @(Get-AgentScheduleState -Jobs $jobs)
        $sharedSchedule = $schedule -and $scheduleRows.Count -eq 4 -and
            @($scheduleRows | Where-Object { $_.ScheduleId -ne $schedule.Id -or $_.FrequencyType -ne 1 -or $_.StartDate -ne $schedule.Date -or $_.StartTime -ne $schedule.Time }).Count -eq 0
        $validActual = @($state | Where-Object { $null -ne $_.Started -and $null -ne $_.Stopped }).Count -eq 4
        if ($validActual) {
            $minStart = ($state | ForEach-Object Started | Measure-Object -Minimum).Minimum
            $maxStart = ($state | ForEach-Object Started | Measure-Object -Maximum).Maximum
            $startSpread = ($maxStart - $minStart).TotalSeconds
        } else { $startSpread = $null }
        $overlapPairs = 0
        for ($i=0; $i -lt $state.Count; $i++) {
            for ($j=$i+1; $j -lt $state.Count; $j++) {
                if ($state[$i].Started -and $state[$i].Stopped -and $state[$j].Started -and $state[$j].Stopped -and
                    $state[$i].Started -lt $state[$j].Stopped -and $state[$j].Started -lt $state[$i].Stopped) { $overlapPairs++ }
            }
        }
        $expectedRequestedSecond = if ($schedule) {
            $value = '{0:D8}{1:D6}' -f $schedule.Date,$schedule.Time
            [datetime]::ParseExact($value,'yyyyMMddHHmmss',[Globalization.CultureInfo]::InvariantCulture).ToString('yyyy-MM-dd HH:mm:ss')
        } else { '' }
        $timing = $sharedSchedule -and $sourcesAreSchedules -and $validActual -and $startSpread -le 5
        $roundEvidence['schedule'] = [ordered]@{ id=if($schedule){$schedule.Id}else{$null}; rows=$scheduleRows.Count; shared=$sharedSchedule; requested_sources_are_schedule=$sourcesAreSchedules; expected_requested_second=$expectedRequestedSecond; common_requested_second=if($requestedSeconds.Count -eq 1){$requestedSeconds[0]}else{$requestedSeconds}; start_spread_seconds=$startSpread; overlap_pairs=$overlapPairs }
        $roundEvidence['schedule_valid'] = $timing
        [void](Add-Member -InputObject $ev -NotePropertyName ScheduleValid -NotePropertyValue $timing -Force)
    } else {
        $times = @($state | Where-Object Started | ForEach-Object Started)
        if ($times.Count -ge 2) {
            $minimum = ($times | Measure-Object -Minimum).Minimum
            $maximum = ($times | Measure-Object -Maximum).Maximum
            $span = ($maximum - $minimum).TotalSeconds
        } else { $span = 0 }
        $timing = $state.Count -eq 4 -and $span -ge 4
        Add-Check 'SQL Agent jobs run with staggered start times' $timing "start span ${span}s; $(Format-JobFailures $ev)"
        Add-Check 'Staggered SQL Agent jobs each update every stale statistic once' $allOnce $(if ($allOnce) { '32 statistics updated once; no CommandLog errors' } else { (Format-JobFailures $ev) + '; ' + (@($ev.Counts | Where-Object { [int]$_.UpdateCount -ne 1 -or [int]$_.ErrorCount -ne 0 } | ForEach-Object { "$($_.ObjectName).$($_.StatisticsName) count=$($_.UpdateCount) errors=$($_.ErrorCount)" }) -join ', ') })
    }
    $evidence[$roundKey] = $roundEvidence
    [void](Add-Member -InputObject $ev -NotePropertyName AllOnce -NotePropertyValue $allOnce -Force)
    [void](Add-Member -InputObject $ev -NotePropertyName RunSuccessful -NotePropertyValue $success -Force)
    if (-not $success) {
        $jobDetail = Format-JobFailures $ev
        Write-Warning "$Round worker/job outcome: $jobDetail"
    }
    return $ev
}

Write-Host "SQL Agent parallel job tests ($Version)" -ForegroundColor Cyan
try {
    $service = Invoke-Sql -Query "SELECT running=COUNT(*), ProductVersion=CONVERT(nvarchar(64),SERVERPROPERTY(N'ProductVersion')) FROM sys.dm_server_services WHERE servicename LIKE N'%SQL Server Agent%' AND status_desc=N'Running';"
    $agentRunning = [int]$service.Tables[0].Rows[0]['running'] -gt 0
    $script:SqlBuild = [string]$service.Tables[0].Rows[0]['ProductVersion']
    if ([string]::IsNullOrWhiteSpace($script:SqlBuild)) { throw 'SQL Server ProductVersion was not returned by SERVERPROPERTY.' }
    Add-Check 'SQL Server Agent is running in the test server' $agentRunning $(if ($agentRunning) { 'service status is Running' } else { 'SQL Server Agent service is missing or not running' })
    if (-not $agentRunning) { throw 'SQL Server Agent is not running; no jobs were created.' }

    [void](Invoke-Sql -Query "CREATE DATABASE [$maintenanceName];")
    $createdDatabases.Add($maintenanceName)
    $maintenanceSchema = @'
CREATE TABLE dbo.CommandLog(ID int IDENTITY(1,1) NOT NULL PRIMARY KEY,DatabaseName nvarchar(128) NULL,SchemaName nvarchar(128) NULL,ObjectName nvarchar(128) NULL,ObjectType nvarchar(50) NULL,IndexName nvarchar(128) NULL,IndexType tinyint NULL,StatisticsName nvarchar(128) NULL,PartitionNumber int NULL,ExtendedInfo xml NULL,Command nvarchar(max) NULL,CommandType nvarchar(60) NULL,StartTime datetime2 NULL,EndTime datetime2 NULL,ErrorNumber int NULL,ErrorMessage nvarchar(max) NULL);
CREATE TABLE dbo.Queue(QueueID int NOT NULL IDENTITY(1,1) PRIMARY KEY,QueueType nvarchar(50) NOT NULL DEFAULT N'sp_StatUpdate',SchemaName sysname NOT NULL DEFAULT N'dbo',ObjectName sysname NOT NULL DEFAULT N'sp_StatUpdate',Parameters nvarchar(max) NULL,ParameterFingerprint int NULL,QueueStartTime datetime2(3) NULL,SessionID smallint NULL,RequestID int NULL,RequestStartTime datetime NULL);
CREATE TABLE dbo.AgentJobOutcome(JobName sysname NOT NULL PRIMARY KEY,ReturnCode int NULL,StopReason nvarchar(100) NULL,StatsFound int NULL,StatsProcessed int NULL,StatsFailed int NULL,StatsRemaining int NULL,CapturedAt datetime2 NOT NULL);
CREATE TABLE dbo.AgentBarrierReady(JobName sysname NOT NULL PRIMARY KEY,ReachedAt datetime2 NOT NULL DEFAULT SYSDATETIME());
CREATE TABLE dbo.AgentBarrierControl(ControlID int NOT NULL PRIMARY KEY,BarrierTime time(3) NULL);
INSERT dbo.AgentBarrierControl(ControlID,BarrierTime) VALUES(1,NULL);
CREATE TABLE dbo.AgentExpectedStats(ObjectName sysname NOT NULL,StatisticsName sysname NOT NULL,PRIMARY KEY(ObjectName,StatisticsName));
CREATE TABLE dbo.AgentFailureInjection(Attempted bit NOT NULL,Dropped bit NOT NULL,Detail nvarchar(2000) NULL);
'@
    [void](Invoke-Sql -Database $maintenanceName -Query $maintenanceSchema)
    Install-Procedure

    New-FixtureDatabase -Name $targetName
    $sameSecondRounds = @()
    for ($roundNumber = 1; $roundNumber -le 5; $roundNumber++) {
        $sameSecondRounds += Invoke-Round -Round "SameSecond$roundNumber"
    }
    $sameSecondSchedulesOk = $sameSecondRounds.Count -eq 5 -and @($sameSecondRounds | Where-Object { -not $_.ScheduleValid }).Count -eq 0
    $sameSecondAllOnce = $sameSecondRounds.Count -eq 5 -and @($sameSecondRounds | Where-Object { -not $_.AllOnce }).Count -eq 0
    $sameSecondSuccessful = $sameSecondRounds.Count -eq 5 -and @($sameSecondRounds | Where-Object { -not $_.RunSuccessful }).Count -eq 0
    $sameSecondSummaries = @($sameSecondRounds | ForEach-Object { $_.Summaries })
    $sameSecondWarningCount = @($sameSecondSummaries | Where-Object SummaryStatus -eq 'WARNING').Count
    Add-Check 'SQL Agent schedules four parallel jobs for the same second' $sameSecondSchedulesOk "five same-second rounds; valid schedules=$(@($sameSecondRounds | Where-Object ScheduleValid).Count)/5"
    Add-Check 'Same-second SQL Agent jobs each update every stale statistic once' $sameSecondAllOnce "five rounds; complete rounds=$(@($sameSecondRounds | Where-Object AllOnce).Count)/5"
    $sameSecondNoWarning = $sameSecondAllOnce -and $sameSecondSuccessful -and $sameSecondSummaries.Count -eq 20 -and $sameSecondWarningCount -eq 0
    Add-Check 'Same-second SQL Agent summaries avoid WARNING when every statistic updates once' $sameSecondNoWarning "five rounds; warning summaries=$sameSecondWarningCount/20; summaries=$($sameSecondSummaries.Count)/20"

    $entryBarrierRounds = @()
    for ($roundNumber = 1; $roundNumber -le 3; $roundNumber++) {
        $entryBarrierRounds += Invoke-Round -Round "EntryBarrier$roundNumber"
    }
    $entryBarriersOk = $entryBarrierRounds.Count -eq 3 -and @($entryBarrierRounds | Where-Object { -not $_.BarrierValid }).Count -eq 0
    $entryIdentitiesOk = $entryBarrierRounds.Count -eq 3 -and @($entryBarrierRounds | Where-Object { -not $_.RunIdentityValid }).Count -eq 0
    Add-Check 'Four SQL sessions reach the procedure start-time barrier' $entryBarriersOk "three entry-barrier rounds; ready=$(@($entryBarrierRounds | Where-Object BarrierValid).Count)/3"
    Add-Check 'Same-second procedure entries get distinct labels and own their rows' $entryIdentitiesOk "identity-valid rounds=$(@($entryBarrierRounds | Where-Object RunIdentityValid).Count)/3"
    Invoke-Round -Round 'Staggered' -StaggerSeconds 2 | Out-Null

    New-FixtureDatabase -Name $failureName -FailureFixture $true
    [void](Invoke-Sql -Database $maintenanceName -Query 'INSERT dbo.AgentFailureInjection(Attempted,Dropped,Detail) VALUES(0,0,NULL);')
    $escapedFailureName = $failureName.Replace("'", "''")
    [void](Invoke-Sql -Database $maintenanceName -Query @"
CREATE TRIGGER dbo.AgentFailureInjectionTrigger ON dbo.CommandLog AFTER INSERT AS
BEGIN
    SET NOCOUNT ON;
    IF EXISTS (
        SELECT 1 FROM inserted
        WHERE DatabaseName=N'$escapedFailureName'
          AND ObjectName=N'AgentFailureTarget'
          AND StatisticsName=N'st_AgentFailureTarget_c1'
          AND CommandType=N'UPDATE_STATISTICS'
          AND EndTime IS NULL
    ) AND EXISTS (SELECT 1 FROM dbo.AgentFailureInjection WHERE Attempted=0)
    BEGIN
        UPDATE dbo.AgentFailureInjection SET Attempted=1;
        BEGIN TRY
            DECLARE @drop nvarchar(1000)=N'USE [$escapedFailureName]; DROP STATISTICS dbo.AgentFailureTarget.st_AgentFailureTarget_c1;';
            EXEC sys.sp_executesql @drop;
            UPDATE dbo.AgentFailureInjection SET Dropped=1,Detail=N'target statistic dropped after its CommandLog start row';
        END TRY
        BEGIN CATCH
            UPDATE dbo.AgentFailureInjection SET Detail=ERROR_MESSAGE();
        END CATCH;
    END;
END;
"@)
    $failureTables = 'dbo.AgentFailureTarget,dbo.AgentLaterTarget'
    $failureJobs = @(New-RunJobs -Round 'StatisticFailure' -Database $failureName -Tables $failureTables -Count 1 -LockTimeout 0 -TimeLimit 120)
    $failureMark = Get-CommandLogMark
    Start-AgentJobs -Jobs $failureJobs
    [void](Wait-AgentJobs -Jobs $failureJobs)
    $failureEvidence = Get-RunEvidence -Jobs $failureJobs -Mark $failureMark
    $failureRow = $failureEvidence.Outcomes | Select-Object -First 1
    $failureLogs = Invoke-Sql -Database $maintenanceName -Query @"
SELECT FailureCount=COALESCE(SUM(CASE WHEN StatisticsName=N'st_AgentFailureTarget_c1' AND ErrorNumber IS NOT NULL AND ErrorNumber<>0 THEN 1 ELSE 0 END),0),
       LaterUpdateCount=COALESCE(SUM(CASE WHEN StatisticsName=N'st_AgentLaterTarget_c1' AND CommandType=N'UPDATE_STATISTICS' THEN 1 ELSE 0 END),0),
       EndRowCount=COALESCE(SUM(CASE WHEN CommandType=N'SP_STATUPDATE_END' THEN 1 ELSE 0 END),0),
       FailureLogId=MIN(CASE WHEN StatisticsName=N'st_AgentFailureTarget_c1' AND ErrorNumber IS NOT NULL AND ErrorNumber<>0 THEN ID END),
       LaterLogId=MIN(CASE WHEN StatisticsName=N'st_AgentLaterTarget_c1' AND CommandType=N'UPDATE_STATISTICS' THEN ID END)
FROM dbo.CommandLog
WHERE ID>$failureMark;
"@
    $failureHistory = $failureEvidence.History | Select-Object -First 1
    $logRow = $failureLogs.Tables[0].Rows[0]
    $failureCount = [int]$logRow['FailureCount']
    $laterCount = [int]$logRow['LaterUpdateCount']
    $endCount = [int]$logRow['EndRowCount']
    $failureLogId = if ($logRow['FailureLogId'] -eq [DBNull]::Value) { $null } else { [long]$logRow['FailureLogId'] }
    $laterLogId = if ($logRow['LaterLogId'] -eq [DBNull]::Value) { $null } else { [long]$logRow['LaterLogId'] }
    $queue = Invoke-Sql -Database $maintenanceName -Query @"
SELECT TOP (1)
    TableStartTime=CONVERT(nvarchar(30),qs.TableStartTime,126),
    TableEndTime=CONVERT(nvarchar(30),qs.TableEndTime,126)
FROM dbo.Queue AS q
JOIN dbo.QueueStatistic AS qs ON qs.QueueID=q.QueueID
WHERE q.Parameters LIKE N'%$failureName%'
  AND qs.ObjectName=N'AgentFailureTarget'
ORDER BY qs.QueueID DESC;
"@
    $queueRow = if ($queue.Tables[0].Rows.Count) { $queue.Tables[0].Rows[0] } else { $null }
    $queueStarted = $queueRow -and $queueRow['TableStartTime'] -ne [DBNull]::Value
    $queueEnded = $queueRow -and $queueRow['TableEndTime'] -ne [DBNull]::Value
    $failureHistoryStatus = if ($failureHistory) { $failureHistory.Status } else { $null }
    $failureHistoryMessage = if ($failureHistory) { $failureHistory.Message } else { 'no job history row' }
    $injection = Invoke-Sql -Database $maintenanceName -Query 'SELECT TOP (1) Attempted,Dropped,Detail FROM dbo.AgentFailureInjection;'
    $injectionRow = $injection.Tables[0].Rows[0]
    $injectionAttempted = [bool]$injectionRow['Attempted']
    $injectionDropped = [bool]$injectionRow['Dropped']
    $injectionDetail = if ($injectionRow['Detail'] -eq [DBNull]::Value) { '' } else { [string]$injectionRow['Detail'] }
    $cutOffAtFailure = $failureHistoryStatus -eq 0 -and $endCount -eq 0 -and $laterCount -eq 0 -and $queueStarted -and -not $queueEnded
    $completedAfterFailure = $endCount -eq 1 -and $laterCount -gt 0 -and $queueEnded -and $failureLogId -lt $laterLogId
    $failureRecorded = $injectionAttempted -and $injectionDropped -and $failureEvidence.History.Count -eq 1 -and $null -ne $failureHistoryStatus -and $failureCount -gt 0 -and ($cutOffAtFailure -or $completedAfterFailure)
    $evidence.failure = [ordered]@{
        injection_attempted=$injectionAttempted; injection_dropped=$injectionDropped; injection_detail=$injectionDetail
        job=$failureJobs[0].Name; history_status=$failureHistoryStatus; history_message=$failureHistoryMessage
        outcome_row=($null -ne $failureRow); return_code=if($failureRow){$failureRow.ReturnCode}else{$null}
        failed_stat='st_AgentFailureTarget_c1'; commandlog_errors=$failureCount; error_log_id=$failureLogId; end_rows=$endCount
        later_stat='st_AgentLaterTarget_c1'; later_updates=$laterCount; later_log_id=$laterLogId
        queue_table_start=if($queueStarted){[string]$queueRow['TableStartTime']}else{$null}
        queue_table_end=if($queueEnded){[string]$queueRow['TableEndTime']}else{$null}
        observed_pattern=if($cutOffAtFailure){'Agent cut off the step at the first statistic error'}elseif($completedAfterFailure){'Procedure continued and wrote its END row'}else{'unrecognized failure outcome'}
    }
    Add-Check 'A failed statistic records Agent history, END, later work and queue state' $failureRecorded "injection_attempted=$injectionAttempted injection_dropped=$injectionDropped injection_detail=$injectionDetail job=$($failureJobs[0].Name) statistic=st_AgentFailureTarget_c1 CommandLogErrors=$failureCount history=$failureHistoryStatus`: $failureHistoryMessage end_rows=$endCount later_stat_updates=$laterCount queue_start=$(if($queueStarted){$queueRow['TableStartTime']}else{'NULL'}) queue_end=$(if($queueEnded){$queueRow['TableEndTime']}else{'NULL'})"

    Set-StatsStale
    $largeNoWorkJobs = @(New-RunJobs -Round 'NoProcessingLarge' -Database $targetName -Tables ((1..4 | ForEach-Object { 'dbo.AgentTarget{0:D2}' -f $_ }) -join ', ') -Count 1 -TimeLimit 0)
    $largeNoWorkMark = Get-CommandLogMark
    Start-AgentJobs -Jobs $largeNoWorkJobs
    [void](Wait-AgentJobs -Jobs $largeNoWorkJobs)
    $largeNoWorkEvidence = Get-RunEvidence -Jobs $largeNoWorkJobs -Mark $largeNoWorkMark
    $largeNoWorkRow = $largeNoWorkEvidence.Outcomes | Select-Object -First 1
    $largeNoWorkHistory = $largeNoWorkEvidence.History | Select-Object -First 1
    $largeNoWorkStepHistory = @(Get-JobHistory -Jobs $largeNoWorkJobs -StepId 1) | Select-Object -First 1
    $largeNoWorkSummary = $largeNoWorkEvidence.Summaries | Select-Object -First 1
    $largeNoWorkStepMessageMatches = [string]$largeNoWorkStepHistory.Message -like '*sp_StatUpdate completed with ERROR*' -and
        [string]$largeNoWorkStepHistory.Message -like '*StopReason=*' -and [string]$largeNoWorkStepHistory.Message -like '*StatsFound=*' -and
        [string]$largeNoWorkStepHistory.Message -like '*StatsProcessed=*'
    $largeNoWorkRecorded = $largeNoWorkSummary -and [int]$largeNoWorkSummary.StatsFound -gt 0 -and [int]$largeNoWorkSummary.StatsProcessed -eq 0 -and
        [string]$largeNoWorkSummary.SummaryStatus -eq 'ERROR' -and [string]$largeNoWorkSummary.WarningsCodes -match '(^|\|)SILENT_NOOP($|\|)'
    $largeNoWorkHistoryTruncated = [string]$largeNoWorkStepHistory.Message -and [string]$largeNoWorkStepHistory.Message.Length -ge 3900 -and -not $largeNoWorkStepMessageMatches

    Set-StatsStale
    [void](Invoke-Sql -Database $targetName -Query @"
CREATE TABLE dbo.AgentMessageTarget (id int NOT NULL, value int NOT NULL);
;WITH n AS
(
    SELECT TOP (100) rn=CONVERT(int, ROW_NUMBER() OVER (ORDER BY (SELECT NULL)))
    FROM sys.all_objects
)
INSERT dbo.AgentMessageTarget(id,value) SELECT rn,rn FROM n;
CREATE STATISTICS st_AgentMessageTarget ON dbo.AgentMessageTarget(value);
UPDATE dbo.AgentMessageTarget SET value=value+1000 WHERE id=1;
"@)
    $shortNoWorkJobs = @(New-RunJobs -Round 'NoProcessingShort' -Database $targetName -Tables 'dbo.AgentMessageTarget' -Count 1 -TimeLimit 0)
    $shortNoWorkMark = Get-CommandLogMark
    Start-AgentJobs -Jobs $shortNoWorkJobs
    [void](Wait-AgentJobs -Jobs $shortNoWorkJobs)
    $shortNoWorkEvidence = Get-RunEvidence -Jobs $shortNoWorkJobs -Mark $shortNoWorkMark
    $shortNoWorkRow = $shortNoWorkEvidence.Outcomes | Select-Object -First 1
    $shortNoWorkHistory = $shortNoWorkEvidence.History | Select-Object -First 1
    $shortNoWorkStepHistory = @(Get-JobHistory -Jobs $shortNoWorkJobs -StepId 1) | Select-Object -First 1
    $shortNoWorkSummary = $shortNoWorkEvidence.Summaries | Select-Object -First 1
    $shortNoWorkStepMessageMatches = [string]$shortNoWorkStepHistory.Message -like '*sp_StatUpdate completed with ERROR*' -and
        [string]$shortNoWorkStepHistory.Message -like '*StopReason=*' -and [string]$shortNoWorkStepHistory.Message -like '*StatsFound=*' -and
        [string]$shortNoWorkStepHistory.Message -like '*StatsProcessed=*'
    $shortNoWorkRecorded = $shortNoWorkSummary -and [int]$shortNoWorkSummary.StatsFound -gt 0 -and [int]$shortNoWorkSummary.StatsProcessed -eq 0 -and
        [string]$shortNoWorkSummary.SummaryStatus -eq 'ERROR' -and [string]$shortNoWorkSummary.WarningsCodes -match '(^|\|)SILENT_NOOP($|\|)'
    $shortNoWorkHistoryTruncated = [string]$shortNoWorkStepHistory.Message -and [string]$shortNoWorkStepHistory.Message.Length -ge 3900 -and -not $shortNoWorkStepMessageMatches
    $evidence.no_processing_large = [ordered]@{ job=$largeNoWorkJobs[0].Name; job_history_status=$largeNoWorkHistory.Status; job_history_message=$largeNoWorkHistory.Message; step_history_status=$largeNoWorkStepHistory.Status; step_history_message=$largeNoWorkStepHistory.Message; step_message_truncated=$largeNoWorkHistoryTruncated; outcome_row=($null -ne $largeNoWorkRow); stats_found=$largeNoWorkSummary.StatsFound; stats_processed=$largeNoWorkSummary.StatsProcessed; stop_reason=$largeNoWorkSummary.StopReason; summary_status=$largeNoWorkSummary.SummaryStatus; warning_codes=$largeNoWorkSummary.WarningsCodes }
    $evidence.no_processing_short = [ordered]@{ job=$shortNoWorkJobs[0].Name; job_history_status=$shortNoWorkHistory.Status; job_history_message=$shortNoWorkHistory.Message; step_history_status=$shortNoWorkStepHistory.Status; step_history_message=$shortNoWorkStepHistory.Message; step_message_truncated=$shortNoWorkHistoryTruncated; step_error_message_matches=$shortNoWorkStepMessageMatches; outcome_row=($null -ne $shortNoWorkRow); stats_found=$shortNoWorkSummary.StatsFound; stats_processed=$shortNoWorkSummary.StatsProcessed; stop_reason=$shortNoWorkSummary.StopReason; summary_status=$shortNoWorkSummary.SummaryStatus; warning_codes=$shortNoWorkSummary.WarningsCodes }
    # Both job rows fail; each step message may be truncated or carry the error text.
    $noWorkRecorded = $largeNoWorkRecorded -and $largeNoWorkHistory.Status -eq 0 -and $largeNoWorkStepHistory.Status -eq 0 -and ($largeNoWorkHistoryTruncated -or $largeNoWorkStepMessageMatches) -and
        $shortNoWorkRecorded -and $shortNoWorkHistory.Status -eq 0 -and $shortNoWorkStepHistory.Status -eq 0 -and ($shortNoWorkHistoryTruncated -or $shortNoWorkStepMessageMatches)
    Add-Check 'Agent records the history and ERROR summary for a found-but-unprocessed run' $noWorkRecorded "large_job=$($largeNoWorkJobs[0].Name) large_found=$($largeNoWorkSummary.StatsFound) large_processed=$($largeNoWorkSummary.StatsProcessed) large_job_history=$($largeNoWorkHistory.Status) large_step_history=$($largeNoWorkStepHistory.Status) large_step_message_truncated=$largeNoWorkHistoryTruncated; short_job=$($shortNoWorkJobs[0].Name) short_found=$($shortNoWorkSummary.StatsFound) short_processed=$($shortNoWorkSummary.StatsProcessed) short_summary=$($shortNoWorkSummary.SummaryStatus) short_job_history=$($shortNoWorkHistory.Status) short_step_history=$($shortNoWorkStepHistory.Status) short_step_message_truncated=$shortNoWorkHistoryTruncated short_step_error_matches=$shortNoWorkStepMessageMatches"

    Set-StatsStale
    $warningJobs = @(New-RunJobs -Round 'WarningBatchLimit' -Database $targetName -Tables ((1..4 | ForEach-Object { 'dbo.AgentTarget{0:D2}' -f $_ }) -join ', ') -Count 1 -TimeLimit 120 -BatchLimit 1)
    $warningMark = Get-CommandLogMark
    Start-AgentJobs -Jobs $warningJobs
    [void](Wait-AgentJobs -Jobs $warningJobs)
    $warningEvidence = Get-RunEvidence -Jobs $warningJobs -Mark $warningMark
    $warningRow = $warningEvidence.Outcomes | Select-Object -First 1
    $warningHistory = $warningEvidence.History | Select-Object -First 1
    $warningSummary = $warningEvidence.Summaries | Select-Object -First 1
    $warningRecorded = $warningRow -and [int]$warningRow.ReturnCode -eq 0 -and [int]$warningRow.StatsProcessed -gt 0 -and [int]$warningRow.StatsRemaining -gt 0 -and
        [string]$warningSummary.SummaryStatus -eq 'WARNING' -and $warningHistory.Status -eq 1
    $evidence.warning = [ordered]@{ job=$warningJobs[0].Name; history_status=$warningHistory.Status; history_message=$warningHistory.Message; return_code=$warningRow.ReturnCode; stats_processed=$warningRow.StatsProcessed; stats_remaining=$warningRow.StatsRemaining; stop_reason=$warningRow.StopReason; summary_status=$warningSummary.SummaryStatus }
    Add-Check 'Agent records a WARNING run with remaining statistics as succeeded' $warningRecorded "job=$($warningJobs[0].Name) return=$($warningRow.ReturnCode) processed=$($warningRow.StatsProcessed) remaining=$($warningRow.StatsRemaining) stop=$($warningRow.StopReason) summary=$($warningSummary.SummaryStatus) history=$($warningHistory.Status): $($warningHistory.Message)"
} catch {
    $fatal = [string]$_.Exception.Message
    if ($_.InvocationInfo.ScriptLineNumber) {
        $fatal += "`nTest script line $($_.InvocationInfo.ScriptLineNumber): $($_.InvocationInfo.Line.Trim())"
    }
    if ($_.ScriptStackTrace) {
        $safeStack = $_.ScriptStackTrace -replace '(?m)^at ([^,]+), .*?: line (\d+)$', 'at $1, line $2'
        $fatal += "`n$safeStack"
    }
    if ($Password) { $fatal = $fatal.Replace($Password, '***') }
    Write-Warning "SQL Agent suite stopped: $fatal"
} finally {
    foreach ($job in $createdJobs) {
        try {
            [void](Invoke-Sql -Query "IF EXISTS (SELECT 1 FROM msdb.dbo.sysjobactivity WHERE job_id=CONVERT(uniqueidentifier,N'$($job.Id)') AND stop_execution_date IS NULL AND start_execution_date IS NOT NULL) EXEC msdb.dbo.sp_stop_job @job_id=N'$($job.Id)';")
            [void](Invoke-Sql -Query "IF EXISTS (SELECT 1 FROM msdb.dbo.sysjobs WHERE job_id=CONVERT(uniqueidentifier,N'$($job.Id)')) EXEC msdb.dbo.sp_delete_job @job_id=N'$($job.Id)', @delete_history=1, @delete_unused_schedule=1;")
        } catch { $message=[string]$_.Exception.Message; if ($Password) { $message=$message.Replace($Password,'***') }; $cleanupDetail += "$($job.Name): $message; " }
    }
    foreach ($scheduleId in $createdSchedules) {
        try { [void](Invoke-Sql -Query "IF EXISTS (SELECT 1 FROM msdb.dbo.sysschedules WHERE schedule_id=$scheduleId) EXEC msdb.dbo.sp_delete_schedule @schedule_id=$scheduleId, @force_delete=1;") }
        catch { $message=[string]$_.Exception.Message; if ($Password) { $message=$message.Replace($Password,'***') }; $cleanupDetail += "schedule cleanup: $message; " }
    }
    foreach ($database in @($createdDatabases | Select-Object -Unique)) {
        try { [void](Invoke-Sql -Query "IF DB_ID(N'$database') IS NOT NULL BEGIN ALTER DATABASE [$database] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$database]; END;") }
        catch { $message=[string]$_.Exception.Message; if ($Password) { $message=$message.Replace($Password,'***') }; $cleanupDetail += "database cleanup: $message; " }
    }
}

$cleanupPassed = -not $cleanupDetail
try {
    $nameList = ($createdJobs | ForEach-Object { "CONVERT(uniqueidentifier,N'$($_.Id)')" }) -join ','
    $remainingJobs = 0; $remainingHistory = 0
    if ($nameList) {
        $cleanup = Invoke-Sql -Query "SELECT jobs=(SELECT COUNT(*) FROM msdb.dbo.sysjobs WHERE job_id IN ($nameList)), history=(SELECT COUNT(*) FROM msdb.dbo.sysjobhistory WHERE job_id IN ($nameList));"
        $remainingJobs = [int]$cleanup.Tables[0].Rows[0]['jobs']; $remainingHistory = [int]$cleanup.Tables[0].Rows[0]['history']
    }
    $remainingSchedules = 0
    if ($createdSchedules.Count) {
        $scheduleList = $createdSchedules -join ','
        $cleanup = Invoke-Sql -Query "SELECT remaining=COUNT(*) FROM msdb.dbo.sysschedules WHERE schedule_id IN ($scheduleList);"
        $remainingSchedules = [int]$cleanup.Tables[0].Rows[0]['remaining']
    }
    $remainingDatabases = 0
    if ($createdDatabases.Count) {
        $dbList = ($createdDatabases | Select-Object -Unique | ForEach-Object { "N'$_'" }) -join ','
        $cleanup = Invoke-Sql -Query "SELECT remaining=COUNT(*) FROM sys.databases WHERE name IN ($dbList);"
        $remainingDatabases = [int]$cleanup.Tables[0].Rows[0]['remaining']
    }
    $cleanupPassed = $cleanupPassed -and $remainingJobs -eq 0 -and $remainingHistory -eq 0 -and $remainingSchedules -eq 0 -and $remainingDatabases -eq 0
    if ($cleanupPassed) { $cleanupDetail = 'run-created jobs, history and databases removed' }
    else { $cleanupDetail += "remaining jobs=$remainingJobs history=$remainingHistory schedules=$remainingSchedules databases=$remainingDatabases" }
} catch { $cleanupPassed = $false; $message=[string]$_.Exception.Message; if ($Password) { $message=$message.Replace($Password,'***') }; $cleanupDetail += $message }
Add-Check 'SQL Agent test objects are cleaned up' $cleanupPassed $cleanupDetail

$requiredNames = @(
    'SQL Server Agent is running in the test server',
    'SQL Agent schedules four parallel jobs for the same second',
    'Same-second SQL Agent jobs each update every stale statistic once',
    'Same-second SQL Agent summaries avoid WARNING when every statistic updates once',
    'Four SQL sessions reach the procedure start-time barrier',
    'Same-second procedure entries get distinct labels and own their rows',
    'SQL Agent jobs run with staggered start times',
    'Staggered SQL Agent jobs each update every stale statistic once',
    'A failed statistic records Agent history, END, later work and queue state',
    'Agent records the history and ERROR summary for a found-but-unprocessed run',
    'Agent records a WARNING run with remaining statistics as succeeded',
    'SQL Agent test objects are cleaned up'
)
foreach ($name in $requiredNames) {
    if (@($results | Where-Object Test -eq $name).Count -eq 0) {
        Add-Check $name $false $(if ($fatal) { $fatal } else { 'The scenario did not produce evidence.' })
    }
}

if ($ResultsPath) {
    $build = $script:SqlBuild
    $alive = $true
    $checks = @($results | ForEach-Object {
        $c = [ordered]@{ check=$_.Test; result=$_.Result; duration_ms=[long]$_.DurationMs }
        if ($_.Result -ne 'PASS') { $c.reason=[string]$_.Detail }
        $c
    })
    $evidencePath = Join-Path (Split-Path -Parent $ResultsPath) 'sql-agent-job-evidence.json'
    $evidence | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $evidencePath -Encoding utf8
    Import-Module (Join-Path $PSScriptRoot 'ReleaseResults.psm1') -Force
    [void](Write-ReleaseRunList -Path $ResultsPath -Commit $commit -SqlVersion $Version -SqlBuild $build -ServerAliveAtEnd $alive -Suite 'SqlAgentParallelJobs' -ExpectedCount 12 -Checks $checks -StartedAt $startedAt -EndedAt (Get-Date) -DurationMs ([Math]::Max(1,[long]((Get-Date)-$startedAt).TotalMilliseconds)))
}
if (@($results | Where-Object Result -ne 'PASS').Count -gt 0) { exit 1 }
