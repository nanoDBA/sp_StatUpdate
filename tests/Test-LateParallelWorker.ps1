[CmdletBinding()]
param(
    [string]$Server = '127.0.0.1',
    [int]$Port = 1432,
    [string]$Password = $(if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $env:SPSTATUPDATE_TEST_SQL_PASSWORD } else { '' }),
    [ValidateSet('2019','2022','2025')][string]$Version = '2022',
    [string]$ResultsPath = ''
)

$ErrorActionPreference = 'Stop'
if (-not $Password) { throw 'Release-gate SQL credentials are unavailable.' }
$script:RunStartedAt = Get-Date
$script:LastCheckAt = $script:RunStartedAt
$repoRoot = Split-Path -Parent $PSScriptRoot
$commit = (& git -C $repoRoot rev-parse HEAD).Trim()

function Invoke-Sql {
    param([string]$Query, [string]$Db = 'master', [int]$Timeout = 300)
    $connectionString = "Server=$Server,$Port;Database=$Db;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $messages = [System.Collections.ArrayList]::new()
    $connection = $null
    $command = $null
    $reader = $null
    try {
        $connection = [System.Data.SqlClient.SqlConnection]::new($connectionString)
        $connection.add_InfoMessage({ param($sender, $eventArgs); $null = $messages.Add($eventArgs.Message) })
        $connection.FireInfoMessageEventOnUserErrors = $true
        $connection.Open()
        $command = $connection.CreateCommand()
        $command.CommandText = $Query
        $command.CommandTimeout = $Timeout
        $data = [System.Data.DataSet]::new()
        $reader = $command.ExecuteReader()
        do {
            $table = [System.Data.DataTable]::new()
            $table.Load($reader)
            $null = $data.Tables.Add($table)
        } while (-not $reader.IsClosed)
        return @{ Output = $messages; DataSet = $data; ExitCode = 0 }
    } catch {
        return @{ Output = @($_.Exception.InnerException.Message, $_.Exception.Message) + $messages; DataSet = $null; ExitCode = 1 }
    } finally {
        if ($reader) { $reader.Dispose() }
        if ($command) { $command.Dispose() }
        if ($connection) { $connection.Dispose() }
    }
}

function Install-ProcedureInDatabase {
    param([string]$Path, [string]$Database)
    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) { throw 'The procedure source file is unavailable.' }
    $sql = [IO.File]::ReadAllText($Path)
    $batches = [regex]::Split($sql, '(?mi)^\s*GO\s*$') | Where-Object { $_.Trim().Length -gt 0 }
    $connectionString = "Server=$Server,$Port;Database=$Database;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $connection = [System.Data.SqlClient.SqlConnection]::new($connectionString)
    try {
        $connection.Open()
        foreach ($batch in $batches) {
            $command = $connection.CreateCommand()
            $command.CommandText = $batch
            $command.CommandTimeout = 300
            try { $command.ExecuteNonQuery() | Out-Null }
            finally { $command.Dispose() }
        }
    } finally {
        $connection.Dispose()
    }
}

$results = [System.Collections.ArrayList]::new()
function Add-Result {
    param([string]$Name, [string]$Result, [string]$Detail = '')
    $now = Get-Date
    $duration = [Math]::Max(1, [long](($now - $script:LastCheckAt).TotalMilliseconds))
    $script:LastCheckAt = $now
    $null = $results.Add([PSCustomObject]@{ Test = $Name; Result = $Result; Detail = $Detail; DurationMs = $duration })
    Write-Host "  [$Result] $Name$(if ($Detail) { " ($Detail)" })" -ForegroundColor $(if ($Result -eq 'PASS') { 'Green' } else { 'Red' })
}

$checkName = 'Late parallel worker does not update a statistic twice'
$result = 'FAIL'
$detail = ''
$suffix = [guid]::NewGuid().ToString('N').Substring(0, 8)
$databaseName = 'ParallelWorkerRegression_' + $suffix
$maintenanceName = 'ParallelWorkerHarness_' + $suffix
$databaseCreated = $false
$maintenanceCreated = $false
$duplicateRounds = 0
$duplicateStats = 0
$missingRounds = 0
$duplicateRoundsWithRefillSnapshots = 0
$totalQueueClaimSnapshots = 0
$evidenceDirectory = if ($ResultsPath) { Join-Path (Split-Path -Parent $ResultsPath) 'late-worker-evidence' } else { '' }

try {
    $create = Invoke-Sql -Query "CREATE DATABASE [$maintenanceName];"
    if ($create.ExitCode -ne 0) { throw 'Could not create the isolated maintenance database.' }
    $maintenanceCreated = $true
    $maintenanceSchema = @"
CREATE TABLE dbo.CommandLog (
    ID int IDENTITY(1,1) NOT NULL PRIMARY KEY,
    DatabaseName nvarchar(128) NULL,
    SchemaName nvarchar(128) NULL,
    ObjectName nvarchar(128) NULL,
    ObjectType nvarchar(50) NULL,
    IndexName nvarchar(128) NULL,
    IndexType tinyint NULL,
    StatisticsName nvarchar(128) NULL,
    PartitionNumber int NULL,
    ExtendedInfo xml NULL,
    Command nvarchar(max) NULL,
    CommandType nvarchar(60) NULL,
    StartTime datetime2 NULL,
    EndTime datetime2 NULL,
    ErrorNumber int NULL,
    ErrorMessage nvarchar(max) NULL
);
CREATE INDEX IX_CommandLog_CommandType ON dbo.CommandLog(CommandType) INCLUDE (StartTime,EndTime);
CREATE TABLE dbo.Queue (
    QueueID int NOT NULL IDENTITY(1,1) PRIMARY KEY,
    QueueType nvarchar(50) NOT NULL DEFAULT N'sp_StatUpdate',
    SchemaName sysname NOT NULL DEFAULT N'dbo',
    ObjectName sysname NOT NULL DEFAULT N'sp_StatUpdate',
    Parameters nvarchar(max) NULL,
    ParameterFingerprint int NULL,
    QueueStartTime datetime2(3) NULL,
    SessionID smallint NULL,
    RequestID int NULL,
    RequestStartTime datetime NULL
);
"@
    $setup = Invoke-Sql -Db $maintenanceName -Query $maintenanceSchema
    if ($setup.ExitCode -ne 0) { throw 'Could not create the isolated maintenance schema.' }
    Install-ProcedureInDatabase -Path (Join-Path $repoRoot 'sp_StatUpdate.sql') -Database $maintenanceName

    $create = Invoke-Sql -Query "CREATE DATABASE [$databaseName]; ALTER DATABASE [$databaseName] SET AUTO_UPDATE_STATISTICS OFF;"
    if ($create.ExitCode -ne 0) { throw 'Could not create the isolated regression database.' }
    $databaseCreated = $true

    $schema = @"
CREATE TABLE dbo.Orders(id int NOT NULL PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL, d int NOT NULL, e int NOT NULL);
CREATE TABLE dbo.Customers(id int NOT NULL PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL, d int NOT NULL);
CREATE TABLE dbo.OrderArchive(id int NOT NULL PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL);
;WITH n AS (SELECT TOP (20000) rn=ROW_NUMBER() OVER (ORDER BY (SELECT 1)) FROM sys.all_columns x CROSS JOIN sys.all_columns y)
INSERT dbo.Orders SELECT rn, rn%1000, rn%500, rn%100, rn%250, rn%750 FROM n;
INSERT dbo.Customers SELECT id, a, b, c, d FROM dbo.Orders;
INSERT dbo.OrderArchive SELECT id, a, b, c FROM dbo.Orders;
CREATE INDEX ix_Orders_a ON dbo.Orders(a);
CREATE INDEX ix_Orders_b ON dbo.Orders(b);
CREATE STATISTICS st_Orders_c ON dbo.Orders(c);
CREATE STATISTICS st_Orders_d ON dbo.Orders(d);
CREATE STATISTICS st_Orders_e ON dbo.Orders(e);
CREATE INDEX ix_Customers_a ON dbo.Customers(a);
CREATE INDEX ix_Customers_b ON dbo.Customers(b);
CREATE STATISTICS st_Customers_c ON dbo.Customers(c);
CREATE STATISTICS st_Customers_d ON dbo.Customers(d);
CREATE INDEX ix_OrderArchive_a ON dbo.OrderArchive(a);
CREATE STATISTICS st_OrderArchive_b ON dbo.OrderArchive(b);
CREATE STATISTICS st_OrderArchive_c ON dbo.OrderArchive(c);
UPDATE STATISTICS dbo.Orders WITH FULLSCAN;
UPDATE STATISTICS dbo.Customers WITH FULLSCAN;
UPDATE STATISTICS dbo.OrderArchive WITH FULLSCAN;
"@
    $setup = Invoke-Sql -Db $databaseName -Query $schema
    if ($setup.ExitCode -ne 0) { throw 'Could not create the regression tables and statistics.' }
    $setup = Invoke-Sql -Query "ALTER DATABASE [$databaseName] SET QUERY_STORE = ON; ALTER DATABASE [$databaseName] SET QUERY_STORE (OPERATION_MODE = READ_WRITE, QUERY_CAPTURE_MODE = ALL, INTERVAL_LENGTH_MINUTES = 1, MAX_STORAGE_SIZE_MB = 250);"
    if ($setup.ExitCode -ne 0) { throw 'Could not enable Query Store for the regression database.' }

    for ($i = 1; $i -le 750; $i++) {
        $low = ($i * 37) % 18000
        $high = $low + 500
        $query = "SELECT COUNT_BIG(*) FROM dbo.Orders AS o INNER JOIN dbo.Customers AS c ON c.id=o.id INNER JOIN dbo.OrderArchive AS a ON a.id=o.id WHERE o.a >= $low AND c.b < $high AND a.c >= 0 /* parallel-plan-seed-$i */;"
        $seed = Invoke-Sql -Db $databaseName -Query $query -Timeout 30
        if ($seed.ExitCode -ne 0) { throw "Query Store seed query $i failed." }
    }
    $flush = Invoke-Sql -Db $databaseName -Query 'EXEC sys.sp_query_store_flush_db; WAITFOR DELAY ''00:00:02''; EXEC sys.sp_query_store_flush_db;'
    if ($flush.ExitCode -ne 0) { throw 'Could not flush the regression Query Store plans.' }
    $planCountResult = Invoke-Sql -Db $databaseName -Query 'SELECT plan_count=COUNT_BIG(*) FROM sys.query_store_plan;'
    if ($planCountResult.ExitCode -ne 0) { throw 'Could not verify the regression Query Store plan count.' }
    $planCount = [long]$planCountResult.DataSet.Tables[0].Rows[0]['plan_count']
    if ($planCount -lt 700) { throw "Query Store captured only $planCount of the expected plans." }

    $worker = {
        param($ServerName, $PortNumber, $SqlPassword, $MaintenanceDatabase, $TargetDatabase, $StartAt, $StaggerMs)
        $connection = $null
        try {
            $connectionString = "Server=$ServerName,$PortNumber;Database=$MaintenanceDatabase;User Id=sa;Password=$SqlPassword;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
            $connection = [System.Data.SqlClient.SqlConnection]::new($connectionString)
            $connection.Open()
            $command = $connection.CreateCommand()
            $command.CommandTimeout = 600
            $delay = '00:00:{0:00}.{1:000}' -f [math]::Floor($StaggerMs / 1000), ($StaggerMs % 1000)
            $command.CommandText = @"
DECLARE @start_at datetime = CONVERT(datetime, N'$StartAt', 120);
WAITFOR TIME @start_at;
IF $StaggerMs > 0 WAITFOR DELAY '$delay';
EXEC dbo.sp_StatUpdate
    @Databases = @database_name,
    @StatsInParallel = N'Y',
    @SortOrder = N'QUERY_STORE',
    @QueryStore = N'CPU',
    @QueryStoreTopPlans = 750,
    @QueryStoreMinExecutions = 1,
    @ModificationThreshold = 1,
    @StatisticsSample = 1,
    @Debug = 1;
"@
            $parameter = $command.Parameters.Add('@database_name', [System.Data.SqlDbType]::NVarChar, 4000)
            $parameter.Value = $TargetDatabase
            $command.ExecuteNonQuery() | Out-Null
            return [PSCustomObject]@{ Success = $true; Error = '' }
        } catch {
            return [PSCustomObject]@{ Success = $false; Error = $_.Exception.Message }
        } finally {
            if ($connection) { $connection.Dispose() }
        }
    }

    $expected = @"
WITH expected AS (
    SELECT ObjectName, StatisticsName
    FROM (VALUES
        (N'Orders',N'ix_Orders_a'),(N'Orders',N'ix_Orders_b'),(N'Orders',N'st_Orders_c'),(N'Orders',N'st_Orders_d'),(N'Orders',N'st_Orders_e'),
        (N'Customers',N'ix_Customers_a'),(N'Customers',N'ix_Customers_b'),(N'Customers',N'st_Customers_c'),(N'Customers',N'st_Customers_d'),
        (N'OrderArchive',N'ix_OrderArchive_a'),(N'OrderArchive',N'st_OrderArchive_b'),(N'OrderArchive',N'st_OrderArchive_c')
    ) AS v(ObjectName, StatisticsName)
)
SELECT e.ObjectName, e.StatisticsName, update_count=COUNT(c.ID)
FROM expected AS e
LEFT JOIN dbo.CommandLog AS c
  ON c.ObjectName=e.ObjectName AND c.StatisticsName=e.StatisticsName AND c.ID>@mark_id
 AND c.CommandType=N'UPDATE_STATISTICS' AND c.DatabaseName=N'$databaseName'
GROUP BY e.ObjectName,e.StatisticsName
ORDER BY e.ObjectName,e.StatisticsName;
"@

    for ($round = 1; $round -le 10; $round++) {
        $stale = Invoke-Sql -Db $databaseName -Query @"
UPDATE TOP (10000) dbo.Orders SET a=a+1,b=b+1,c=c+1,d=d+1,e=e+1;
UPDATE TOP (10000) dbo.Customers SET a=a+1,b=b+1,c=c+1,d=d+1;
UPDATE TOP (10000) dbo.OrderArchive SET a=a+1,b=b+1,c=c+1;
"@
        if ($stale.ExitCode -ne 0) { throw "Could not stale the target statistics in round $round." }

        $staleCount = Invoke-Sql -Db $databaseName -Query @"
SELECT stale_stats=COUNT(*)
FROM sys.stats AS s
CROSS APPLY sys.dm_db_stats_properties(s.object_id,s.stats_id) AS p
WHERE p.modification_counter >= 500
  AND ((OBJECT_NAME(s.object_id)=N'Orders' AND s.name IN (N'ix_Orders_a',N'ix_Orders_b',N'st_Orders_c',N'st_Orders_d',N'st_Orders_e'))
    OR (OBJECT_NAME(s.object_id)=N'Customers' AND s.name IN (N'ix_Customers_a',N'ix_Customers_b',N'st_Customers_c',N'st_Customers_d'))
    OR (OBJECT_NAME(s.object_id)=N'OrderArchive' AND s.name IN (N'ix_OrderArchive_a',N'st_OrderArchive_b',N'st_OrderArchive_c')));
"@
        if ($staleCount.ExitCode -ne 0) { throw "Could not verify stale statistics in round $round." }
        if ([int]$staleCount.DataSet.Tables[0].Rows[0]['stale_stats'] -ne 12) {
            throw "Round $round did not make all 12 target statistics stale."
        }

        $markResult = Invoke-Sql -Db $maintenanceName -Query 'SELECT max_id=ISNULL(MAX(ID),0) FROM dbo.CommandLog;'
        if ($markResult.ExitCode -ne 0) { throw "Could not mark CommandLog for round $round." }
        $mark = [long]$markResult.DataSet.Tables[0].Rows[0]['max_id']
        $startAtResult = Invoke-Sql -Db $maintenanceName -Query 'SELECT start_at=DATEADD(SECOND,60,GETDATE());'
        if ($startAtResult.ExitCode -ne 0) { throw "Could not schedule the parallel workers in round $round." }
        $startAt = ([datetime]$startAtResult.DataSet.Tables[0].Rows[0]['start_at']).ToString('yyyy-MM-dd HH:mm:ss', [Globalization.CultureInfo]::InvariantCulture)
        $priorQueue = Invoke-Sql -Db $maintenanceName -Query "SELECT TOP (1) QueueID,QueueStartTime FROM dbo.Queue WHERE Parameters LIKE N'%$databaseName%' ORDER BY QueueID DESC;"
        if ($priorQueue.ExitCode -ne 0) { throw "Could not inspect the prior queue row in round $round." }
        $lastQueueKey = ''
        if ($priorQueue.DataSet.Tables.Count -gt 0 -and $priorQueue.DataSet.Tables[0].Rows.Count -gt 0) {
            $priorRow = $priorQueue.DataSet.Tables[0].Rows[0]
            $lastQueueKey = '{0}|{1}' -f $priorRow['QueueID'], ([datetime]$priorRow['QueueStartTime']).ToString('o')
        }
        $roundSnapshots = 0
        $jobs = @()
        try {
            foreach ($stagger in @(0, 750, 1500)) {
                $jobs += Start-ThreadJob -ScriptBlock $worker -ArgumentList @($Server, $Port, $Password, $maintenanceName, $databaseName, $startAt, $stagger)
            }
            $deadline = (Get-Date).AddSeconds(180)
            while (@($jobs | Where-Object { $_.State -in @('Running','NotStarted') }).Count -gt 0) {
                if ((Get-Date) -ge $deadline) {
                    Stop-Job -Job $jobs -ErrorAction SilentlyContinue
                    throw "A parallel worker timed out in round $round."
                }
                $queue = Invoke-Sql -Db $maintenanceName -Query "SELECT TOP (1) QueueID,QueueStartTime,SessionID,RequestID,RequestStartTime FROM dbo.Queue WHERE Parameters LIKE N'%$databaseName%' ORDER BY QueueID DESC;"
                if ($queue.ExitCode -ne 0) { throw "Could not monitor queue claims in round $round." }
                if ($queue.DataSet.Tables.Count -gt 0 -and $queue.DataSet.Tables[0].Rows.Count -gt 0) {
                    $queueRow = $queue.DataSet.Tables[0].Rows[0]
                    if ($queueRow['QueueStartTime'] -ne [DBNull]::Value) {
                        $queueKey = '{0}|{1}' -f $queueRow['QueueID'], ([datetime]$queueRow['QueueStartTime']).ToString('o')
                        if ($queueKey -cne $lastQueueKey) {
                            $lastQueueKey = $queueKey
                            $roundSnapshots++
                            if ($evidenceDirectory) {
                                [void][IO.Directory]::CreateDirectory($evidenceDirectory)
                                $stats = Invoke-Sql -Db $maintenanceName -Query "SELECT QueueID,DatabaseName,SchemaName,ObjectName,TableStartTime,TableEndTime,SessionID,RequestID,StatsCount,StatsUpdated FROM dbo.QueueStatistic WHERE QueueID=$($queueRow['QueueID']) ORDER BY ObjectName;"
                                if ($stats.ExitCode -ne 0) { throw "Could not capture queue statistics in round $round." }
                                $snapshot = [ordered]@{
                                    round = $round
                                    captured_at = (Get-Date).ToString('o')
                                    queue = [ordered]@{
                                        QueueID = [int]$queueRow['QueueID']
                                        QueueStartTime = ([datetime]$queueRow['QueueStartTime']).ToString('o')
                                        SessionID = $queueRow['SessionID']
                                        RequestID = $queueRow['RequestID']
                                        RequestStartTime = $queueRow['RequestStartTime']
                                    }
                                    statistics = @(
                                        foreach ($statRow in $stats.DataSet.Tables[0].Rows) {
                                            [ordered]@{
                                                DatabaseName = [string]$statRow['DatabaseName']
                                                SchemaName = [string]$statRow['SchemaName']
                                                ObjectName = [string]$statRow['ObjectName']
                                                TableStartTime = $statRow['TableStartTime']
                                                TableEndTime = $statRow['TableEndTime']
                                                SessionID = $statRow['SessionID']
                                                RequestID = $statRow['RequestID']
                                                StatsCount = $statRow['StatsCount']
                                                StatsUpdated = $statRow['StatsUpdated']
                                            }
                                        }
                                    )
                                }
                                $snapshot | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $evidenceDirectory "round-$round-queue-claim-$roundSnapshots.json") -Encoding utf8
                            }
                        }
                    }
                }
                Start-Sleep -Milliseconds 50
            }
            $workerResults = @(Receive-Job -Job $jobs)
        } finally {
            Remove-Job -Job $jobs -Force -ErrorAction SilentlyContinue
        }
        if ($workerResults.Count -ne 3 -or @($workerResults | Where-Object { -not $_.Success }).Count -gt 0) {
            $workerErrors = @($workerResults | Where-Object { -not $_.Success } | ForEach-Object Error)
            throw "A parallel worker failed in round ${round}: $($workerErrors -join ' | ')"
        }

        $countQuery = $expected.Replace('@mark_id', [string]$mark)
        $countResult = Invoke-Sql -Db $maintenanceName -Query $countQuery
        if ($countResult.ExitCode -ne 0) { throw "Could not count statistic updates in round $round." }
        $counts = @($countResult.DataSet.Tables[0].Rows)
        if ($counts.Count -ne 12) { throw "Round $round found $($counts.Count) of 12 expected statistics." }
        $duplicates = @($counts | Where-Object { [int]$_.update_count -gt 1 })
        $missing = @($counts | Where-Object { [int]$_.update_count -eq 0 })
        if ($duplicates.Count -gt 0) {
            $duplicateRounds++
            $duplicateStats += $duplicates.Count
            if ($roundSnapshots -ge 2) { $duplicateRoundsWithRefillSnapshots++ }
        }
        $totalQueueClaimSnapshots += $roundSnapshots
        if ($missing.Count -gt 0) { $missingRounds++ }
    }

    if ($duplicateRounds -eq 0 -and $missingRounds -eq 0) {
        $result = 'PASS'
        $detail = "10 rounds; $planCount Query Store plans; each of 12 statistics updated once per round"
    } else {
        $detail = "$duplicateRounds/10 rounds duplicated statistics ($duplicateStats repeated statistic groups); $missingRounds rounds missed expected updates; $duplicateRoundsWithRefillSnapshots duplicate rounds had two or more live queue-claim snapshots"
        if ($evidenceDirectory) { $detail += "; $totalQueueClaimSnapshots queue-claim snapshots saved" }
    }
} catch {
    $detail = $_.Exception.Message.Replace($Password, '***')
} finally {
    if ($databaseCreated) {
        $drop = Invoke-Sql -Query "ALTER DATABASE [$databaseName] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$databaseName];"
        if ($drop.ExitCode -ne 0) {
            $result = 'FAIL'
            if ($detail) { $detail += '; ' }
            $detail += 'The isolated regression database could not be removed cleanly.'
        }
    }
    if ($maintenanceCreated) {
        $drop = Invoke-Sql -Query "ALTER DATABASE [$maintenanceName] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$maintenanceName];"
        if ($drop.ExitCode -ne 0) {
            $result = 'FAIL'
            if ($detail) { $detail += '; ' }
            $detail += 'The isolated maintenance database could not be removed cleanly.'
        }
    }
}

Add-Result -Name $checkName -Result $result -Detail $detail
if ($ResultsPath) {
    $alive = Invoke-Sql -Query 'SELECT CONVERT(nvarchar(64), SERVERPROPERTY(N''ProductVersion'')) AS ProductVersion;'
    $serverAliveAtEnd = $alive.ExitCode -eq 0
    $sqlBuild = if ($serverAliveAtEnd -and $alive.DataSet.Tables.Count -gt 0) { [string]$alive.DataSet.Tables[0].Rows[0]['ProductVersion'] } else { 'unavailable' }
    $checks = @($results | ForEach-Object {
        $check = [ordered]@{ check = $_.Test; result = $_.Result; duration_ms = [long]$_.DurationMs }
        if ($_.Result -ne 'PASS') { $check.reason = [string]$_.Detail }
        $check
    })
    Import-Module (Join-Path $PSScriptRoot 'ReleaseResults.psm1') -Force
    $endedAt = Get-Date
    $durationMs = [Math]::Max(1, [long](($endedAt - $script:RunStartedAt).TotalMilliseconds))
    [void](Write-ReleaseRunList -Path $ResultsPath -Commit $commit -SqlVersion $Version -SqlBuild $sqlBuild `
        -ServerAliveAtEnd $serverAliveAtEnd -Suite 'LateParallelWorker' -ExpectedCount 1 -Checks $checks `
        -StartedAt $script:RunStartedAt -EndedAt $endedAt -DurationMs $durationMs)
}

if ($result -ne 'PASS') { exit 1 }
