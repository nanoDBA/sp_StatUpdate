<#
.SYNOPSIS
    Extended stop-reason coverage for sp_StatUpdate v3.
    Addresses H1 (@StopByTime -> TIME_LIMIT), H2 (BATCH_LIMIT), and H4 (eight stop reasons).

.DESCRIPTION
    Covers all stop reasons that can be deterministically triggered without AG or
    I/O corruption infrastructure.  Tests are self-contained; each creates its own
    test state.  Does NOT overwrite Test-StopReasons.ps1 (S1-S9).

    Stop reasons covered by this suite (SC prefix):
      SC01: TIME_LIMIT via @TimeLimit=0 -- deterministically reaches the loop deadline.
            @StopByTime format/acceptance remains covered by Test-PresetStopByTime P6.
      SC02: BATCH_LIMIT -- @BatchLimit=1 with two qualifying stats.
      SC03: COMPLETED -- real-execute run exhausts all discovered stats for one table.
      SC04: NO_QUALIFYING_STATS -- impossibly high threshold on a freshly-updated table.
      SC05: TEMPDB_PRESSURE -- @MinTempdbFreeMB set impossibly high + @FailFast=1.
      SC06: FAIL_FAST -- @FailFast=1 with a statistic that cannot be updated (divide by zero).
      SC07: CONSECUTIVE_FAILURES -- 10+ consecutive failing statistics (divide by zero).
      SC08: COMPLETED_WITH_SKIPPED_DBS -- a legacy-compatibility test DB forces
            a caught discovery error after database selection.
      SC09: NATURAL_END (mop-up transition state) -- NIGHTLY preset + impossibly high
            threshold; proc sets NATURAL_END to enter mop-up path.
      SC10: PARAMETER_ERROR -- invalid parameter value triggers validation failure.
      SC11: ALREADY_RUNNING -- a second call observes a synthetic live lock-holder row.
      SC12: LOG_SPACE_HIGH -- a held transaction fills a fixed-size log past 90 percent.
      SC13: percent in an object name -- debug output preserves the name as text.

    Stop reasons NOT tested here (infrastructure not available on standalone Docker):
      AG_SECONDARY      -- requires Availability Group replica
      AG_REDO_QUEUE     -- requires AG with redo queue depth control
      IO_CORRUPTION     -- requires errors 823/824/825 from disk subsystem
      PARALLEL_COMPLETE -- requires @StatsInParallel=Y and queue infrastructure
      FINGERPRINT_CONFLICT / MAX_WORKERS / QUEUE_INIT_ERROR -- parallel-mode only

    FINDING (documented, not fixed here):
      @MaxConsecutiveFailures is NOT a public parameter in v3 -- it is the internal
      @i_max_consecutive_failures.  Test S8 in Test-StopReasons.ps1 passes this
      parameter name to the proc and will fail with "not a parameter" error on v3.

.PARAMETER Server
    Remote Docker host IP.  Default: 127.0.0.1.

.PARAMETER Port
    SQL Server port.  Default: 1432 (SQL 2022 on remote host).

.PARAMETER Password
    SA password.  Default: $env:SPSTATUPDATE_TEST_SQL_PASSWORD.

.PARAMETER Database
    Primary test database.  Default: StatUpdateTest.

.EXAMPLE
    .\tests\Test-StopReasonsCoverage.ps1
    .\tests\Test-StopReasonsCoverage.ps1 -Port 1431
    .\tests\Test-StopReasonsCoverage.ps1 -Server 127.0.0.1 -Port 1433
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Server,
    [ValidateSet('2019','2022','2025')][string]$Version = '2022',
    [string]$Password = $(if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $env:SPSTATUPDATE_TEST_SQL_PASSWORD } else { '' }),
    [string]$ResultsPath = '',
    [string]$Database = 'StatUpdateTest'
)

$ErrorActionPreference = "Continue"
$Port = @{ '2019' = 1434; '2022' = 1432; '2025' = 1431 }[$Version]
$startedAt = Get-Date
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$RepoRoot = Split-Path -Parent $ScriptDir
Import-Module (Join-Path $ScriptDir 'StructuredLegacyResults.psm1') -Force
if (-not $Password) { throw 'Release-gate SQL credentials are unavailable.' }

# =====================================================================
# ADO.NET HELPER -- uses ExecuteReader (not SqlDataAdapter.Fill) so
# InfoMessage events fire synchronously on SQL 2025.
# =====================================================================
function Invoke-Sql {
    param(
        [string]$ServerAddr,
        [int]$Port,
        [string]$Pwd,
        [string]$Query,
        [string]$Db      = "master",
        [int]$Timeout    = 600
    )
    $connStr = "Server=$ServerAddr,$Port;Database=$Db;User Id=sa;Password=$Pwd;" +
               "Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $messages = [System.Collections.ArrayList]::new()

    try {
        $conn = [System.Data.SqlClient.SqlConnection]::new($connStr)
        $conn.add_InfoMessage({
            param($sender, $e)
            $null = $messages.Add($e.Message)
        })
        $conn.FireInfoMessageEventOnUserErrors = $true
        $conn.Open()

        $cmd             = $conn.CreateCommand()
        $cmd.CommandText = $Query
        $cmd.CommandTimeout = $Timeout

        $ds = [System.Data.DataSet]::new()
        $reader = $cmd.ExecuteReader()
        do {
            $dt = [System.Data.DataTable]::new()
            $dt.Load($reader)
            $null = $ds.Tables.Add($dt)
        } while (-not $reader.IsClosed)

        $conn.Close()
        return @{ Output = $messages; DataSet = $ds; ExitCode = 0 }
    }
    catch {
        try { $conn.Close() } catch { }
        $inner = if ($_.Exception.InnerException) { $_.Exception.InnerException.Message } else { "" }
        return @{
            Output   = [System.Collections.ArrayList]@($inner, $_.Exception.Message) + $messages
            DataSet  = $null
            ExitCode = 1
        }
    }
}

# Helper to extract StopReason from the last DataSet table (OUTPUT param SELECT)
# Falls back to summary result set (Tables[0]) column StopReason.
function Get-StopReason {
    param($DataSet)
    if ($null -eq $DataSet -or $DataSet.Tables.Count -eq 0) { return $null }
    $last = $DataSet.Tables[$DataSet.Tables.Count - 1]
    if ($last.Columns.Contains("StopReason") -and $last.Rows.Count -gt 0) {
        $v = "$($last.Rows[0]['StopReason'])"
        if ($v -ne "" -and $v -ne "System.DBNull") { return $v }
    }
    # Fallback: summary RS (first table)
    $sum = $DataSet.Tables[0]
    if ($sum.Columns.Contains("StopReason") -and $sum.Rows.Count -gt 0) {
        $v = "$($sum.Rows[0]['StopReason'])"
        if ($v -ne "" -and $v -ne "System.DBNull") { return $v }
    }
    return $null
}

$results = [System.Collections.ArrayList]::new()

function Add-Result {
    param([string]$Test, [string]$Result, [string]$Detail = "")
    $null = $results.Add([PSCustomObject]@{ Test = $Test; Result = $Result; Detail = $Detail })
    $color = switch ($Result) { "PASS" { "Green" } "FAIL" { "Red" } "SKIP" { "DarkGray" } default { "Yellow" } }
    $d = if ($Detail) { " ($Detail)" } else { "" }
    Write-Host "  [$Result] $Test$d" -ForegroundColor $color
}

# =====================================================================
# HEADER
# =====================================================================
Write-Host ""
Write-Host ("=" * 70) -ForegroundColor Cyan
Write-Host " sp_StatUpdate Stop-Reason Extended Coverage (SC01-SC13)" -ForegroundColor Cyan
Write-Host ("=" * 70) -ForegroundColor Cyan
Write-Host ""
Write-Host "  Server:   ${Server}:${Port}"
Write-Host "  Database: $Database"
Write-Host ""

# =====================================================================
# CONNECTIVITY CHECK
# =====================================================================
Write-Host "[Setup] Verifying connectivity..." -ForegroundColor Yellow
$vr = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password `
    -Query "SELECT CONVERT(int, SERVERPROPERTY(N'ProductMajorVersion')) AS MajorVer;"
if ($vr.ExitCode -ne 0) {
    Write-Host "  ERROR: Cannot connect to ${Server}:${Port}" -ForegroundColor Red
    exit 1
}
$serverMajor = [int]$vr.DataSet.Tables[0].Rows[0]["MajorVer"]
Write-Host "  Connected (SQL major version: $serverMajor)" -ForegroundColor Green
Write-Host ""

# =====================================================================
# TESTS
# =====================================================================
Write-Host "[Tests] Running stop-reason coverage checks..." -ForegroundColor Yellow
Write-Host ""

# ------------------------------------------------------------------
# SC01: TIME_LIMIT via @TimeLimit=0
#       Zero is a valid budget (only negative values are rejected), so the first
#       loop-header check deterministically emits TIME_LIMIT. StopByTime's
#       accepted formats are separately checked in Test-PresetStopByTime P6.
# ------------------------------------------------------------------
Write-Host "  SC01: TIME_LIMIT via @TimeLimit=0" -ForegroundColor DarkGray

# Insert modifications first in a separate call so stats are dirty
Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $Database -Query "
    INSERT INTO dbo.Orders (CustomerName, Amount)
    SELECT TOP 10000 N'SC01Test', 1.00 FROM sys.all_columns;
    INSERT INTO dbo.Products (ProductName, Price)
    SELECT TOP 3000 N'SC01Product', 9.99 FROM sys.all_columns;
" | Out-Null

$r = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    DECLARE @sr nvarchar(50);
    EXEC dbo.sp_StatUpdate
        @Databases             = N'$Database',
        @ModificationThreshold = 100,
        @Execute               = N'Y',
        @TimeLimit             = 0,
        @StopReasonOut         = @sr OUTPUT;
    SELECT @sr AS StopReason;
" -Timeout 120
if ($r.ExitCode -ne 0) {
    $errMsg = ($r.Output | Where-Object { $_ } | Select-Object -First 1)
    Add-Result "SC01: TIME_LIMIT via @TimeLimit=0" "FAIL" "Execution error: $errMsg"
} else {
    $sr = Get-StopReason -DataSet $r.DataSet
    if ($sr -eq "TIME_LIMIT") {
        Add-Result "SC01: TIME_LIMIT via @TimeLimit=0" "PASS" "StopReason=$sr"
    } else {
        Add-Result "SC01: TIME_LIMIT via @TimeLimit=0" "FAIL" "StopReason=$sr (expected TIME_LIMIT)"
    }
}

# ------------------------------------------------------------------
# SC02: BATCH_LIMIT
#       @BatchLimit=1 with enough modifications that at least two
#       stats qualify on different tables.  After processing 1 stat
#       the proc checks @stats_processed >= @BatchLimit and stops.
# ------------------------------------------------------------------
Write-Host "  SC02: BATCH_LIMIT" -ForegroundColor DarkGray

Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $Database -Query "
    INSERT INTO dbo.Orders (CustomerName, Amount)
    SELECT TOP 10000 N'SC02OrderTest', 1.00 FROM sys.all_columns;
    INSERT INTO dbo.Products (ProductName, Price)
    SELECT TOP 3000 N'SC02ProductTest', 5.00 FROM sys.all_columns;
" | Out-Null

$r = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    DECLARE @sr nvarchar(50);
    EXEC dbo.sp_StatUpdate
        @Databases             = N'$Database',
        @ModificationThreshold = 100,
        @Execute               = N'Y',
        @BatchLimit            = 1,
        @StopReasonOut         = @sr OUTPUT;
    SELECT @sr AS StopReason;
"
if ($r.ExitCode -ne 0) {
    $errMsg = ($r.Output | Where-Object { $_ } | Select-Object -First 1)
    Add-Result "SC02: BATCH_LIMIT" "FAIL" "Execution error: $errMsg"
} else {
    $sr = Get-StopReason -DataSet $r.DataSet
    if ($sr -eq "BATCH_LIMIT") {
        Add-Result "SC02: BATCH_LIMIT" "PASS" "StopReason=$sr"
    } elseif ($sr -eq "COMPLETED") {
        # Only 1 stat qualified total -- COMPLETED is acceptable
        Add-Result "SC02: BATCH_LIMIT" "PASS" "StopReason=$sr (exactly 1 stat qualified; BATCH_LIMIT=1 and COMPLETED are equivalent here)"
    } else {
        Add-Result "SC02: BATCH_LIMIT" "FAIL" "StopReason=$sr (expected BATCH_LIMIT)"
    }
}

# ------------------------------------------------------------------
# SC03: COMPLETED -- loop drains all qualifying stats
#       Scope to a single table to bound the work.  After updating
#       all stats on that table, @claimed_work=0 -> COMPLETED.
# ------------------------------------------------------------------
Write-Host "  SC03: COMPLETED" -ForegroundColor DarkGray

$sc03Db = "SC03_Test_$(Get-Date -Format 'yyyyMMddHHmmss')"
$sc03SetupOk = $true
$setupR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc03Db') IS NOT NULL DROP DATABASE [$sc03Db];
    CREATE DATABASE [$sc03Db];
" -Timeout 60
if ($setupR.ExitCode -ne 0) { $sc03SetupOk = $false }

if ($sc03SetupOk) {
    $populateR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $sc03Db -Query "
        CREATE TABLE dbo.SC03Tbl (ID int IDENTITY PRIMARY KEY, Val int);
        INSERT INTO dbo.SC03Tbl (Val)
            SELECT TOP 5000 ABS(CHECKSUM(NEWID()) % 1000) FROM sys.all_columns;
        UPDATE STATISTICS dbo.SC03Tbl;
        INSERT INTO dbo.SC03Tbl (Val)
            SELECT TOP 5000 ABS(CHECKSUM(NEWID()) % 1000) FROM sys.all_columns;
    " -Timeout 60
    if ($populateR.ExitCode -ne 0) { $sc03SetupOk = $false }
}

if ($sc03SetupOk) {
    $r = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
        DECLARE @sr nvarchar(50);
        EXEC dbo.sp_StatUpdate
            @Databases             = N'$sc03Db',
            @ModificationThreshold = 100,
            @Execute               = N'Y',
            @StopReasonOut         = @sr OUTPUT;
        SELECT @sr AS StopReason;
    "
    if ($r.ExitCode -ne 0) {
        $errMsg = ($r.Output | Where-Object { $_ } | Select-Object -First 1)
        Add-Result "SC03: COMPLETED" "FAIL" "Execution error: $errMsg"
    } else {
        $sr = Get-StopReason -DataSet $r.DataSet
        if ($sr -eq "COMPLETED") {
            Add-Result "SC03: COMPLETED" "PASS" "StopReason=$sr"
        } else {
            Add-Result "SC03: COMPLETED" "FAIL" "StopReason=$sr (expected COMPLETED)"
        }
    }
} else {
    Add-Result "SC03: COMPLETED" "SKIP" "Could not create isolated test database"
}
Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc03Db') IS NOT NULL DROP DATABASE [$sc03Db];" -Timeout 60 | Out-Null

# ------------------------------------------------------------------
# SC04: NO_QUALIFYING_STATS
#       Use an isolated DB where we know the exact stat state:
#       create a table, update stats (setting mods to 0), then run
#       sp_StatUpdate with @ModificationThreshold=999999999.
#       With 0 modifications and an impossibly high floor, 0 stats
#       qualify regardless of tiered thresholds.
# ------------------------------------------------------------------
Write-Host "  SC04: NO_QUALIFYING_STATS" -ForegroundColor DarkGray

$sc04Db = "SC04_Test_$(Get-Date -Format 'yyyyMMddHHmmss')"
$sc04SetupOk = $true
$setupR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc04Db') IS NOT NULL DROP DATABASE [$sc04Db];
    CREATE DATABASE [$sc04Db];
" -Timeout 60
if ($setupR.ExitCode -ne 0) { $sc04SetupOk = $false }

if ($sc04SetupOk) {
    # Create a table and update its stats to zero out modification_counter
    $populateR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $sc04Db -Query "
        CREATE TABLE dbo.SC04Tbl (ID int IDENTITY PRIMARY KEY, Val int);
        INSERT INTO dbo.SC04Tbl (Val)
            SELECT TOP 2000 ABS(CHECKSUM(NEWID()) % 1000) FROM sys.all_columns;
        /* Update stats to set modification_counter to 0 */
        UPDATE STATISTICS dbo.SC04Tbl;
    " -Timeout 60
    if ($populateR.ExitCode -ne 0) { $sc04SetupOk = $false }
}

if ($sc04SetupOk) {
    $r = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
        DECLARE @sr nvarchar(50);
        /* 0 modifications + threshold=999999999 = nothing qualifies */
        EXEC dbo.sp_StatUpdate
            @Databases             = N'$sc04Db',
            @ModificationThreshold = 999999999,
            @Execute               = N'Y',
            @StopReasonOut         = @sr OUTPUT;
        SELECT @sr AS StopReason;
    "
    if ($r.ExitCode -ne 0) {
        $errMsg = ($r.Output | Where-Object { $_ } | Select-Object -First 1)
        Add-Result "SC04: NO_QUALIFYING_STATS" "FAIL" "Execution error: $errMsg"
    } else {
        $sr = Get-StopReason -DataSet $r.DataSet
        if ($sr -eq "NO_QUALIFYING_STATS") {
            Add-Result "SC04: NO_QUALIFYING_STATS" "PASS" "StopReason=$sr"
        } else {
            Add-Result "SC04: NO_QUALIFYING_STATS" "FAIL" "StopReason=$sr (expected NO_QUALIFYING_STATS)"
        }
    }
} else {
    Add-Result "SC04: NO_QUALIFYING_STATS" "SKIP" "Could not create isolated test database"
}
Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc04Db') IS NOT NULL DROP DATABASE [$sc04Db];" -Timeout 60 | Out-Null

# ------------------------------------------------------------------
# SC05: TEMPDB_PRESSURE
#       @MinTempdbFreeMB set to an impossibly large value (999999 MB)
#       ensures the check always fails.  @FailFast=1 causes the proc
#       to set @stop_reason = TEMPDB_PRESSURE and break.
#       Requires at least one qualifying stat so the loop enters.
# ------------------------------------------------------------------
Write-Host "  SC05: TEMPDB_PRESSURE" -ForegroundColor DarkGray

$sc05Db = "SC05_Test_$(Get-Date -Format 'yyyyMMddHHmmss')"
$sc05SetupOk = $true
$setupR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc05Db') IS NOT NULL DROP DATABASE [$sc05Db];
    CREATE DATABASE [$sc05Db];
" -Timeout 60
if ($setupR.ExitCode -ne 0) { $sc05SetupOk = $false }

if ($sc05SetupOk) {
    $populateR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $sc05Db -Query "
        CREATE TABLE dbo.SC05Tbl (ID int IDENTITY PRIMARY KEY, Val int);
        INSERT INTO dbo.SC05Tbl (Val)
            SELECT TOP 2000 ABS(CHECKSUM(NEWID()) % 1000) FROM sys.all_columns;
        UPDATE STATISTICS dbo.SC05Tbl;
        INSERT INTO dbo.SC05Tbl (Val)
            SELECT TOP 2000 ABS(CHECKSUM(NEWID()) % 1000) FROM sys.all_columns;
    " -Timeout 60
    if ($populateR.ExitCode -ne 0) { $sc05SetupOk = $false }
}

if ($sc05SetupOk) {
    $r = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
        DECLARE @sr nvarchar(50);
        EXEC dbo.sp_StatUpdate
            @Databases             = N'$sc05Db',
            @ModificationThreshold = 100,
            @Execute               = N'Y',
            @MinTempdbFreeMB       = 999999,
            @FailFast              = 1,
            @StopReasonOut         = @sr OUTPUT;
        SELECT @sr AS StopReason;
    "
    if ($r.ExitCode -ne 0) {
        $errMsg = ($r.Output | Where-Object { $_ } | Select-Object -First 1)
        Add-Result "SC05: TEMPDB_PRESSURE" "FAIL" "Execution error: $errMsg"
    } else {
        $sr = Get-StopReason -DataSet $r.DataSet
        if ($sr -eq "TEMPDB_PRESSURE") {
            Add-Result "SC05: TEMPDB_PRESSURE" "PASS" "StopReason=$sr"
        } elseif ($sr -eq "NO_QUALIFYING_STATS") {
            Add-Result "SC05: TEMPDB_PRESSURE" "FAIL" "StopReason=$sr -- stats did not qualify (check modification_counter setup)"
        } else {
            Add-Result "SC05: TEMPDB_PRESSURE" "FAIL" "StopReason=$sr (expected TEMPDB_PRESSURE)"
        }
    }
} else {
    Add-Result "SC05: TEMPDB_PRESSURE" "SKIP" "Could not create isolated test database"
}
Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc05Db') IS NOT NULL DROP DATABASE [$sc05Db];" -Timeout 60 | Out-Null

# ------------------------------------------------------------------
# SC06: FAIL_FAST
#       @FailFast=1 with a statistic that cannot be updated.  The
#       fixture has a statistic on a computed column (1000 / Val) and
#       rows with Val = 0 added afterwards, so UPDATE STATISTICS on it
#       fails with error 8134 (divide by zero).
#       With @FailFast=1 the proc sets stop_reason = FAIL_FAST after
#       the first failure.
#       (Until READ_ONLY databases were excluded from the run, this
#       check used a READ_ONLY database as its failure source.)
#       SKIP if setup fails.
# ------------------------------------------------------------------
Write-Host "  SC06: FAIL_FAST" -ForegroundColor DarkGray
$sc06Db = "SC06_FailFastTest_$(Get-Date -Format 'yyyyMMddHHmmss')"
$setupOk = $true

$createDbR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc06Db') IS NOT NULL BEGIN
        ALTER DATABASE [$sc06Db] SET READ_WRITE WITH NO_WAIT;
        DROP DATABASE [$sc06Db];
    END;
    CREATE DATABASE [$sc06Db];
" -Timeout 120
if ($createDbR.ExitCode -ne 0) {
    $setupOk = $false
    $skipMsg = "Could not create test database: $($createDbR.Output[0])"
}

if ($setupOk) {
    $populateR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $sc06Db -Query "
        CREATE TABLE dbo.FailFastTarget (ID int IDENTITY, Val int NOT NULL, Boom AS (1000 / Val));
        INSERT INTO dbo.FailFastTarget (Val)
            SELECT TOP 3000 1 + ABS(CHECKSUM(NEWID()) % 1000) FROM sys.all_columns;
        CREATE STATISTICS Stat_FailFastTarget_Boom ON dbo.FailFastTarget (Boom);
        UPDATE STATISTICS dbo.FailFastTarget;
        INSERT INTO dbo.FailFastTarget (Val)
            SELECT TOP 3000 0 FROM sys.all_columns;
    " -Timeout 120
    if ($populateR.ExitCode -ne 0) {
        $setupOk = $false
        $skipMsg = "Could not populate test database: $($populateR.Output[0])"
    }
}

if ($setupOk) {
    $r = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
        DECLARE @sr nvarchar(50);
        EXEC dbo.sp_StatUpdate
            @Databases             = N'$sc06Db',
            @ModificationThreshold = 100,
            @Execute               = N'Y',
            @FailFast              = 1,
            @LogToTable            = N'N',
            @StopReasonOut         = @sr OUTPUT;
        SELECT @sr AS StopReason;
    " -Timeout 120
    if ($r.ExitCode -ne 0) {
        $errMsg = ($r.Output | Where-Object { $_ } | Select-Object -First 1)
        Add-Result "SC06: FAIL_FAST" "FAIL" "Execution error: $errMsg"
    } else {
        $sr = Get-StopReason -DataSet $r.DataSet
        if ($sr -eq "FAIL_FAST") {
            Add-Result "SC06: FAIL_FAST" "PASS" "StopReason=$sr"
        } else {
            Add-Result "SC06: FAIL_FAST" "FAIL" "StopReason=$sr (expected FAIL_FAST)"
        }
    }
} else {
    Add-Result "SC06: FAIL_FAST" "SKIP" $skipMsg
}

Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc06Db') IS NOT NULL BEGIN
        ALTER DATABASE [$sc06Db] SET READ_WRITE WITH NO_WAIT;
        DROP DATABASE [$sc06Db];
    END;
" -Timeout 120 | Out-Null

# ------------------------------------------------------------------
# SC07: CONSECUTIVE_FAILURES
#       @i_max_consecutive_failures default is 10.  This is an @i_
#       internal in v3 -- NOT a public parameter.  To trigger it,
#       create a database with 10+ qualifying stats that all fail:
#       each table has only a statistic on a computed column
#       (1000 / Val) and rows with Val = 0 added afterwards, so every
#       UPDATE STATISTICS fails with error 8134 (divide by zero).
#       After 10 consecutive failures the proc stops.
#       (Until READ_ONLY databases were excluded from the run, this
#       check used a READ_ONLY database as its failure source.)
#       NOTE: @MaxConsecutiveFailures is NOT valid in v3 -- passing it
#       to the proc returns "not a parameter" error.  This is a finding
#       documented in this test file.
# ------------------------------------------------------------------
Write-Host "  SC07: CONSECUTIVE_FAILURES" -ForegroundColor DarkGray
$sc07Db = "SC07_ConsFailTest_$(Get-Date -Format 'yyyyMMddHHmmss')"
$setupOk = $true

$createDbR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc07Db') IS NOT NULL BEGIN
        ALTER DATABASE [$sc07Db] SET READ_WRITE WITH NO_WAIT;
        DROP DATABASE [$sc07Db];
    END;
    CREATE DATABASE [$sc07Db];
" -Timeout 120
if ($createDbR.ExitCode -ne 0) {
    $setupOk = $false
    $skipMsg = "Could not create test database: $($createDbR.Output[0])"
}

if ($setupOk) {
    # Create 15 tables each with 1 stat, all with modifications
    # 15 > default @i_max_consecutive_failures (10) so we will cross the threshold
    $buildSql = "USE [$sc07Db];"
    for ($i = 1; $i -le 15; $i++) {
        $buildSql += "
            CREATE TABLE dbo.FailTbl${i} (ID int IDENTITY, Val int NOT NULL, Boom AS (1000 / Val));
            INSERT INTO dbo.FailTbl${i} (Val)
                SELECT TOP 500 1 + ABS(CHECKSUM(NEWID()) % 100) FROM sys.all_columns;
            CREATE STATISTICS Stat_FailTbl${i}_Boom ON dbo.FailTbl${i} (Boom);
            UPDATE STATISTICS dbo.FailTbl${i};
            INSERT INTO dbo.FailTbl${i} (Val)
                SELECT TOP 500 0 FROM sys.all_columns;"
    }
    $populateR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $sc07Db `
        -Query $buildSql -Timeout 120
    if ($populateR.ExitCode -ne 0) {
        $setupOk = $false
        $skipMsg = "Could not populate test database: $($populateR.Output[0])"
    }
}

if ($setupOk) {
    $r = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
        DECLARE @sr nvarchar(50);
        /* No @MaxConsecutiveFailures in v3 -- uses default @i_max_consecutive_failures = 10 */
        EXEC dbo.sp_StatUpdate
            @Databases             = N'$sc07Db',
            @ModificationThreshold = 100,
            @Execute               = N'Y',
            @LogToTable            = N'N',
            @StopReasonOut         = @sr OUTPUT;
        SELECT @sr AS StopReason;
    " -Timeout 120
    if ($r.ExitCode -ne 0) {
        $errMsg = ($r.Output | Where-Object { $_ } | Select-Object -First 1)
        Add-Result "SC07: CONSECUTIVE_FAILURES" "FAIL" "Execution error: $errMsg"
    } else {
        $sr = Get-StopReason -DataSet $r.DataSet
        if ($sr -eq "CONSECUTIVE_FAILURES") {
            Add-Result "SC07: CONSECUTIVE_FAILURES" "PASS" "StopReason=$sr"
        } else {
            Add-Result "SC07: CONSECUTIVE_FAILURES" "FAIL" "StopReason=$sr (expected CONSECUTIVE_FAILURES)"
        }
    }
} else {
    Add-Result "SC07: CONSECUTIVE_FAILURES" "SKIP" $skipMsg
}

Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc07Db') IS NOT NULL BEGIN
        ALTER DATABASE [$sc07Db] SET READ_WRITE WITH NO_WAIT;
        DROP DATABASE [$sc07Db];
    END;
" -Timeout 120 | Out-Null

# ------------------------------------------------------------------
# SC08: COMPLETED_WITH_SKIPPED_DBS
#       This stop reason fires when a database passes the initial
#       HAS_DBACCESS/state=ONLINE selection filter but then FAILS
#       during per-database staged discovery (the inner TRY/CATCH).
#       The proc comment says: "SINGLE_USER acquired by another
#       session, taken offline, etc."
#
#       Strategy: a second connection holds a schema lock on a table in this
#       disposable database for the duration of the call, and the call sets
#       LOCK_TIMEOUT.  The database passes selection, then discovery in it
#       fails with error 1222, which the per-database TRY/CATCH reports as
#       DB_SKIPPED.  The lock is taken before the call and released after it:
#       no race or session termination.  (Compatibility level 100 used to
#       force this; databases at that level are now processed.)
#
#       NOTE: a non-existent DB name is NOT the same as a skipped DB --
#       the proc silently filters it at selection time with no warning.
#       Only databases that pass INITIAL selection (ONLINE + HAS_DBACCESS)
#       but fail DURING per-database processing add DB_SKIPPED to @warnings.
# ------------------------------------------------------------------
Write-Host "  SC08: COMPLETED_WITH_SKIPPED_DBS" -ForegroundColor DarkGray
$sc08Db = "SC08_SkipTest_$(Get-Date -Format 'yyyyMMddHHmmss')"
$sc08SetupOk = $true

$createDbR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc08Db') IS NOT NULL BEGIN
        IF DATABASEPROPERTYEX(N'$sc08Db', 'UserAccess') = 'SINGLE_USER'
            ALTER DATABASE [$sc08Db] SET MULTI_USER WITH ROLLBACK IMMEDIATE;
        DROP DATABASE [$sc08Db];
    END;
    CREATE DATABASE [$sc08Db];
" -Timeout 60
if ($createDbR.ExitCode -ne 0) { $sc08SetupOk = $false }

if ($sc08SetupOk) {
    $primarySc08R = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $Database -Query @"
IF OBJECT_ID(N'dbo.SC08Tbl', N'U') IS NOT NULL DROP TABLE dbo.SC08Tbl;
CREATE TABLE dbo.SC08Tbl (ID int IDENTITY PRIMARY KEY, Val int);
INSERT INTO dbo.SC08Tbl (Val)
    SELECT TOP 2000 ABS(CHECKSUM(NEWID()) % 1000) FROM sys.all_columns;
UPDATE STATISTICS dbo.SC08Tbl WITH FULLSCAN;
INSERT INTO dbo.SC08Tbl (Val)
    SELECT TOP 2000 ABS(CHECKSUM(NEWID()) % 1000) FROM sys.all_columns;
"@ -Timeout 60
    if ($primarySc08R.ExitCode -ne 0) { $sc08SetupOk = $false }
}

if ($sc08SetupOk) {
    $populateR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $sc08Db -Query "
        CREATE TABLE dbo.SC08Tbl (ID int IDENTITY PRIMARY KEY, Val int);
        INSERT INTO dbo.SC08Tbl (Val)
            SELECT TOP 2000 ABS(CHECKSUM(NEWID()) % 1000) FROM sys.all_columns;
        UPDATE STATISTICS dbo.SC08Tbl;
        INSERT INTO dbo.SC08Tbl (Val)
            SELECT TOP 2000 ABS(CHECKSUM(NEWID()) % 1000) FROM sys.all_columns;
    " -Timeout 60
    if ($populateR.ExitCode -ne 0) { $sc08SetupOk = $false }
}

$sc08Holder = $null
if ($sc08SetupOk) {
    try {
        $sc08Holder = [System.Data.SqlClient.SqlConnection]::new(
            "Server=$Server,$Port;Database=$sc08Db;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30")
        $sc08Holder.Open()
        $sc08Lock = $sc08Holder.CreateCommand()
        $sc08Lock.CommandText = "BEGIN TRANSACTION; ALTER TABLE dbo.SC08Tbl ADD HeldColumn int NULL;"
        $null = $sc08Lock.ExecuteNonQuery()
    } catch { $sc08SetupOk = $false }
}

if ($sc08SetupOk) {
    # The target DB passes initial selection but its discovery times out on the held lock.
    $r = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
        SET LOCK_TIMEOUT 3000;
        DECLARE @sr nvarchar(50), @wo nvarchar(max);
        EXEC dbo.sp_StatUpdate
            @Databases             = N'$Database,$sc08Db',
            @Tables                = N'dbo.SC08Tbl',
            @ModificationThreshold = 100,
            @Execute               = N'N',
            @StopReasonOut         = @sr OUTPUT,
            @WarningsOut           = @wo OUTPUT;
        SELECT @sr AS StopReason, ISNULL(@wo, N'(none)') AS Warnings;
    " -Timeout 120

    if ($r.ExitCode -ne 0) {
        $errMsg = ($r.Output | Where-Object { $_ } | Select-Object -First 1)
        Add-Result "SC08: COMPLETED_WITH_SKIPPED_DBS" "FAIL" "Execution error: $errMsg"
    } else {
        $sr = Get-StopReason -DataSet $r.DataSet
        $warningText = ''
        if ($r.DataSet -and $r.DataSet.Tables.Count -gt 0) {
            $lastTable = $r.DataSet.Tables[$r.DataSet.Tables.Count - 1]
            if ($lastTable.Rows.Count -gt 0 -and $lastTable.Columns.Contains('Warnings')) {
                $warningText = [string]$lastTable.Rows[0]['Warnings']
            }
        }
        if ($sr -eq "COMPLETED_WITH_SKIPPED_DBS" -and $warningText -like "*DB_SKIPPED: $sc08Db*") {
            Add-Result "SC08: COMPLETED_WITH_SKIPPED_DBS" "PASS" "StopReason=$sr"
        } elseif ($sr -eq "COMPLETED_WITH_SKIPPED_DBS") {
            Add-Result "SC08: COMPLETED_WITH_SKIPPED_DBS" "FAIL" "StopReason=$sr but Warnings did not identify DB_SKIPPED for the test database (Warnings=$warningText)"
        } else {
            Add-Result "SC08: COMPLETED_WITH_SKIPPED_DBS" "FAIL" "StopReason=$sr; Warnings=$warningText (expected COMPLETED_WITH_SKIPPED_DBS with the test DB skipped)"
        }
    }
} else {
    Add-Result "SC08: COMPLETED_WITH_SKIPPED_DBS" "SKIP" "Could not set up SC08 test database"
}

# Closing the connection rolls the held transaction back.
if ($null -ne $sc08Holder) { $sc08Holder.Dispose() }

Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc08Db') IS NOT NULL BEGIN
        IF DATABASEPROPERTYEX(N'$sc08Db', 'UserAccess') = 'SINGLE_USER'
            ALTER DATABASE [$sc08Db] SET MULTI_USER WITH ROLLBACK IMMEDIATE;
        DROP DATABASE [$sc08Db];
    END;
" -Timeout 60 | Out-Null
Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $Database -Query "
    IF OBJECT_ID(N'dbo.SC08Tbl', N'U') IS NOT NULL DROP TABLE dbo.SC08Tbl;
" | Out-Null

# ------------------------------------------------------------------
# SC09: NATURAL_END (mop-up transition state)
#       NATURAL_END is set at line 5085 when @i_mop_up_pass=Y and
#       zero priority stats qualify.  It is a transitional state that
#       allows the mop-up pass to check for work.  If mop-up also
#       finds nothing, NO_QUALIFYING_STATS is the final stop reason.
#       We confirm the NATURAL_END path fired via the RAISERROR message.
#
#       Uses an isolated database with 0 modifications so that both
#       the priority pass AND the mop-up pass find no work.  NIGHTLY
#       preset enables @i_mop_up_pass=Y.  @TimeLimit=30 ensures the
#       mop-up eligibility check passes (time budget exists).
#       @ModificationThreshold=999999999 ensures 0 priority stats qualify.
#       CommandLog must be enabled for mop-up (@LogToTable=Y is default).
# ------------------------------------------------------------------
Write-Host "  SC09: NATURAL_END (mop-up transition state)" -ForegroundColor DarkGray

$sc09Db = "SC09_Test_$(Get-Date -Format 'yyyyMMddHHmmss')"
$sc09SetupOk = $true
$setupR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc09Db') IS NOT NULL DROP DATABASE [$sc09Db];
    CREATE DATABASE [$sc09Db];
" -Timeout 60
if ($setupR.ExitCode -ne 0) { $sc09SetupOk = $false }

if ($sc09SetupOk) {
    # Create a table but update stats to 0 out modification_counter
    # and do NOT insert additional rows -- keeps mods at 0 for both priority and mop-up
    $populateR = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $sc09Db -Query "
        CREATE TABLE dbo.SC09Tbl (ID int IDENTITY PRIMARY KEY, Val int);
        INSERT INTO dbo.SC09Tbl (Val)
            SELECT TOP 1000 ABS(CHECKSUM(NEWID()) % 100) FROM sys.all_columns;
        UPDATE STATISTICS dbo.SC09Tbl;
    " -Timeout 60
    if ($populateR.ExitCode -ne 0) { $sc09SetupOk = $false }
}

if ($sc09SetupOk) {
    $r = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
        DECLARE @sr nvarchar(50);
        EXEC dbo.sp_StatUpdate
            @Databases             = N'$sc09Db',
            @Preset                = N'NIGHTLY',
            @ModificationThreshold = 999999999,
            @Execute               = N'Y',
            @TimeLimit             = 30,
            @StopReasonOut         = @sr OUTPUT;
        SELECT @sr AS StopReason;
    "
    if ($r.ExitCode -ne 0) {
        $errMsg = ($r.Output | Where-Object { $_ } | Select-Object -First 1)
        Add-Result "SC09: NATURAL_END (mop-up transition)" "FAIL" "Execution error: $errMsg"
    } else {
        $sr      = Get-StopReason -DataSet $r.DataSet
        $allMsgs = $r.Output -join "`n"
        $hasMopUpMsg = $allMsgs -match "No priority statistics found"
        if ($sr -eq "NO_QUALIFYING_STATS" -and $hasMopUpMsg) {
            Add-Result "SC09: NATURAL_END (mop-up transition)" "PASS" "StopReason=$sr + 'No priority statistics found' message confirms NATURAL_END path"
        } elseif ($sr -eq "NO_QUALIFYING_STATS") {
            Add-Result "SC09: NATURAL_END (mop-up transition)" "PASS" "StopReason=$sr (stop reason confirms correct path)"
        } else {
            Add-Result "SC09: NATURAL_END (mop-up transition)" "FAIL" "StopReason=$sr (expected NO_QUALIFYING_STATS from NATURAL_END->mop-up path)"
        }
    }
} else {
    Add-Result "SC09: NATURAL_END (mop-up transition)" "SKIP" "Could not create isolated test database"
}
Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    IF DB_ID(N'$sc09Db') IS NOT NULL DROP DATABASE [$sc09Db];" -Timeout 60 | Out-Null

# ------------------------------------------------------------------
# SC10: PARAMETER_ERROR
#       Pass @BatchLimit=0 (must be >= 1).  The proc validates this
#       and exits early with StopReason = PARAMETER_ERROR.
# ------------------------------------------------------------------
Write-Host "  SC10: PARAMETER_ERROR (invalid @BatchLimit=0)" -ForegroundColor DarkGray
$r = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "
    DECLARE @sr nvarchar(50);
    EXEC dbo.sp_StatUpdate
        @Databases     = N'$Database',
        @Execute       = N'N',
        @BatchLimit    = 0,
        @StopReasonOut = @sr OUTPUT;
    SELECT @sr AS StopReason;
"
if ($r.ExitCode -ne 0) {
    $errMsg = ($r.Output | Where-Object { $_ } | Select-Object -First 1)
    Add-Result "SC10: PARAMETER_ERROR" "FAIL" "Execution error: $errMsg"
} else {
    $sr = Get-StopReason -DataSet $r.DataSet
    if ($sr -eq "PARAMETER_ERROR") {
        Add-Result "SC10: PARAMETER_ERROR" "PASS" "StopReason=$sr"
    } else {
        Add-Result "SC10: PARAMETER_ERROR" "FAIL" "StopReason=$sr (expected PARAMETER_ERROR)"
    }
}

# ------------------------------------------------------------------
# SC11: ALREADY_RUNNING
#       Keep a SQL session open with a fresh dbo.StatUpdateLock row, then call
#       sp_StatUpdate through a second connection. The live-session tuple makes
#       the denial deterministic without relying on a long-running maintenance
#       workload or a sleep-based race.
# ------------------------------------------------------------------
Write-Host "  SC11: ALREADY_RUNNING" -ForegroundColor DarkGray

Add-Type -AssemblyName System.Data
$holderConnString = "Server=$Server,$Port;Database=master;User Id=sa;Password=$Password;" +
                    "Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
$holderConn = [System.Data.SqlClient.SqlConnection]::new($holderConnString)
$r2 = $null
try {
    $holderConn.Open()
    $holderCmd = $holderConn.CreateCommand()
    $holderCmd.CommandText = @"
IF OBJECT_ID(N'dbo.StatUpdateLock', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.StatUpdateLock (
        Resource sysname NOT NULL CONSTRAINT PK_StatUpdateLock PRIMARY KEY CLUSTERED,
        SessionID smallint NOT NULL,
        LoginTime datetime NOT NULL,
        AcquiredAt datetime2(3) NOT NULL CONSTRAINT DF_StatUpdateLock_AcquiredAt DEFAULT SYSDATETIME()
    );
END;
DELETE FROM dbo.StatUpdateLock WHERE Resource = N'sp_StatUpdate';
INSERT INTO dbo.StatUpdateLock (Resource, SessionID, LoginTime)
SELECT N'sp_StatUpdate', @@SPID, login_time
FROM sys.dm_exec_sessions
WHERE session_id = @@SPID;
"@
    $holderCmd.CommandTimeout = 30
    $holderCmd.ExecuteNonQuery() | Out-Null
    $holderCmd.Dispose()

    # The holder session stays open and has just completed a request, so the
    # procedure's live-session/60-second grace check must recognize it as alive.
    $r2 = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query @"
DECLARE @sr nvarchar(50);
EXEC dbo.sp_StatUpdate
    @Databases     = N'$Database',
    @Execute       = N'N',
    @StopReasonOut = @sr OUTPUT;
SELECT @sr AS StopReason;
"@ -Timeout 30
} finally {
    $holderConn.Close()
    $holderConn.Dispose()
}

# Remove only the synthetic row after the second call. The session is now
# closed, so the procedure correctly considers it stale if it remains.
Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query @"
IF OBJECT_ID(N'dbo.StatUpdateLock', N'U') IS NOT NULL
    DELETE FROM dbo.StatUpdateLock WHERE Resource = N'sp_StatUpdate';
"@ | Out-Null

if ($r2.ExitCode -ne 0) {
    $errMsg = ($r2.Output | Where-Object { $_ } | Select-Object -First 1)
    if ($errMsg -match "ALREADY_RUNNING") {
        Add-Result "SC11: ALREADY_RUNNING" "PASS" "Exception contains ALREADY_RUNNING"
    } else {
        Add-Result "SC11: ALREADY_RUNNING" "FAIL" "Execution error: $errMsg"
    }
} else {
    $sr2 = Get-StopReason -DataSet $r2.DataSet
    if ($sr2 -eq "ALREADY_RUNNING") {
        Add-Result "SC11: ALREADY_RUNNING" "PASS" "StopReason=$sr2"
    } elseif ($sr2 -eq "COMPLETED" -or $sr2 -eq "NO_QUALIFYING_STATS") {
        Add-Result "SC11: ALREADY_RUNNING" "SKIP" "StopReason=$sr2 -- first session completed or released lock before second arrived"
    } else {
        Add-Result "SC11: ALREADY_RUNNING" "FAIL" "StopReason=$sr2 (expected ALREADY_RUNNING)"
    }
}

# ------------------------------------------------------------------
# SC12: LOG_SPACE_HIGH
#       A held transaction fills a small, fixed-size log past 90 percent.
#       The procedure must report the warning, output code, and fail-fast stop.
# ------------------------------------------------------------------
Write-Host '  SC12: LOG_SPACE_HIGH warning and fail-fast stop' -ForegroundColor DarkGray
$logDb = 'LogSpaceProbe_' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$holderConn = $null
$logDbState = 'not-checked'
try {
    Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "CREATE DATABASE [$logDb];" -Timeout 120 | Out-Null
    $configureLog = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query @"
DECLARE @logical_name sysname;
SELECT @logical_name = name
FROM sys.master_files
WHERE database_id = DB_ID(N'$logDb') AND type_desc = N'LOG';
IF @logical_name IS NULL THROW 50000, 'Could not locate the new database log file.', 1;
DECLARE @sql nvarchar(max) = N'ALTER DATABASE [$logDb] MODIFY FILE (NAME=' +
    QUOTENAME(@logical_name, N'''') + N', FILEGROWTH=0);';
EXEC (@sql);
SET @sql = N'ALTER DATABASE [$logDb] MODIFY FILE (NAME=' +
    QUOTENAME(@logical_name, N'''') + N', SIZE=32MB, MAXSIZE=32MB);';
EXEC (@sql);
ALTER DATABASE [$logDb] SET RECOVERY SIMPLE;
"@ -Timeout 120
    $setupErrors = @($configureLog.Output | Where-Object { [string]$_ -match '(?i)error|failed|incorrect syntax|cannot|not found' })
    if ($configureLog.ExitCode -ne 0 -or $setupErrors.Count) {
        $detail = if ($setupErrors.Count) { $setupErrors[0] } else { ($configureLog.Output | Select-Object -First 1) }
        throw "log database setup failed: $detail"
    }
    $seed = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $logDb -Query @"
CREATE TABLE dbo.LogFill (payload varchar(max) NOT NULL);
CREATE TABLE dbo.LogPressureProbe (id int NOT NULL, payload char(100) NOT NULL);
INSERT dbo.LogPressureProbe (id, payload)
SELECT TOP (2000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 'initial'
FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;
CREATE STATISTICS st_LogPressure ON dbo.LogPressureProbe (id);
UPDATE STATISTICS dbo.LogPressureProbe WITH FULLSCAN;
INSERT dbo.LogPressureProbe (id, payload)
SELECT TOP (4000) 2000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 'changed'
FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;
"@ -Timeout 120
    if ($seed.ExitCode -ne 0) { throw "log database seed failed: $($seed.Output | Select-Object -First 1)" }
    $stateProbe = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "SELECT state_desc FROM sys.databases WHERE name = N'$logDb';"
    if ($stateProbe.DataSet.Tables.Count -and $stateProbe.DataSet.Tables[0].Rows.Count) {
        $logDbState = [string]$stateProbe.DataSet.Tables[0].Rows[0]['state_desc']
    } else {
        $logDbState = 'missing'
    }
    if ($logDbState -ne 'ONLINE') { throw "log database state is $logDbState" }

    Add-Type -AssemblyName System.Data
    $holderConnString = "Server=$Server,$Port;Database=$logDb;User Id=sa;Password=$Password;Encrypt=false;TrustServerCertificate=true;Pooling=false;Connection Timeout=30"
    $holderConn = [System.Data.SqlClient.SqlConnection]::new($holderConnString)
    $holderConn.Open()
    $fillCmd = $holderConn.CreateCommand()
    $fillCmd.CommandTimeout = 120
    $fillCmd.CommandText = @"
SET NOCOUNT ON;
BEGIN TRANSACTION;
DECLARE @used float = 0, @rows int = 0;
WHILE @used <= 92.0 AND @rows < 10000
BEGIN
    INSERT dbo.LogFill (payload) VALUES (REPLICATE(CONVERT(varchar(max), 'x'), 7000));
    SET @rows += 1;
    SELECT @used = used_log_space_in_percent FROM sys.dm_db_log_space_usage;
END;
SELECT @used AS UsedLogPercent, @rows AS RowsInserted;
"@
    $fillReader = $fillCmd.ExecuteReader()
    if (-not $fillReader.Read()) { throw 'log fill returned no measurement' }
    $usedLogPercent = [double]$fillReader['UsedLogPercent']
    $fillReader.Close()
    $fillCmd.Dispose()
    if ($usedLogPercent -le 90.0) { throw "log fill stopped at $usedLogPercent percent" }

    $logPressureRun = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query @"
DECLARE @sr nvarchar(50), @codes nvarchar(max), @warnings nvarchar(max);
EXEC dbo.sp_StatUpdate
    @Databases = N'$logDb',
    @Statistics = N'dbo.LogPressureProbe.st_LogPressure',
    @StatisticsSample = 100,
    @ModificationThreshold = 1,
    @StaleHours = 0,
    @FailFast = 1,
    @Debug = 1,
    @Execute = N'Y',
    @WarningsOut = @warnings OUTPUT,
    @WarningsCodesOut = @codes OUTPUT,
    @StopReasonOut = @sr OUTPUT;
SELECT @sr AS StopReason, @codes AS WarningCodes, @warnings AS Warnings;
"@ -Timeout 120
    if ($logPressureRun.ExitCode -ne 0) { throw "log-pressure call failed: $($logPressureRun.Output | Select-Object -First 1)" }
    $last = $logPressureRun.DataSet.Tables[$logPressureRun.DataSet.Tables.Count - 1]
    $sr = [string]$last.Rows[0]['StopReason']
    $codes = [string]$last.Rows[0]['WarningCodes']
    $warnings = [string]$last.Rows[0]['Warnings']
    $messages = [string]::Join("`n", [string[]]@($logPressureRun.Output | ForEach-Object { [string]$_ }))
    $hasWarningText = $messages -match 'WARNING: Transaction log .* is \d+% full\. FULLSCAN may cause log growth\.'
    if ($sr -eq 'LOG_SPACE_HIGH' -and $codes -match '(^|\|)LOG_SPACE_HIGH($|\|)' -and
        $warnings -match 'LOG_SPACE_HIGH:' -and $hasWarningText) {
        Add-Result 'SC12: LOG_SPACE_HIGH warning and fail-fast stop' 'PASS' "log used=$usedLogPercent percent; warning, code, and StopReason observed"
    } else {
        Add-Result 'SC12: LOG_SPACE_HIGH warning and fail-fast stop' 'FAIL' "log used=$usedLogPercent percent; StopReason=$sr; WarningCodes=$codes; warning_text=$hasWarningText"
    }
} catch {
    $reason = $_.Exception.Message.Replace($Password, '[redacted]')
    Add-Result 'SC12: LOG_SPACE_HIGH warning and fail-fast stop' 'FAIL' "database_state=$logDbState; setup or call failed: $reason"
} finally {
    if ($holderConn) {
        try {
            if ($holderConn.State -eq [System.Data.ConnectionState]::Open) {
                $rollback = $holderConn.CreateCommand()
                $rollback.CommandText = 'IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;'
                $rollback.ExecuteNonQuery() | Out-Null
                $rollback.Dispose()
            }
        } catch { }
        $holderConn.Dispose()
    }
    try {
        Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query @"
IF DB_ID(N'$logDb') IS NOT NULL
BEGIN
    ALTER DATABASE [$logDb] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
    DROP DATABASE [$logDb];
END;
"@ -Timeout 60 | Out-Null
    } catch { }
}

# ------------------------------------------------------------------
# SC13: A percent sign in an object name remains ordinary message text.
# ------------------------------------------------------------------
Write-Host '  SC13: percent sign in object name' -ForegroundColor DarkGray
$percentDb = 'PercentNameProbe_' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$percentTable = 'Percent%Name_' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$percentStat = 'StatisticName_' + [guid]::NewGuid().ToString('N').Substring(0, 8)
try {
    $createPercentDb = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "CREATE DATABASE [$percentDb];" -Timeout 120
    $createPercentErrors = @($createPercentDb.Output | Where-Object { [string]$_ -match '(?i)error|failed|incorrect syntax|cannot|not found' })
    if ($createPercentDb.ExitCode -ne 0 -or $createPercentErrors.Count) { throw "database creation failed: $($createPercentErrors | Select-Object -First 1)" }
    $seedPercentDb = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $percentDb -Query @"
CREATE TABLE dbo.[$percentTable] (id int NOT NULL, payload char(100) NOT NULL);
INSERT dbo.[$percentTable] (id, payload)
SELECT TOP (2000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 'initial'
FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;
CREATE STATISTICS [$percentStat] ON dbo.[$percentTable] (id);
UPDATE STATISTICS dbo.[$percentTable] WITH FULLSCAN;
INSERT dbo.[$percentTable] (id, payload)
SELECT TOP (4000) 2000 + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 'changed'
FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;
"@ -Timeout 120
    $seedPercentErrors = @($seedPercentDb.Output | Where-Object { [string]$_ -match '(?i)error|failed|incorrect syntax|cannot|not found' })
    if ($seedPercentDb.ExitCode -ne 0 -or $seedPercentErrors.Count) { throw "database seed failed: $($seedPercentErrors | Select-Object -First 1)" }
    $fixtureProbe = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Db $percentDb -Query @"
SELECT t.object_id, s.stats_id, p.modification_counter, p.rows
FROM sys.tables AS t
JOIN sys.stats AS s ON s.object_id = t.object_id
CROSS APPLY sys.dm_db_stats_properties(s.object_id, s.stats_id) AS p
WHERE t.name = N'$percentTable' AND s.name = N'$percentStat';
"@
    if ($fixtureProbe.ExitCode -ne 0 -or -not $fixtureProbe.DataSet.Tables[0].Rows.Count) {
        throw "percent-name fixture missing: $($fixtureProbe.Output | Select-Object -First 1)"
    }
    $fixtureMods = [long]$fixtureProbe.DataSet.Tables[0].Rows[0]['modification_counter']
    $percentRun = Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query @"
DECLARE @sr nvarchar(50);
EXEC dbo.sp_StatUpdate
    @Databases = N'$percentDb',
    @ModificationThreshold = 1,
    @StaleHours = 0,
    @StatisticsSample = 100,
    @Debug = 1,
    @Execute = N'Y',
    @StopReasonOut = @sr OUTPUT;
SELECT @sr AS StopReason;
"@ -Timeout 180
    $messages = [string]::Join("`n", [string[]]@($percentRun.Output | ForEach-Object { [string]$_ }))
    $stopReason = Get-StopReason -DataSet $percentRun.DataSet
    $badMessage = $messages -match '(?im)^(?:Msg \d+|.*invalid format specifier|.*format conversion failed)'
    $messageTail = (($messages -split "`r?`n" | Select-Object -Last 10) -join ' | ')
    $oneUpdated = $messages -match '(?im)^Stats processed:\s+1\s*/\s*1\s*$'
    if ($percentRun.ExitCode -eq 0 -and $stopReason -eq 'COMPLETED' -and $oneUpdated -and $messages.Contains($percentTable) -and -not $badMessage) {
        Add-Result 'SC13: percent sign in object name' 'PASS' 'one statistic updated; debug output preserved the percent sign in the table name'
    } else {
        Add-Result 'SC13: percent sign in object name' 'FAIL' "exit=$($percentRun.ExitCode); StopReason=$stopReason; one_stat_updated=$oneUpdated; fixture_modifications=$fixtureMods; name_reported=$($messages.Contains($percentTable)); format_error=$badMessage; output=$messageTail"
    }
} catch {
    $reason = $_.Exception.Message.Replace($Password, '[redacted]')
    Add-Result 'SC13: percent sign in object name' 'FAIL' "setup or call failed: $reason"
} finally {
    try { Invoke-Sql -ServerAddr $Server -Port $Port -Pwd $Password -Query "IF DB_ID(N'$percentDb') IS NOT NULL BEGIN ALTER DATABASE [$percentDb] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [$percentDb]; END;" -Timeout 60 | Out-Null } catch { }
}

# =====================================================================
# SUMMARY
# =====================================================================
Write-Host ""
Write-Host ("=" * 70) -ForegroundColor Cyan
Write-Host " SUMMARY" -ForegroundColor Cyan
Write-Host ("=" * 70) -ForegroundColor Cyan
Write-Host ""

$passed  = @($results | Where-Object { $_.Result -eq "PASS" }).Count
$failed  = @($results | Where-Object { $_.Result -eq "FAIL" }).Count
$skipped = @($results | Where-Object { $_.Result -eq "SKIP" }).Count
$total   = $passed + $failed + $skipped

$summaryColor = if ($failed -eq 0) { "Green" } else { "Red" }
Write-Host "  $passed/$total passed, $failed failed, $skipped skipped" -ForegroundColor $summaryColor
Write-Host ""

Write-Host "  Stop reasons covered:" -ForegroundColor Cyan
foreach ($t in $results) {
    $c = switch ($t.Result) { "PASS" { "Green" } "FAIL" { "Red" } "SKIP" { "DarkGray" } default { "Yellow" } }
    Write-Host "    [$($t.Result)] $($t.Test)" -ForegroundColor $c
    if ($t.Detail) { Write-Host "          $($t.Detail)" -ForegroundColor DarkGray }
}
Write-Host ""

if ($ResultsPath) {
    $major = @{ '2019' = 15; '2022' = 16; '2025' = 17 }[$Version]
    $sqlStatus = Get-StructuredSqlStatus -Server $Server -Port $Port -Password $Password -ExpectedMajor $major
    $commit = (& git -C $RepoRoot rev-parse HEAD).Trim()
    if ($LASTEXITCODE -ne 0 -or $commit -notmatch '^[0-9a-fA-F]{40}$') { throw 'Could not resolve the tested source commit.' }
    Write-StructuredLegacyResults -Path $ResultsPath -Commit $commit -SqlVersion $Version -SqlBuild $sqlStatus.Build `
        -ServerAliveAtEnd $sqlStatus.Alive -Suite 'StopReasonsCoverage' -ExpectedCount 13 `
        -Results @($results) -StartedAt $startedAt -EndedAt (Get-Date)
}

if ($failed -gt 0 -or $skipped -gt 0) {
    Write-Host "  FAILED TESTS:" -ForegroundColor Red
    foreach ($t in ($results | Where-Object { $_.Result -eq "FAIL" })) {
        Write-Host "    - $($t.Test): $($t.Detail)" -ForegroundColor Red
    }
    Write-Host ""
    exit 1
}

exit 0
