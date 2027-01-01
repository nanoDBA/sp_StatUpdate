function Get-SpStatUpdatePort {
    param([Parameter(Mandatory)][ValidateSet('2019','2022','2025')][string]$Version)
    @{ '2019' = 1434; '2022' = 1432; '2025' = 1431 }[$Version]
}

function New-SpStatUpdatePassword {
    $bytes = [Security.Cryptography.RandomNumberGenerator]::GetBytes(24)
    ([Convert]::ToBase64String($bytes) + 'Aa1!')
}

function Set-SpStatUpdateSqlMemoryLimit {
    [CmdletBinding()]
    param([Parameter(Mandatory)]$Environment)

    $connection = [System.Data.SqlClient.SqlConnection]::new(
        "Server=$($Environment.Server),$($Environment.Port);Database=master;User Id=sa;Password=$($Environment.Password);Encrypt=false;TrustServerCertificate=true;Connection Timeout=5;Pooling=false"
    )
    try {
        $connection.Open()
        $command = $connection.CreateCommand()
        try {
            $command.CommandTimeout = 30
            $command.CommandText = @'
DECLARE @advanced int = CONVERT(int, (
    SELECT value_in_use FROM sys.configurations WHERE name = N'show advanced options'
));
IF @advanced = 0
BEGIN
    EXEC sys.sp_configure N'show advanced options', 1;
    RECONFIGURE;
END;
EXEC sys.sp_configure N'max server memory (MB)', 2048;
RECONFIGURE;
IF @advanced = 0
BEGIN
    EXEC sys.sp_configure N'show advanced options', 0;
    RECONFIGURE;
END;
IF NOT EXISTS (
    SELECT 1 FROM sys.configurations
    WHERE name = N'max server memory (MB)' AND CONVERT(int, value_in_use) = 2048
)
    THROW 51000, N'Memory cap verification failed', 1;
'@
            [void]$command.ExecuteNonQuery()
        } finally { $command.Dispose() }
    } catch {
        throw "SQL Server $($Environment.Version) memory configuration failed."
    } finally { $connection.Dispose() }
}

function Start-SpStatUpdateSqlTestEnvironment {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][ValidateSet('2019','2022','2025')][string]$Version,
        [Parameter(Mandatory)][ValidatePattern('^[0-9a-f]{32}$')][string]$RunId,
        [int]$ReadyTimeoutSec = 300,
        [string]$Password = $(if ($env:SPSTATUPDATE_TEST_SQL_PASSWORD) { $env:SPSTATUPDATE_TEST_SQL_PASSWORD } else { $env:MSSQL_SA_PASSWORD })
    )

    $docker = Get-Command docker -ErrorAction Stop
    if (-not $Password) { $Password = New-SpStatUpdatePassword }
    $port = Get-SpStatUpdatePort -Version $Version
    $name = "spstatupdate-$Version-$RunId"
    $image = "mcr.microsoft.com/mssql/server:$Version-latest"
    $labelKey = 'io.spstatupdate.test-run'
    $arguments = @(
        'run', '--detach', '--name', $name,
        '--label', "$labelKey=$RunId",
        '--label', 'io.spstatupdate.managed=true',
        '--memory', '3g',
        '--cpus', '2',
        '--env', 'ACCEPT_EULA=Y',
        '--env', 'MSSQL_AGENT_ENABLED=true',
        '--env', 'MSSQL_MEMORY_LIMIT_MB=2560',
        '--env', "MSSQL_SA_PASSWORD=$Password",
        '--publish', ("127.0.0.1:{0}:1433" -f $port),
        $image
    )
    $output = & $docker.Source @arguments 2>$null
    if ($LASTEXITCODE -ne 0 -or -not $output) {
        throw "Docker could not start the SQL Server $Version test container. Check Docker Desktop and whether local port $port is free."
    }
    $containerId = ([string]$output | Select-Object -Last 1).Trim()
    if ($containerId -notmatch '^[0-9a-f]{12,64}$') { throw 'Docker returned an invalid test container id.' }
    $environment = [pscustomobject]@{
        RunId = $RunId
        Version = $Version
        ContainerId = $containerId
        ContainerName = $name
        Server = '127.0.0.1'
        Port = $port
        Password = $Password
        Image = $image
        MaxServerMemoryMb = 2048
    }

    try {
        $deadline = [DateTimeOffset]::Now.AddSeconds($ReadyTimeoutSec)
        $lastConnectionError = ''
        $ready = $false
        while ([DateTimeOffset]::Now -lt $deadline) {
            $connection = $null
            try {
                $connectionString = "Data Source=$($environment.Server),$($environment.Port);Initial Catalog=master;User ID=sa;Password=$Password;Encrypt=False;TrustServerCertificate=True;Connect Timeout=5;Pooling=False;"
                $connection = [System.Data.SqlClient.SqlConnection]::new($connectionString)
                $connection.Open()
                $command = $connection.CreateCommand()
                $command.CommandText = 'SELECT 1'
                [void]$command.ExecuteScalar()
                $ready = $true
                break
            } catch {
                $lastConnectionError = $_.Exception.Message
                Start-Sleep -Seconds 5
            } finally {
                if ($connection) { $connection.Dispose() }
            }
        }
        if (-not $ready) {
            $state = @(& $docker.Source inspect --format '{{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} error={{.State.Error}}' $containerId 2>&1)
            $logs = @(& $docker.Source logs --tail 80 $containerId 2>&1)
            $details = @("Last login error: $lastConnectionError") + $state + $logs
            $diagnostic = (($details | ForEach-Object { [string]$_ }) -join [Environment]::NewLine).Replace($Password, '***')
            throw "SQL Server $Version did not accept logins within $ReadyTimeoutSec seconds.`nContainer startup diagnostics:`n$diagnostic"
        }
        Set-SpStatUpdateSqlMemoryLimit -Environment $environment
        Write-Host "sql_provider=docker version=$Version image=$image endpoint=127.0.0.1,$port"
        return $environment
    } catch {
        Stop-SpStatUpdateSqlTestEnvironment -Environment $environment
        throw
    }
}

function Stop-SpStatUpdateSqlTestEnvironment {
    [CmdletBinding()]
    param([Parameter(Mandatory)]$Environment)

    $docker = Get-Command docker -ErrorAction Stop
    $labelKey = 'io.spstatupdate.test-run'
    $format = "{{ index .Config.Labels `"$labelKey`" }}"
    $label = & $docker.Source inspect --format $format $Environment.ContainerId 2>$null
    if ($LASTEXITCODE -ne 0) { return }
    if (([string]$label).Trim() -ne $Environment.RunId) {
        throw 'Refusing to remove a container without this run ownership label.'
    }
    & $docker.Source rm --force $Environment.ContainerId 2>$null | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Could not remove this run labeled SQL Server container.' }
    Write-Host "sql_provider_cleanup=complete run=$($Environment.RunId)"
}

function Get-SpStatUpdateSqlDiagnostics {
    [CmdletBinding()]
    param([Parameter(Mandatory)]$Environment)

    $docker = Get-Command docker -ErrorAction Stop
    $containerLog = @(& $docker.Source logs --tail 100 $Environment.ContainerId 2>&1)
    $containerLogExitCode = $LASTEXITCODE
    $agentLogCommand = 'for f in /var/opt/mssql/log/sqlagent.out /var/opt/mssql/log/SQLAGENT.OUT; do if [ -r "$f" ]; then echo "file=$f"; tail -n 100 "$f"; exit 0; fi; done; echo "SQL Server Agent log file unavailable"; exit 0'
    $agentLog = @(& $docker.Source exec $Environment.ContainerId /bin/sh -c $agentLogCommand 2>&1)
    $agentLogExitCode = $LASTEXITCODE
    $containerText = if ($containerLogExitCode -eq 0) { ($containerLog | ForEach-Object { [string]$_ }) -join [Environment]::NewLine } else { "docker logs failed (exit $containerLogExitCode)." }
    $agentText = if ($agentLogExitCode -eq 0) { ($agentLog | ForEach-Object { [string]$_ }) -join [Environment]::NewLine } else { "Agent log read failed (docker exec exit $agentLogExitCode)." }
    if ($Environment.Password) {
        $containerText = $containerText.Replace([string]$Environment.Password, '***')
        $agentText = $agentText.Replace([string]$Environment.Password, '***')
    }
    [pscustomobject]@{
        ContainerLogTail = $containerText
        AgentLogTail = $agentText
        ContainerLogExitCode = $containerLogExitCode
        AgentLogExitCode = $agentLogExitCode
    }
}

Export-ModuleMember -Function Start-SpStatUpdateSqlTestEnvironment,Stop-SpStatUpdateSqlTestEnvironment,Get-SpStatUpdateSqlDiagnostics
