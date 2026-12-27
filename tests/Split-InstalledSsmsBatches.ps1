[CmdletBinding()]
param(
    [string]$ParserSource,
    [System.Collections.IDictionary]$Scripts,
    [string]$RepositoryRoot,
    [string]$SsmsInstallationPath
)

$ErrorActionPreference = 'Stop'
if ($PSVersionTable.PSEdition -ne 'Desktop') {
    throw 'The SSMS batch parser requires Windows PowerShell 5.1. Run this script with powershell.exe.'
}
$standalone = -not $PSBoundParameters.ContainsKey('Scripts')
if ([string]::IsNullOrWhiteSpace($ParserSource)) {
    $parserPath = Join-Path $PSScriptRoot 'SsmsBatchProbe.cs'
    if (-not (Test-Path -LiteralPath $parserPath -PathType Leaf)) { throw 'The public SsmsBatchProbe.cs source is missing.' }
    $ParserSource = Get-Content -LiteralPath $parserPath -Raw -Encoding UTF8
}
if ($null -eq $Scripts) {
    if ([string]::IsNullOrWhiteSpace($RepositoryRoot)) { $RepositoryRoot = Split-Path -Parent $PSScriptRoot }
    if (-not (Test-Path -LiteralPath $RepositoryRoot -PathType Container)) { throw 'RepositoryRoot does not exist.' }
    $Scripts = [ordered]@{}
    foreach ($file in Get-ChildItem -LiteralPath $RepositoryRoot -File -Filter 'sp_StatUpdate*.sql' | Sort-Object Name) {
        $Scripts[$file.Name] = Get-Content -LiteralPath $file.FullName -Raw -Encoding UTF8
    }
}
if ($Scripts.Count -eq 0) { throw 'No SQL files were supplied or found at the repository root.' }

$instance = $null
if ([string]::IsNullOrWhiteSpace($SsmsInstallationPath)) {
    $programFilesX86 = ${env:ProgramFiles(x86)}
    $vswhere = Join-Path $programFilesX86 'Microsoft Visual Studio\Installer\vswhere.exe'
    if (-not (Test-Path -LiteralPath $vswhere -PathType Leaf)) {
        throw 'SSMS 22 was not found. Install SSMS 22 or pass -SsmsInstallationPath.'
    }
    $instances = @(& $vswhere -products '*' -format json | ConvertFrom-Json)
    $instance = $instances | Where-Object {
        $_.productId -match 'ssms' -and $_.catalog.productDisplayVersion -match '^22\.' -and $_.isComplete -and $_.isLaunchable
    } | Sort-Object { [version]$_.installationVersion } -Descending | Select-Object -First 1
    if (-not $instance) { throw 'SSMS 22 was not found. Install SSMS 22 or pass -SsmsInstallationPath.' }
    $SsmsInstallationPath = [string]$instance.installationPath
    $ssmsVersion = [string]$instance.catalog.productDisplayVersion
} else {
    $ssmsVersion = 'SSMS 22 (path supplied)'
}

$ide = Join-Path $SsmsInstallationPath 'Common7\IDE'
if (-not (Test-Path -LiteralPath (Join-Path $ide 'Ssms.exe') -PathType Leaf)) {
    throw 'The supplied installation does not contain Ssms.exe.'
}
$dll = Join-Path $ide 'Microsoft.Sqlserver.Batchparser.dll'
if (-not (Test-Path -LiteralPath $dll -PathType Leaf)) {
    throw 'The supplied SSMS installation is missing Microsoft.Sqlserver.Batchparser.dll.'
}
$assembly = [Reflection.Assembly]::LoadFrom($dll)
Add-Type -TypeDefinition $ParserSource -ReferencedAssemblies $dll

$results = foreach ($entry in $Scripts.GetEnumerator()) {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    $sql = [string]$entry.Value -replace '\r?\n', "`r`n"
    $probe = [SsmsBatchProbe]::Parse($sql)
    $retainedGo = 0
    foreach ($batch in $probe.Batches) {
        $retainedGo += [regex]::Matches([string]$batch, '(?im)^[ \t]*GO[ \t]*\r?$').Count
    }
    [pscustomobject]@{
        File = [string]$entry.Key
        SsmsVersion = $ssmsVersion
        ParserVersion = [string]$assembly.GetName().Version
        BatchCount = $probe.Batches.Count
        ParserSucceeded = [bool]$probe.ParserResult
        RetainedGo = $retainedGo
        Batches = $probe.Batches.ToArray()
        DurationMs = [long]$clock.ElapsedMilliseconds
    }
}

if ($standalone) {
    $results | Select-Object File, SsmsVersion, ParserVersion, BatchCount, ParserSucceeded, RetainedGo | Format-Table -AutoSize
    if (@($results | Where-Object { -not $_.ParserSucceeded -or $_.RetainedGo -gt 0 }).Count -gt 0) {
        throw 'The SSMS parser did not split every shipped SQL file cleanly.'
    }
} else {
    $results
}
