param([string]$OutputDirectory = 'verification')

$ErrorActionPreference = 'Stop'
$evRunName = 'phase3a-' + [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssZ')
$evRunPath = Join-Path (Join-Path (Get-Location) $OutputDirectory) $evRunName
[void][System.IO.Directory]::CreateDirectory($evRunPath)
$evUtf8 = [System.Text.UTF8Encoding]::new($false)
$evObservations = @()

function Invoke-RecordedDocker {
    param([string[]]$DockerArguments, [string]$FileName)
    $evLines = @(& docker @DockerArguments)
    $evExitCode = $LASTEXITCODE
    [System.IO.File]::WriteAllLines((Join-Path $evRunPath $FileName), [string[]]$evLines, $evUtf8)
    if ($evExitCode -ne 0) { throw ('docker ' + ($DockerArguments -join ' ') + ' failed with exit code ' + $evExitCode) }
    return $evLines
}

$evRawGroup = @('compose','exec','-T','kafka','/opt/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','kafka:9092','--describe','--group','ev-charging-raw-writer-v1')
$evMinuteGroup = @('compose','exec','-T','kafka','/opt/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','kafka:9092','--describe','--group','ev-charging-minute-metrics-v1')
$evQuery = @'
SELECT clock_timestamp() AT TIME ZONE 'UTC' AS observed_at_utc,
       (SELECT count(*) FROM ev_events) AS raw_event_count,
       (SELECT max(event_time) AT TIME ZONE 'UTC' FROM ev_events) AS newest_raw_event_utc,
       (SELECT max(minute_start) AT TIME ZONE 'UTC' FROM station_minute_metrics) AS newest_aggregation_minute_utc,
       (SELECT max(updated_at) AT TIME ZONE 'UTC' FROM station_minute_metrics) AS newest_aggregation_update_utc;
'@
[System.IO.File]::WriteAllText((Join-Path $evRunPath 'observation.sql'), $evQuery, $evUtf8)
Write-Output ('Evidence directory: ' + $evRunPath)
Write-Output 'Beginning offsets: ev-charging-raw-writer-v1'
Invoke-RecordedDocker -DockerArguments $evRawGroup -FileName 'offsets-begin-raw.txt'
Write-Output 'Beginning offsets: ev-charging-minute-metrics-v1'
Invoke-RecordedDocker -DockerArguments $evMinuteGroup -FileName 'offsets-begin-minute.txt'

try {
    for ($evIndex = 1; $evIndex -le 7; $evIndex++) {
        # Wait AFTER the preceding observation, guaranteeing >=360 seconds over
        # six intervals even when individual Docker/SQL calls take different times.
        if ($evIndex -gt 1) { Start-Sleep -Seconds 60 }
        $evOutput = @(Invoke-RecordedDocker -DockerArguments @('compose','exec','-T','postgres','psql','-U','ev_app','-d','ev_charging','--csv','-c',$evQuery) -FileName ('observation-' + $evIndex + '.csv'))
        Write-Output ('Observation ' + $evIndex + '/7 (all timestamp columns UTC)')
        $evOutput | Write-Output
        $evRow = $evOutput | ConvertFrom-Csv
        if (@($evRow).Count -ne 1) { throw 'Expected exactly one SQL observation row' }
        $evObservations += $evRow
        $evObservations | Export-Csv -LiteralPath (Join-Path $evRunPath 'observations.csv') -NoTypeInformation -Encoding UTF8
    }
} finally {
    if ($evObservations.Count -gt 0) {
        $evDateStyle = [System.Globalization.DateTimeStyles]::AssumeUniversal -bor [System.Globalization.DateTimeStyles]::AdjustToUniversal
        $evFirstTime = [DateTimeOffset]::Parse($evObservations[0].observed_at_utc, [System.Globalization.CultureInfo]::InvariantCulture, $evDateStyle)
        $evLastTime = [DateTimeOffset]::Parse($evObservations[-1].observed_at_utc, [System.Globalization.CultureInfo]::InvariantCulture, $evDateStyle)
        $evSummary = [ordered]@{
            observation_count = $evObservations.Count
            first_observation_utc = $evObservations[0].observed_at_utc
            last_observation_utc = $evObservations[-1].observed_at_utc
            elapsed_seconds = ($evLastTime - $evFirstTime).TotalSeconds
            first_raw_count = [long]$evObservations[0].raw_event_count
            last_raw_count = [long]$evObservations[-1].raw_event_count
            new_events = [long]$evObservations[-1].raw_event_count - [long]$evObservations[0].raw_event_count
        }
        $evSummaryJson = $evSummary | ConvertTo-Json
        [System.IO.File]::WriteAllText((Join-Path $evRunPath 'summary.json'), $evSummaryJson, $evUtf8)
        Write-Output $evSummaryJson
    }
}

Write-Output 'Ending offsets: ev-charging-raw-writer-v1'
Invoke-RecordedDocker -DockerArguments $evRawGroup -FileName 'offsets-end-raw.txt'
Write-Output 'Ending offsets: ev-charging-minute-metrics-v1'
Invoke-RecordedDocker -DockerArguments $evMinuteGroup -FileName 'offsets-end-minute.txt'
Write-Output 'Final service status'
Invoke-RecordedDocker -DockerArguments @('compose','ps','-a') -FileName 'services-end.txt'
$evStatusLines = @(Invoke-RecordedDocker -DockerArguments @('compose','ps','-a','--format','json') -FileName 'services-end.json')
if (($evStatusLines -join "`n").TrimStart().StartsWith('[')) {
    $evServices = @(($evStatusLines -join "`n") | ConvertFrom-Json)
} else {
    $evServices = @($evStatusLines | ForEach-Object { $_ | ConvertFrom-Json })
}
foreach ($evName in @('kafka','postgres','producer','raw-writer','minute-processor','dashboard')) {
    $evService = @($evServices | Where-Object { $_.Service -eq $evName })
    if ($evService.Count -ne 1 -or $evService[0].State -ne 'running' -or $evService[0].Health -ne 'healthy') {
        throw ('Service is not running and healthy: ' + $evName)
    }
}
$evHealth = Invoke-WebRequest -UseBasicParsing -Uri 'http://localhost:8503/_stcore/health' -TimeoutSec 10
$evHealthText = 'HTTP ' + [int]$evHealth.StatusCode + ' ' + $evHealth.Content
[System.IO.File]::WriteAllText((Join-Path $evRunPath 'dashboard-health.txt'), $evHealthText, $evUtf8)
Write-Output $evHealthText
if ($evSummary.observation_count -ne 7 -or $evSummary.elapsed_seconds -lt 360 -or $evSummary.new_events -le 0) {
    throw 'Six-minute observation count, elapsed-time, or ingestion-growth check failed'
}
for ($evIndex = 1; $evIndex -lt $evObservations.Count; $evIndex++) {
    if ([long]$evObservations[$evIndex].raw_event_count -le [long]$evObservations[$evIndex - 1].raw_event_count) {
        throw 'Raw event count did not increase between observations'
    }
    if ($evObservations[$evIndex].newest_raw_event_utc -le $evObservations[$evIndex - 1].newest_raw_event_utc -or
        $evObservations[$evIndex].newest_aggregation_update_utc -le $evObservations[$evIndex - 1].newest_aggregation_update_utc) {
        throw 'Raw event or aggregation update timestamp did not advance'
    }
}
Write-Output 'PASS: seven observations span at least 360 seconds; raw ingestion and aggregation advance; all six services are healthy.'
