param(
    [int]$SessionsPerSecond,

    [switch]$MaxThroughput,

    [int]$LoadDurationSeconds = 30,

    [int]$MonitorDurationSeconds = 180,

    [int]$SampleIntervalSeconds = 10
)

$ErrorActionPreference = "Stop"

$KafkaContainer = "stream-commerce-kafka"
$ConsumerGroup = "flink-conversion-consumer"
$Topic = "ecommerce-events"

$ProjectRoot = Split-Path -Parent $PSScriptRoot

$ResultsDirectory = Join-Path `
    $ProjectRoot `
    "benchmark-results"

$ResultsFile = Join-Path `
    $ResultsDirectory `
    "benchmark-results.csv"

$PythonExecutable = Join-Path `
    $ProjectRoot `
    ".venv\Scripts\python.exe"

$SimulatorScript = Join-Path `
    $ProjectRoot `
    "simulator\simulator.py"


# ------------------------------------------------------------
# Validate benchmark mode
# ------------------------------------------------------------

if (
    -not $MaxThroughput `
    -and $SessionsPerSecond -le 0
) {
    throw (
        "Specify -SessionsPerSecond or use " +
        "-MaxThroughput."
    )
}

if (
    $MaxThroughput `
    -and $SessionsPerSecond -gt 0
) {
    throw (
        "Use either -SessionsPerSecond or " +
        "-MaxThroughput, not both."
    )
}


if ($MaxThroughput) {

    $BenchmarkMode = "max-throughput"
    $TargetLabel = "Unlimited"

} else {

    $BenchmarkMode = "controlled"
    $TargetLabel = $SessionsPerSecond.ToString()
}


New-Item `
    -ItemType Directory `
    -Force `
    -Path $ResultsDirectory `
    | Out-Null


# ------------------------------------------------------------
# Kafka lag helper
# ------------------------------------------------------------

function Get-TotalKafkaLag {

    $previousErrorActionPreference = `
        $ErrorActionPreference

    $ErrorActionPreference = "Continue"

    $output = docker exec $KafkaContainer `
        /opt/kafka/bin/kafka-consumer-groups.sh `
        --bootstrap-server localhost:9092 `
        --describe `
        --group $ConsumerGroup `
        2>$null

    $dockerExitCode = $LASTEXITCODE

    $ErrorActionPreference = `
        $previousErrorActionPreference

    if ($dockerExitCode -ne 0) {
        throw "Unable to read Kafka consumer lag."
    }

    $totalLag = 0L

    foreach ($line in $output) {

        if ($line -match $Topic) {

            $columns = (
                $line.Trim() -split "\s+"
            )

            if ($columns.Length -ge 6) {

                $lag = 0L

                if (
                    [int64]::TryParse(
                        $columns[5],
                        [ref]$lag
                    )
                ) {
                    $totalLag += $lag
                }
            }
        }
    }

    return $totalLag
}


# ------------------------------------------------------------
# Validate environment
# ------------------------------------------------------------

if (-not (Test-Path $PythonExecutable)) {
    throw (
        "Python virtual environment not found: " +
        $PythonExecutable
    )
}

if (-not (Test-Path $SimulatorScript)) {
    throw (
        "Simulator not found: " +
        $SimulatorScript
    )
}


# ------------------------------------------------------------
# Benchmark information
# ------------------------------------------------------------

Write-Host ""
Write-Host "Stream Commerce Benchmark"
Write-Host "========================="
Write-Host ""

if ($MaxThroughput) {

    Write-Host "Mode: Maximum Throughput"

} else {

    Write-Host "Mode: Controlled Load"

    Write-Host (
        "Target: {0} sessions/sec" -f `
        $SessionsPerSecond
    )
}

Write-Host (
    "Load duration: {0} seconds" -f `
    $LoadDurationSeconds
)

Write-Host (
    "Monitoring duration: {0} seconds" -f `
    $MonitorDurationSeconds
)

Write-Host (
    "Lag sample interval: {0} seconds" -f `
    $SampleIntervalSeconds
)

Write-Host ""


# ------------------------------------------------------------
# Verify Kafka lag is zero before starting
# ------------------------------------------------------------

$initialLag = Get-TotalKafkaLag

if ($initialLag -ne 0) {

    Write-Error (
        "Kafka lag must be zero before benchmarking. " +
        "Current lag: $initialLag"
    )

    exit 1
}

Write-Host "Initial Kafka lag: 0"
Write-Host ""


# ------------------------------------------------------------
# Prepare simulator output
# ------------------------------------------------------------

$SimulatorOutput = Join-Path `
    $ResultsDirectory `
    "simulator-$TargetLabel.txt"

if (Test-Path $SimulatorOutput) {
    Remove-Item $SimulatorOutput -Force
}


# ------------------------------------------------------------
# Start simulator
# ------------------------------------------------------------

if ($MaxThroughput) {

    Write-Host "Starting maximum-throughput simulator..."

} else {

    Write-Host (
        "Starting simulator at {0} sessions/sec..." -f `
        $SessionsPerSecond
    )
}

Write-Host ""


$SimulatorJob = Start-Job `
    -ArgumentList @(
        $ProjectRoot,
        $PythonExecutable,
        $SimulatorScript,
        $SessionsPerSecond,
        $MaxThroughput.IsPresent,
        $LoadDurationSeconds
    ) `
    -ScriptBlock {

        param(
            $ProjectRoot,
            $PythonExecutable,
            $SimulatorScript,
            $SessionsPerSecond,
            $MaxThroughput,
            $LoadDurationSeconds
        )

        Set-Location $ProjectRoot

        if ($MaxThroughput) {

            & $PythonExecutable `
                $SimulatorScript `
                --max-throughput `
                --duration $LoadDurationSeconds

        } else {

            & $PythonExecutable `
                $SimulatorScript `
                --sessions-per-second $SessionsPerSecond `
                --duration $LoadDurationSeconds
        }
    }


# ------------------------------------------------------------
# Monitor Kafka lag
# ------------------------------------------------------------

$lagSamples = @{}

$stopwatch = (
    [System.Diagnostics.Stopwatch]::StartNew()
)

for (
    $sampleTime = 0;
    $sampleTime -le $MonitorDurationSeconds;
    $sampleTime += $SampleIntervalSeconds
) {

    while (
        $stopwatch.Elapsed.TotalSeconds `
        -lt $sampleTime
    ) {
        Start-Sleep -Milliseconds 100
    }

    $lag = Get-TotalKafkaLag

    $lagSamples[$sampleTime] = $lag

    Write-Host (
        "[{0,3}s] Kafka Lag: {1:N0}" -f `
        $sampleTime,
        $lag
    )
}


# ------------------------------------------------------------
# Collect simulator output
# ------------------------------------------------------------

Wait-Job $SimulatorJob | Out-Null

$jobState = $SimulatorJob.State

$simulatorText = (
    Receive-Job $SimulatorJob
) -join [Environment]::NewLine

Remove-Job $SimulatorJob


if ($jobState -ne "Completed") {

    Write-Host ""
    Write-Host "Simulator job did not complete successfully."

    if ($simulatorText) {
        Write-Host $simulatorText
    }

    throw (
        "Simulator job finished with state: " +
        $jobState
    )
}


$simulatorText |
    Set-Content $SimulatorOutput


Write-Host ""
Write-Host "Simulator Output"
Write-Host "----------------"
Write-Host ""

Write-Host $simulatorText
Write-Host ""


# ------------------------------------------------------------
# Extract simulator metrics
# ------------------------------------------------------------

$actualSessionsPerSecond = $null
$eventsPerSecond = $null
$totalSessions = $null
$totalEvents = $null


if (
    $simulatorText -match `
    "Average session rate:\s+([\d,.]+)"
) {
    $actualSessionsPerSecond = [double](
        $Matches[1] -replace ",", ""
    )
}


if (
    $simulatorText -match `
    "Average event rate:\s+([\d,.]+)"
) {
    $eventsPerSecond = [double](
        $Matches[1] -replace ",", ""
    )
}


if (
    $simulatorText -match `
    "Simulation complete\.\s+Duration:[^\r\n]*[\r\n]+Sessions:\s+([\d,]+)"
) {
    $totalSessions = [int64](
        $Matches[1] -replace ",", ""
    )
}


if (
    $simulatorText -match `
    "Simulation complete\.\s+Duration:[^\r\n]*[\r\n]+Sessions:[^\r\n]*[\r\n]+Events:\s+([\d,]+)"
) {
    $totalEvents = [int64](
        $Matches[1] -replace ",", ""
    )
}


if (
    $null -eq $actualSessionsPerSecond `
    -or $null -eq $eventsPerSecond `
    -or $null -eq $totalSessions `
    -or $null -eq $totalEvents
) {

    throw (
        "Unable to extract all benchmark metrics " +
        "from simulator output."
    )
}


# ------------------------------------------------------------
# Calculate lag statistics
# ------------------------------------------------------------

$peakLag = (
    $lagSamples.Values |
    Measure-Object -Maximum
).Maximum

$finalLag = `
    $lagSamples[$MonitorDurationSeconds]

$recoveredToZero = (
    $finalLag -eq 0
)


$recoveryTimeSeconds = $null

$producerStopTime = `
    $LoadDurationSeconds

foreach (
    $sampleTime in (
        $lagSamples.Keys |
        Sort-Object
    )
) {

    if (
        $sampleTime -ge $producerStopTime `
        -and $lagSamples[$sampleTime] -eq 0
    ) {

        $recoveryTimeSeconds = $sampleTime

        break
    }
}


# ------------------------------------------------------------
# Build CSV row
# ------------------------------------------------------------

$row = [ordered]@{

    timestamp = (
        Get-Date
    ).ToString("o")

    mode = `
        $BenchmarkMode

    target_sessions_per_sec = `
        $TargetLabel

    actual_sessions_per_sec = `
        $actualSessionsPerSecond

    events_per_sec = `
        $eventsPerSecond

    total_sessions = `
        $totalSessions

    total_events = `
        $totalEvents

    peak_lag = `
        $peakLag

    final_lag = `
        $finalLag

    recovered_to_zero = `
        $recoveredToZero

    recovery_time_seconds = `
        $recoveryTimeSeconds
}


foreach (
    $sampleTime in (
        $lagSamples.Keys |
        Sort-Object
    )
) {

    $row["lag_${sampleTime}s"] = `
        $lagSamples[$sampleTime]
}


$result = [PSCustomObject]$row


# ------------------------------------------------------------
# Save CSV
# ------------------------------------------------------------

if (Test-Path $ResultsFile) {

    $result |
        Export-Csv `
            -Path $ResultsFile `
            -Append `
            -NoTypeInformation

} else {

    $result |
        Export-Csv `
            -Path $ResultsFile `
            -NoTypeInformation
}


# ------------------------------------------------------------
# Final summary
# ------------------------------------------------------------

Write-Host ""
Write-Host "Benchmark Summary"
Write-Host "================="
Write-Host ""

Write-Host (
    "Mode:                 {0}" -f `
    $BenchmarkMode
)

Write-Host (
    "Target:               {0}" -f `
    $TargetLabel
)

Write-Host (
    "Actual session rate:  {0:N1} sessions/sec" -f `
    $actualSessionsPerSecond
)

Write-Host (
    "Average event rate:   {0:N1} events/sec" -f `
    $eventsPerSecond
)

Write-Host (
    "Total sessions:       {0:N0}" -f `
    $totalSessions
)

Write-Host (
    "Total events:         {0:N0}" -f `
    $totalEvents
)

Write-Host (
    "Peak Kafka lag:       {0:N0}" -f `
    $peakLag
)

Write-Host (
    "Final Kafka lag:      {0:N0}" -f `
    $finalLag
)

Write-Host (
    "Recovered to zero:    {0}" -f `
    $recoveredToZero
)


if ($null -ne $recoveryTimeSeconds) {

    Write-Host (
        "Recovery point:       ~{0} seconds" -f `
        $recoveryTimeSeconds
    )

} else {

    Write-Host (
        "Recovery point:       Not observed " +
        "within monitoring window"
    )
}


Write-Host ""
Write-Host "Results saved to:"
Write-Host $ResultsFile

Write-Host ""
Write-Host "Simulator output saved to:"
Write-Host $SimulatorOutput
Write-Host ""