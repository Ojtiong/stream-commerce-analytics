param(
    [int]$DurationSeconds = 60,
    [int]$IntervalSeconds = 10
)

$group = "flink-conversion-consumer"
$container = "stream-commerce-kafka"

$elapsed = 0

Write-Host "Monitoring Kafka lag..."
Write-Host "Group: $group"
Write-Host "Duration: $DurationSeconds seconds"
Write-Host "Interval: $IntervalSeconds seconds"
Write-Host ""

while ($elapsed -le $DurationSeconds) {

    $output = docker exec $container `
        /opt/kafka/bin/kafka-consumer-groups.sh `
        --bootstrap-server localhost:9092 `
        --describe `
        --group $group 2>$null

    $totalLag = 0

    foreach ($line in $output) {
        if ($line -match "ecommerce-events") {
            $columns = $line -split "\s+"

            # LAG is column index 5 in the describe output.
            $lag = [int64]$columns[5]

            $totalLag += $lag
        }
    }

    Write-Host (
        "[{0,3}s] Total Kafka Lag: {1:N0}" -f `
        $elapsed,
        $totalLag
    )

    if ($elapsed -ge $DurationSeconds) {
        break
    }

    Start-Sleep -Seconds $IntervalSeconds
    $elapsed += $IntervalSeconds
}