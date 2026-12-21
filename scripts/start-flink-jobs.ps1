Write-Host "Starting Stream Commerce Flink jobs..."

$jobManager = "stream-commerce-flink-jobmanager"

Write-Host ""
Write-Host "Starting Revenue Stream..."
docker exec $jobManager flink run -d -py /opt/flink/jobs/kafka_stream.py

if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to start Revenue Stream."
    exit 1
}

Write-Host ""
Write-Host "Starting Activity Stream..."
docker exec $jobManager flink run -d -py /opt/flink/jobs/activity_stream.py

if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to start Activity Stream."
    exit 1
}

Write-Host ""
Write-Host "Starting Conversion Stream..."
docker exec $jobManager flink run -d -py /opt/flink/jobs/conversion_stream.py

if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to start Conversion Stream."
    exit 1
}

Write-Host ""
Write-Host "Flink jobs submitted."
Write-Host ""

docker exec $jobManager flink list