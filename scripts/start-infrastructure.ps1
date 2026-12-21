Write-Host "Starting Stream Commerce infrastructure..."

docker compose `
    -f infrastructure/docker-compose.yml `
    up -d `
    --scale flink-taskmanager=3

if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to start infrastructure."
    exit 1
}

Write-Host ""
Write-Host "Infrastructure started."
Write-Host ""

docker compose `
    -f infrastructure/docker-compose.yml `
    ps