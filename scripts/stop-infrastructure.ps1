Write-Host "Stopping Stream Commerce infrastructure..."

docker compose `
    -f infrastructure/docker-compose.yml `
    down

if ($LASTEXITCODE -ne 0) {
    Write-Error "Failed to stop infrastructure."
    exit 1
}

Write-Host ""
Write-Host "Infrastructure stopped."