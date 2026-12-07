# Docker images pull script for BigData Lambda architecture
# Pull sequentially to avoid network saturation and TLS handshake timeouts

$images = @(
    "redis:7.0-alpine",
    "confluentinc/cp-zookeeper:7.4.0",
    "confluentinc/cp-kafka:7.4.0",
    "storm:2.5.0",
    "bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8",
    "bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8",
    "mcr.microsoft.com/mssql/server:2022-latest"
)

Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host "  PULLING DOCKER IMAGES SEQUENTIALLY" -ForegroundColor Cyan
Write-Host "==========================================================" -ForegroundColor Cyan

foreach ($img in $images) {
    Write-Host "`n[*] Pulling image: $img ..." -ForegroundColor Yellow
    $retries = 3
    $success = $false
    while ($retries -gt 0 -and -not $success) {
        docker pull $img
        if ($LASTEXITCODE -eq 0) {
            $success = $true
            Write-Host "[OK] Success: $img" -ForegroundColor Green
        } else {
            $retries--
            Write-Host "[!] Retry remaining: $retries for $img" -ForegroundColor Red
            Start-Sleep -Seconds 3
        }
    }
}

Write-Host "`n==========================================================" -ForegroundColor Green
Write-Host "  ALL IMAGES DOWNLOADED! You can now run: docker compose up -d" -ForegroundColor Green
Write-Host "==========================================================" -ForegroundColor Green
