# -*- coding: utf-8 -*-
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$Host.UI.RawUI.WindowTitle = "HUIT - Clickstream Big Data Pipeline"

Write-Host "=====================================================================" -ForegroundColor Cyan
Write-Host "  HỆ THỐNG PHÂN TÍCH CLICKSTREAM & STREAMING ML SCORING (HUIT)" -ForegroundColor Cyan
Write-Host "=====================================================================" -ForegroundColor Cyan
Write-Host ""

$rootDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $rootDir

# 1. Redis
Write-Host "[1/4] Đang khởi động Redis Server (Port 6379)..." -ForegroundColor Yellow
$redisRunning = (Get-NetTCPConnection -LocalPort 6379 -State Listen -ErrorAction SilentlyContinue)
if (-not $redisRunning) {
    Start-Process -FilePath "$rootDir\tools\redis\redis-server.exe" -ArgumentList "--port 6379 --save `"`" --appendonly no" -WorkingDirectory $rootDir
    Start-Sleep -Seconds 2
    Write-Host "  [*] Redis Server đã sẵn sàng." -ForegroundColor Green
} else {
    Write-Host "  [*] Redis Server đang chạy sẵn trên port 6379." -ForegroundColor Green
}

# 2. Kafka KRaft
Write-Host "[2/4] Đang kiểm tra và khởi động Kafka Broker (Port 9092)..." -ForegroundColor Yellow
$kafkaRunning = (Get-NetTCPConnection -LocalPort 9092 -State Listen -ErrorAction SilentlyContinue)
if (-not $kafkaRunning) {
    if (-not (Test-Path "$rootDir\runtime\kafka-logs\meta.properties")) {
        Write-Host "  [*] Định dạng metadata KRaft lần đầu..." -ForegroundColor Gray
        $clusterId = (java -cp "$rootDir\tools\kafka\libs\*" kafka.tools.StorageTool random-uuid | Select-Object -Last 1).Trim()
        java -cp "$rootDir\tools\kafka\libs\*" kafka.tools.StorageTool format -t $clusterId -c "$rootDir\config\kafka-kraft.properties" --ignore-formatted
    }
    $kafkaArgs = "-Xms256m -Xmx768m `"-Dlog4j.configuration=file:$rootDir/tools/kafka/config/log4j.properties`" `"-Dkafka.logs.dir=$rootDir/runtime/kafka-app-logs`" -cp `"$rootDir\tools\kafka\libs\*`" kafka.Kafka config\kafka-kraft.properties"
    Start-Process -FilePath "java" -ArgumentList $kafkaArgs -WorkingDirectory $rootDir
    Write-Host "  [*] Đang chờ Kafka Broker khởi động (5s)..." -ForegroundColor Gray
    Start-Sleep -Seconds 5
    Write-Host "  [*] Kafka Broker đã sẵn sàng." -ForegroundColor Green
} else {
    Write-Host "  [*] Kafka Broker đang chạy sẵn trên port 9092." -ForegroundColor Green
}

# 3. Web Server
Write-Host "[3/4] Đang khởi động Web Server Node.js (Port 3000)..." -ForegroundColor Yellow
$webRunning = (Get-NetTCPConnection -LocalPort 3000 -State Listen -ErrorAction SilentlyContinue)
if (-not $webRunning) {
    Start-Process -FilePath "node" -ArgumentList "web-realtime\server.js" -WorkingDirectory $rootDir
    Start-Sleep -Seconds 2
    Write-Host "  [*] Web Server đã sẵn sàng." -ForegroundColor Green
} else {
    Write-Host "  [*] Web Server đang chạy sẵn trên port 3000." -ForegroundColor Green
}

# 4. Storm Topology
Write-Host "[4/4] Đang khởi động Apache Storm Speed Layer (LocalCluster)..." -ForegroundColor Yellow
$stormProc = Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -like "*ClickstreamTopology*" }
if (-not $stormProc) {
    $stormScript = "`$rootDir = '$rootDir'; `$cp = [System.IO.File]::ReadAllText(`"`$rootDir\tools\maven_cp.txt`"); `$cp2 = [System.IO.File]::ReadAllText(`"`$rootDir\tools\classpath.txt`"); `$full = 'storm-topology\target\clickstream-storm-1.0-SNAPSHOT.jar;' + `$cp.Trim() + ';' + `$cp2.Trim(); Set-Location `$rootDir; java -cp `$full com.huit.clickstream.ClickstreamTopology"
    Start-Process -FilePath "powershell.exe" -ArgumentList "-NoProfile -ExecutionPolicy Bypass -Command `"$stormScript`"" -WorkingDirectory $rootDir
    Start-Sleep -Seconds 3
    Write-Host "  [*] Storm Topology đã được khởi động." -ForegroundColor Green
} else {
    Write-Host "  [*] Storm Topology đang chạy sẵn." -ForegroundColor Green
}

Write-Host ""
Write-Host "=====================================================================" -ForegroundColor Green
Write-Host "  TẤT CẢ 4 DỊCH VỤ ĐÃ HOẠT ĐỘNG HOÀN HẢO!" -ForegroundColor Green
Write-Host "=====================================================================" -ForegroundColor Green
Write-Host "  - Sàn Mua Sắm E-Commerce : http://localhost:3000" -ForegroundColor White
Write-Host "  - Báo Cáo Benchmark ML   : http://localhost:3000/benchmark_charts.html" -ForegroundColor White
Write-Host "=====================================================================" -ForegroundColor Green
Write-Host ""

Start-Sleep -Seconds 1
Start-Process "http://localhost:3000"

