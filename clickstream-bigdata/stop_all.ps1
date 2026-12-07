# -*- coding: utf-8 -*-
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$Host.UI.RawUI.WindowTitle = "Dung He thong Clickstream Big Data"

Write-Host "=====================================================================" -ForegroundColor Yellow
Write-Host "  ĐANG DỪNG CÁC TIẾN TRÌNH HỆ THỐNG CLICKSTREAM BIG DATA..." -ForegroundColor Yellow
Write-Host "=====================================================================" -ForegroundColor Yellow
Write-Host ""

# 1. Dừng Redis
Write-Host "[*] Dừng Redis Server..." -ForegroundColor Gray
Stop-Process -Name "redis-server" -Force -ErrorAction SilentlyContinue

# 2. Dừng Web Server (Port 3000)
Write-Host "[*] Dừng Web Server (Port 3000)..." -ForegroundColor Gray
$p3000 = Get-NetTCPConnection -LocalPort 3000 -State Listen -ErrorAction SilentlyContinue
if ($p3000) {
    Stop-Process -Id $p3000.OwningProcess -Force -ErrorAction SilentlyContinue
}

# 3. Dừng Kafka (Port 9092)
Write-Host "[*] Dừng Kafka Broker..." -ForegroundColor Gray
$p9092 = Get-NetTCPConnection -LocalPort 9092 -State Listen -ErrorAction SilentlyContinue
if ($p9092) {
    Stop-Process -Id $p9092.OwningProcess -Force -ErrorAction SilentlyContinue
}

# 4. Dừng Storm Topology
Write-Host "[*] Dừng Apache Storm Speed Layer..." -ForegroundColor Gray
Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -like "*ClickstreamTopology*" -or $_.CommandLine -like "*kafka-kraft*" } | ForEach-Object {
    Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue
}

Write-Host ""
Write-Host "=====================================================================" -ForegroundColor Green
Write-Host "  ĐÃ DỪNG TOÀN BỘ CÁC DỊCH VỤ THÀNH CÔNG!" -ForegroundColor Green
Write-Host "=====================================================================" -ForegroundColor Green
Write-Host ""

