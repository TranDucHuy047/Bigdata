@echo off
chcp 65001 >nul
title BỘ SINH DỮ LIỆU CLICKSTREAM (SIMULATOR V2)

echo =====================================================================
echo  BỘ SINH SỰ KIỆN CLICKSTREAM TỰ ĐỘNG (3 LỚP ẨN: BUYER/BROWSER/ABANDONER)
echo =====================================================================
echo.

cd /d "%~dp0"
python data-generator\simulator_v2.py --mode normal --speed 1.0

pause

