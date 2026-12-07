@echo off
rem Pacer 生产配置重启脚本（手工修复版，无引号路径）
cd /d C:\Users\ASUS\Desktop\workspace\pacer
set PACER_HOST=127.0.0.1
set PACER_PORT=6020
set PACER_ENGINE_BASE=http://127.0.0.1:6017
set PACER_MAX_IN_FLIGHT=16
set PACER_PACE_MS=100
set PACER_AGING_SECONDS=60
C:\Users\ASUS\AppData\Local\Programs\Python\Python311\python.exe -m pacer >> C:\Users\ASUS\Desktop\workspace\pacer\evidence\durability\pacer-stdout.log 2>> C:\Users\ASUS\Desktop\workspace\pacer\evidence\durability\pacer-stderr.log
