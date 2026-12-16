# Đăng ký bộ thu dữ liệu chạy nền mỗi khi đăng nhập Windows, rồi chạy ngay. Không cần quyền admin.
# Dữ liệu mặc định nằm ở thư mục bus_data trên ổ chứa repo; đổi chỗ khác: -Root <thư mục>
# Gỡ: Unregister-ScheduledTask -TaskName 'BusDelay Collector' -Confirm:$false
param([string]$Root = (Join-Path (Split-Path $PSScriptRoot -Qualifier) '\bus_data'), [string]$TaskName = 'BusDelay Collector')
$ErrorActionPreference = 'Stop'

$python = (& py -c "import sys; print(sys.executable)").Trim()
$pythonw = Join-Path (Split-Path $python) 'pythonw.exe'   # chạy không hiện cửa sổ
$script = Join-Path $PSScriptRoot 'collector.py'
New-Item -ItemType Directory -Force $Root | Out-Null

$action = New-ScheduledTaskAction -Execute $pythonw -Argument "`"$script`" --root `"$Root`"" -WorkingDirectory $PSScriptRoot
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable `
    -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Force `
    -Description "Thu dữ liệu xe buýt MBTA vào $Root (dự án BigData_BusDelay)" | Out-Null
Start-ScheduledTask -TaskName $TaskName
"Đã đăng ký và chạy '$TaskName'. Dữ liệu: $Root, trạng thái: $Root\status.json"
