# Bật/tắt từng luồng của hệ thống BusDelay. Gõ được ở bất kỳ thư mục nào trong PowerShell:
#   powershell -ExecutionPolicy Bypass -File "D:\Document_from_C\2026.1\BigData\BigData_BusDelay\infra\bus.ps1" <lệnh>
# Lệnh:
#   status                    xem luồng nào đang bật, RAM đang dùng
#   collector on | off        bộ thu dữ liệu MBTA về D:\bus_data (Task Scheduler, chạy trên Windows)
#   stream on | off [-Force]  xử lý thời gian thực: Kafka, Kafka Connect, forwarder, Spark Streaming.
#                             Trước khi mở: tự nạp lịch chạy mới và tính bù dữ liệu đã thu lúc stream tắt (như catchup);
#                             lỗi thì không mở stream (-Force: vẫn mở)
#   catchup                   luồng tính bù chạy riêng: nạp lịch chạy mới + tính bù, hiện tiến độ, xong tự tắt
#   batch on | off [-Force]   Airflow (tự chạy các job Spark batch theo lịch)
#   grafana on | off          giao diện Grafana http://localhost:3000
#   off                       tắt hết phần chạy trong WSL2 (trả toàn bộ RAM); bộ thu dữ liệu không bị ảnh hưởng
# stream và batch không bật cùng lúc (không đủ RAM). Tắt luồng cuối cùng thì tự tắt hẳn WSL2.
param(
    [Parameter(Position = 0)][ValidateSet('status', 'collector', 'stream', 'batch', 'grafana', 'catchup', 'off')][string]$What = 'status',
    [Parameter(Position = 1)][ValidateSet('on', 'off', '')][string]$Action = '',
    [switch]$Force,
    [ValidateSet('', 'realtime', 'batch')][string]$Preset = ''   # dùng bởi session.ps1
)
$ErrorActionPreference = 'Stop'
$env:WSL_UTF8 = 1
$distro = if ((wsl.exe -l -q) -contains 'BusDelay') { 'BusDelay' } else { 'Ubuntu-24.04' }   # setup.ps1 cài vào BusDelay
$task = 'BusDelay Collector'
$pidFile = Join-Path $env:LOCALAPPDATA 'busdelay-keepalive.pid'
$win = Split-Path $PSScriptRoot -Parent
$repo = '/mnt/' + $win.Substring(0, 1).ToLower() + ($win.Substring(2) -replace '\\', '/')   # D:\a -> /mnt/d/a

function Fail([string]$msg) { Write-Host $msg -ForegroundColor Red; exit 1 }
function Test-Wsl { (wsl.exe -l --running -q) -contains $distro }
# WSL in ra UTF-8 (WSL_UTF8=1), nhưng PowerShell mặc định đọc output của chương trình theo bảng mã OEM (437) làm hỏng
# chữ Việt ("tiến độ" -> "tiß║┐n ─æß╗Ö"): đọc theo UTF-8 trong lúc gọi rồi trả lại như cũ
function Invoke-Bus([string]$cmd) {
    $old = [Console]::OutputEncoding
    [Console]::OutputEncoding = [Text.Encoding]::UTF8
    try { wsl.exe -d $distro -u root -- sh -c "cd '$repo' && sh infra/bus.sh $cmd" }
    finally { [Console]::OutputEncoding = $old }
}
function Stop-KeepAlive {
    if (Test-Path $pidFile) {
        Get-Process -Id ([int](Get-Content $pidFile)) -ErrorAction SilentlyContinue | Where-Object Name -eq 'wsl' | Stop-Process
        Remove-Item $pidFile -ErrorAction SilentlyContinue
    }
}
# WSL2 tự tắt khi không còn lệnh nào dùng nó: giữ một tiến trình ẩn, đồng thời mở Grafana (3000) và Airflow (8080)
function Start-KeepAlive {
    Stop-KeepAlive
    $f = 'while true; do kubectl -n busdelay port-forward svc/{0} {1}:{1} >/dev/null 2>&1; sleep 3; done'
    $loop = ($f -f 'grafana', 3000) + ' & ' + ($f -f 'airflow-api-server', 8080)
    $p = Start-Process wsl.exe -ArgumentList "-d $distro -u root -- sh -c `"$loop`"" -WindowStyle Hidden -PassThru
    $p.Id | Set-Content $pidFile
}
function Stop-All {
    # đưa mọi thành phần về 0 trước khi tắt: lần bật sau k3s không khởi động lại những gì không cần
    if (Test-Wsl) { Invoke-Bus 'apply 0 0 0' | Out-Null }
    Stop-KeepAlive
    wsl.exe --shutdown | Out-Null
    'Đã tắt hết phần chạy trong WSL2, RAM đã trả cho Windows. Bộ thu dữ liệu: ' + (Get-ScheduledTask -TaskName $task).State
}
function Set-Flows([int]$s, [int]$b, [int]$g) {
    if ($s + $b + $g -eq 0) { return Stop-All }
    Start-KeepAlive   # cũng làm WSL2 bật lên nếu đang tắt
    Invoke-Bus "apply $s $b $g"
    '--- Đang bật: ' + (@(if ($s) { 'stream' }; if ($b) { 'batch' }; if ($g) { 'grafana' }) -join ', ')
    if ($g) { 'Grafana:  http://localhost:3000/d/busdelay-realtime (thời gian thực), http://localhost:3000/d/busdelay-reports (báo cáo)' }
    if ($b) { 'Airflow:  http://localhost:8080 (tài khoản admin, mật khẩu AIRFLOW_ADMIN_PASSWORD trong infra\secrets.local.env)' }
}

# Luồng tính bù (quyết định 14/12): nạp lịch chạy mới rồi tính bù phần dữ liệu bộ thu stream chưa xử lý; in tiến độ.
function Invoke-Catchup {
    Start-KeepAlive   # bật WSL2 nếu đang tắt
    Invoke-Bus 'catchup' | ForEach-Object {
        $c = if ($_ -like '`[cảnh báo*') { 'Yellow' } elseif ($_ -like '`[lỗi*') { 'Red' } elseif ($_ -like '`[xong*') { 'Green' } else { 'Gray' }
        Write-Host $_ -ForegroundColor $c
    }
    return ($LASTEXITCODE -eq 0)
}

if ($Preset -eq 'realtime') { return Set-Flows 1 0 1 }
if ($Preset -eq 'batch') { return Set-Flows 0 1 1 }

switch ($What) {
    'off' { return Stop-All }
    'status' {
        $t = Get-ScheduledTask -TaskName $task -ErrorAction SilentlyContinue
        'Bộ thu dữ liệu: ' + $(if ($t) { "$($t.State)" } else { 'chưa cài' }) + '  (Running = đang chạy, Disabled = đã tắt)'
        if (Test-Wsl) {
            $f = (Invoke-Bus 'flags') -split ' '
            'Luồng: stream=' + ('tắt', 'BẬT')[[int]$f[0]] + ', batch=' + ('tắt', 'BẬT')[[int]$f[1]] + ', grafana=' + ('tắt', 'BẬT')[[int]$f[2]]
            Invoke-Bus 'status'
        } else { 'WSL2 đang tắt: stream, batch, grafana đều tắt.' }
        $v = Get-Process vmmemWSL -ErrorAction SilentlyContinue
        if ($v) { 'RAM Windows cấp cho WSL2 (vmmemWSL): ' + [int]($v.WorkingSet64 / 1MB) + ' MB' }
        return
    }
    'collector' {
        if ($Action -eq 'on') { Enable-ScheduledTask -TaskName $task | Out-Null; Start-ScheduledTask -TaskName $task; 'Đã bật bộ thu dữ liệu (tự chạy lại mỗi lần đăng nhập).' }
        elseif ($Action -eq 'off') {
            Stop-ScheduledTask -TaskName $task; Disable-ScheduledTask -TaskName $task | Out-Null
            'Đã tắt bộ thu dữ liệu (không tự chạy lại khi đăng nhập). Dữ liệu MBTA trong thời gian tắt sẽ bị mất, không lấy lại được.'
        } else { Fail 'Dùng: collector on | off' }
        return
    }
}
$cur = if (Test-Wsl) { (Invoke-Bus 'flags') -split ' ' | ForEach-Object { [int]$_ } } else { 0, 0, 0 }
$s, $b, $g = $cur
if ($What -eq 'catchup') {
    if ($s) { Fail 'Stream đang bật: dữ liệu đang được xử lý trực tiếp, không có gì để tính bù.' }
    $ok = Invoke-Catchup
    Set-Flows $s $b $g | Out-Null   # đưa kho dữ liệu về đúng trạng thái các luồng (tắt hẳn nếu không còn luồng nào)
    if (-not $ok) { Fail 'Tính bù chưa xong (xem dòng [lỗi] ở trên). Chạy lại lệnh catchup sẽ làm tiếp từ chỗ đã dừng.' }
    return 'Tính bù xong.' + $(if ($s + $b + $g -eq 0) { ' Đã tắt hẳn WSL2 vì không còn luồng nào bật.' } else { '' })
}
if ($Action -eq '') { Fail "Dùng: $What on | off" }
$v = [int]($Action -eq 'on')
switch ($What) {
    'stream' {
        if ($v -and $b) { Fail 'Đang bật batch. Không đủ RAM chạy cùng stream: tắt batch trước (bus.ps1 batch off).' }
        if ($v -and -not $s) {
            'Trước khi mở stream: kiểm tra lịch chạy và tính bù dữ liệu đã thu lúc stream tắt...'
            if (-not (Invoke-Catchup) -and -not $Force) {
                Fail 'Chưa tính bù xong nên chưa mở stream (để dữ liệu hiển thị đều chính xác). Chạy lại lệnh, hoặc thêm -Force để vẫn mở.'
            }
        }
        $s = $v
    }
    'batch' {
        if ($v -and $s) { Fail 'Đang bật stream. Không đủ RAM chạy cùng batch: tắt stream trước (bus.ps1 stream off).' }
        if (-not $v -and $b -and -not $Force -and [int](Invoke-Bus 'jobs') -gt 0) {
            Fail 'Đang có job Spark batch chạy dở: tắt bây giờ có thể để bảng báo cáo trống. Đợi xong (xem bằng status) hoặc thêm -Force.'
        }
        $b = $v
    }
    'grafana' { $g = $v }
}
Set-Flows $s $b $g
