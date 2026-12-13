# Bật/tắt phiên làm việc của cụm (chạy trên Windows):
#   powershell -ExecutionPolicy Bypass -File infra\session.ps1 realtime   # phát triển, demo trực tiếp
#   powershell -ExecutionPolicy Bypass -File infra\session.ps1 batch      # phân tích lịch sử (tắt Kafka)
#   powershell -ExecutionPolicy Bypass -File infra\session.ps1 test       # như realtime, dùng khi thử tải
#   powershell -ExecutionPolicy Bypass -File infra\session.ps1 off        # tắt hẳn WSL2, trả RAM cho Windows
#   powershell -ExecutionPolicy Bypass -File infra\session.ps1 status
# Bộ thu dữ liệu (Task Scheduler) chạy độc lập, không bị ảnh hưởng.
# WSL2 tự tắt khi không có lệnh nào dùng nó, nên khi bật phiên script giữ một tiến trình chạy ẩn: vòng lặp port-forward
# Grafana ra http://localhost:3000 (tự nối lại nếu pod Grafana khởi động lại). Tiến trình này vừa giữ WSL2 sống.
param([ValidateSet('realtime', 'batch', 'test', 'off', 'status')][string]$Mode = 'status')
$ErrorActionPreference = 'Stop'
$env:WSL_UTF8 = 1
$distro = 'Ubuntu-24.04'
$pidFile = Join-Path $env:LOCALAPPDATA 'busdelay-keepalive.pid'
# D:\a\b -> /mnt/d/a/b (tự đổi, vì gọi wslpath sẽ làm WSL2 bật lên)
$win = Split-Path $PSScriptRoot -Parent
$repo = '/mnt/' + $win.Substring(0, 1).ToLower() + ($win.Substring(2) -replace '\\', '/')

function Get-KeepAlive {
    if (Test-Path $pidFile) { Get-Process -Id ([int](Get-Content $pidFile)) -ErrorAction SilentlyContinue | Where-Object Name -eq 'wsl' }
}

switch ($Mode) {
    'off' {
        $p = Get-KeepAlive; if ($p) { Stop-Process -Id $p.Id }
        Remove-Item $pidFile -ErrorAction SilentlyContinue
        wsl.exe --shutdown | Out-Null   # tắt cả máy ảo WSL2 để trả RAM ngay (--terminate để máy ảo nằm lại thêm một lúc)
        'Đã tắt cụm (WSL2). Bộ thu dữ liệu vẫn chạy. Bật lại: session.ps1 realtime'
    }
    'status' {
        if ((wsl.exe -l --running) -match $distro) { wsl.exe -d $distro -u root -- sh -c "cd '$repo' && sh infra/session.sh status" }
        else { 'Cụm đang tắt.' }
        if (Get-KeepAlive) { 'Đang giữ WSL2 chạy (phiên đang bật).' }
    }
    default {
        if (-not (Get-KeepAlive)) {
            $loop = 'while true; do kubectl -n busdelay port-forward svc/grafana 3000:3000 >/dev/null 2>&1; sleep 3; done'
            $p = Start-Process wsl.exe -ArgumentList "-d $distro -u root -- sh -c `"$loop`"" -WindowStyle Hidden -PassThru
            $p.Id | Set-Content $pidFile
        }
        wsl.exe -d $distro -u root -- sh -c "cd '$repo' && sh infra/session.sh $Mode"
        'Grafana: http://localhost:3000 (tài khoản admin, mật khẩu GRAFANA_ADMIN_PASSWORD trong infra\secrets.local.env)'
    }
}
