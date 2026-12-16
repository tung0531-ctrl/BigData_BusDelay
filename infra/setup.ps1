# Cài bản đầy đủ của BusDelay trên một máy Windows mới bằng một lệnh, rồi bật xem trực tiếp:
#   powershell -ExecutionPolicy Bypass -File infra\setup.ps1
# Chạy lại nhiều lần không sao: lần sau làm tiếp phần còn thiếu. Gỡ: xem infra\README.md.
$ErrorActionPreference = 'Stop'
$env:WSL_UTF8 = 1
[Console]::OutputEncoding = [Text.Encoding]::UTF8
$repo = Split-Path $PSScriptRoot -Parent
function Fail([string]$msg) { Write-Host $msg -ForegroundColor Red; exit 1 }

# ---- máy có đủ điều kiện không: báo mọi thứ còn thiếu trong một lần
$missing = @()
$ram = (Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB
if ($ram -lt 14) { $missing += "- Cần máy 16 GB RAM, máy này có $([int]$ram) GB. Hãy dùng gói xem thử: demo\README.md" }
cmd /c 'wsl.exe --status >nul 2>nul'
if ($LASTEXITCODE) { $missing += '- Chưa có WSL2. Mở PowerShell bằng "Run as administrator", chạy:  wsl --install --no-distribution  rồi khởi động lại máy' }
if (-not (Get-Command py -ErrorAction SilentlyContinue)) { $missing += '- Chưa có Python. Chạy:  winget install Python.Python.3.13  rồi mở cửa sổ PowerShell mới' }
$task = Get-ScheduledTask -TaskName 'BusDelay Collector' -ErrorAction SilentlyContinue
$distros = @(cmd /c 'wsl.exe -l -q 2>nul')
if ($LASTEXITCODE) { $distros = @() }   # chưa có bản Linux nào: lệnh trên in ra lời nhắn chứ không phải tên
# máy đã dựng tay trước đây: k3s nằm trong Ubuntu-24.04, cập nhật tại chỗ
$distro = 'BusDelay'
if ($distros -notcontains $distro -and $distros -contains 'Ubuntu-24.04') {
    wsl.exe -d Ubuntu-24.04 -u root -- test -x /usr/local/bin/k3s
    if ($LASTEXITCODE -eq 0) { $distro = 'Ubuntu-24.04' }
}
$disk = Get-Volume | Where-Object { $_.DriveType -eq 'Fixed' -and $_.DriveLetter } | Sort-Object SizeRemaining -Descending | Select-Object -First 1
if ($distros -notcontains $distro -and $disk.SizeRemaining -lt 40GB) { $missing += "- Cần 40 GB ổ đĩa trống, ổ trống nhất ($($disk.DriveLetter):) còn $([int]($disk.SizeRemaining / 1GB)) GB" }
if ($missing) { Fail ("Chưa cài được, máy còn thiếu:`n" + ($missing -join "`n") + "`nXong thì chạy lại lệnh này.") }

# ---- RAM cho WSL2 (mặc định chỉ một nửa máy, không đủ cho stream)
$cfg = Join-Path $env:USERPROFILE '.wslconfig'
if (-not (Test-Path $cfg)) {
    "[wsl2]`r`nmemory=10GB`r`nswap=8GB" | Set-Content $cfg -Encoding ascii
    if (Get-Process vmmemWSL -ErrorAction SilentlyContinue) { Fail 'Đã đặt RAM cho WSL2 là 10 GB. WSL2 đang chạy việc khác: lưu lại, chạy  wsl --shutdown  rồi chạy lại lệnh này.' }
} elseif (-not (Select-String -Path $cfg -Pattern '^\s*memory\s*=' -Quiet)) {
    Write-Host "Lưu ý: $cfg chưa đặt memory. Stream cần khoảng 8 GB, nên thêm dòng memory=10GB dưới [wsl2]." -ForegroundColor Yellow
}

if ($distros -notcontains $distro) {
    "Tạo bản Ubuntu riêng '$distro' trên ổ $($disk.DriveLetter):"
    wsl.exe --install Ubuntu-24.04 --name $distro --location "$($disk.DriveLetter):\WSL\$distro" --no-launch --web-download
    if ($LASTEXITCODE) { Fail 'Không tạo được bản Ubuntu. Thử  wsl --update  rồi chạy lại lệnh này.' }
}

# ---- bộ thu dữ liệu (chạy trên Windows): giữ thư mục cũ nếu đã cài
if ($task) { $data = [regex]::Match($task.Actions[0].Arguments, '--root "([^"]+)"').Groups[1].Value }
else {
    $data = "$($disk.DriveLetter):\bus_data"
    & (Join-Path $repo 'collector\install_task.ps1') -Root $data
}

$inWsl = { param($p) (wsl.exe -d $distro -u root -- wslpath -a ($p -replace '\\', '/')).Trim() }
wsl.exe -d $distro -u root --cd $repo -- bash infra/setup.sh (& $inWsl $data)
if ($LASTEXITCODE) { Fail 'Cài chưa xong (xem dòng cuối ở trên). Chạy lại lệnh này sẽ làm tiếp.' }

& (Join-Path $PSScriptRoot 'bus.ps1') stream on
'Tài khoản Grafana: admin, mật khẩu ở dòng GRAFANA_ADMIN_PASSWORD trong infra\secrets.local.env'
'Tắt khi không dùng (trả RAM):  powershell -ExecutionPolicy Bypass -File infra\bus.ps1 off'
