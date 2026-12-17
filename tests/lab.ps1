# Cụm 3 máy ảo VirtualBox để thử mất máy. Dùng: powershell -ExecutionPolicy Bypass -File tests\lab.ps1 on | off | status
# Máy: busdelay-n1 (k3s server), busdelay-n2, busdelay-n3 (agent); mạng host-only 192.168.56.11–13.
# Cần tắt WSL2 trước (infra\bus.ps1 off): 3 máy cùng WSL2 vượt quá 16 GB RAM.
param([Parameter(Position = 0)][ValidateSet('on', 'off', 'status')][string]$What = 'status')
$vb = Join-Path $env:ProgramFiles 'Oracle\VirtualBox\VBoxManage.exe'
$vms = 'busdelay-n1', 'busdelay-n2', 'busdelay-n3'
$run = & $vb list runningvms
foreach ($v in $vms) {
    $up = [bool]($run -match $v)
    if ($What -eq 'on' -and -not $up) { & $vb startvm $v --type headless | Out-Null }
    if ($What -eq 'off' -and $up) { & $vb controlvm $v acpipowerbutton 2>$null | Out-Null }
}
if ($What -eq 'off') { for ($i = 0; $i -lt 60 -and ((& $vb list runningvms) -match 'busdelay-n'); $i++) { Start-Sleep 2 } }
$run = & $vb list runningvms
foreach ($v in $vms) { '{0}: {1}' -f $v, $(if ($run -match $v) { 'đang chạy' } else { 'tắt' }) }
