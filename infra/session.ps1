# Lệnh cũ, giữ để tương thích; bật/tắt từng luồng riêng dùng infra\bus.ps1 (xem "Danh sách cú pháp").
#   session.ps1 realtime | test   = bus.ps1: stream on, batch off, grafana on
#   session.ps1 batch             = bus.ps1: stream off, batch on, grafana on
#   session.ps1 off | status      = bus.ps1 off | status
param([ValidateSet('realtime', 'batch', 'test', 'off', 'status')][string]$Mode = 'status')
$bus = Join-Path $PSScriptRoot 'bus.ps1'
switch ($Mode) {
    { $_ -in 'realtime', 'test' } { & $bus -Preset realtime }
    'batch' { & $bus -Preset batch }
    default { & $bus $Mode }
}
