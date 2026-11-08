# Локальный запуск без Docker (Windows): 4 вычислительных узла + модуль.
#   powershell -ExecutionPolicy Bypass -File scripts\start-local.ps1 [-Threads 2]
# Ctrl+C останавливает модуль и все узлы.
param([int]$Threads = 2, [int[]]$Ports = @(9001, 9002, 9003, 9004))

$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$workers = @()
try {
    foreach ($port in $Ports) {
        $workers += Start-Process -PassThru -NoNewWindow -FilePath "python" `
            -ArgumentList "worker\worker.py --port $port --threads $Threads --name node-$port"
        Write-Host "Узел запущен на порту $port" -ForegroundColor Green
    }
    Write-Host "Узлы калибруются (несколько секунд), модуль подключится к ним автоматически." -ForegroundColor Yellow
    Write-Host "Тест в другом окне:  go run ./cmd/loadtest" -ForegroundColor Cyan
    go run ./module -config config.json
}
finally {
    $workers | ForEach-Object { if (-not $_.HasExited) { Stop-Process -Id $_.Id -Force } }
    Write-Host "Узлы остановлены."
}
