# Vapi2 Windows: Docker + SIP check (UTF-8: save this file as UTF-8 with BOM in VS Code if Cyrillic breaks)
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host ""
Write-Host '========== Vapi2: check .env ==========' -ForegroundColor Cyan
if (-not (Test-Path -LiteralPath '.env')) {
    Write-Host 'No .env file' -ForegroundColor Red
    Write-Host 'Run:  copy .env.example .env'
    Write-Host 'Then edit .env: SIP_LOGIN, SIP_PASSWORD, OPENAI_API_KEY, ARI_PASSWORD'
    exit 1
}

Write-Host '.env found.' -ForegroundColor Green

Write-Host ""
Write-Host '========== Docker ==========' -ForegroundColor Cyan
try {
    docker version | Out-Host
} catch {
    Write-Host 'Docker is not running. Start Docker Desktop.' -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host '========== Build Asterisk (first time is slower) ==========' -ForegroundColor Cyan
docker compose build asterisk
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host ""
Write-Host '========== Start all services ==========' -ForegroundColor Cyan
docker compose up -d --build
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host ""
Write-Host 'Wait 10 seconds for Asterisk...' -ForegroundColor Yellow
Start-Sleep -Seconds 10

Write-Host ""
Write-Host '========== Zadarma SIP registration ==========' -ForegroundColor Cyan
Write-Host 'Status must be Registered, not Rejected. See QUICKSTART-RU.md' -ForegroundColor Yellow
Write-Host ""
docker exec vapi2-asterisk asterisk -rx "pjsip show registrations" 2>&1 | Out-Host

Write-Host ""
Write-Host '========== Done ==========' -ForegroundColor Green
Write-Host 'Call page:   http://localhost:8765/' -ForegroundColor White
Write-Host 'Health:      http://localhost:8765/health' -ForegroundColor White
Write-Host 'Logs:        docker compose logs -f' -ForegroundColor Gray
Write-Host ""
