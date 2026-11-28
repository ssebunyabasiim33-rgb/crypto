$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
Write-Host '13A Order Flow Terminal - setup' -ForegroundColor Cyan
if (-not (Get-Command py -ErrorAction SilentlyContinue)) { throw 'Python 3 is required. Install Python 3.11+ from python.org and enable Add Python to PATH.' }
if (-not (Get-Command npm -ErrorAction SilentlyContinue)) { throw 'Node.js LTS is required. Install it from nodejs.org, then reopen PowerShell.' }
Set-Location "$Root\backend"
if (-not (Test-Path '.venv')) { py -3 -m venv .venv }
& .\.venv\Scripts\python.exe -m pip install --upgrade pip
& .\.venv\Scripts\python.exe -m pip install -r requirements.txt
Set-Location "$Root\frontend"
npm install
Write-Host 'Setup complete. Run start-web.ps1 or start-desktop.ps1.' -ForegroundColor Green
