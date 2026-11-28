$ErrorActionPreference = 'Stop'
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
$Backend = Join-Path $Root 'backend'
$Frontend = Join-Path $Root 'frontend'

if ($env:OS -ne 'Windows_NT') { throw 'Run this installer builder on Windows 10/11. It creates a native Windows .exe installer.' }
if (-not (Get-Command py -ErrorAction SilentlyContinue)) { throw 'Python 3.11+ is required. Install it from python.org and enable Add Python to PATH.' }
if (-not (Get-Command npm -ErrorAction SilentlyContinue)) { throw 'Node.js LTS is required. Install it from nodejs.org, then reopen PowerShell.' }

Write-Host '13A - preparing the Windows desktop installer...' -ForegroundColor Cyan
if (-not (Test-Path "$Backend\.venv\Scripts\python.exe")) { py -3 -m venv "$Backend\.venv" }
$Python = "$Backend\.venv\Scripts\python.exe"
& $Python -m pip install --upgrade pip
& $Python -m pip install -r "$Backend\requirements.txt" pyinstaller

Write-Host 'Building the bundled Python market-data engine...' -ForegroundColor Cyan
Set-Location $Backend
& $Python -m PyInstaller --noconfirm --clean --onefile --name 13a-backend --distpath "$Backend\dist" --workpath "$Backend\build" --specpath "$Backend" --hidden-import app.main --hidden-import keyring.backends.Windows --collect-all keyring --collect-all uvicorn --collect-all websockets --collect-all httpx --collect-all pydantic_settings run.py
if ($LASTEXITCODE -ne 0) { throw 'Python backend packaging failed.' }

Write-Host 'Preparing Electron desktop application...' -ForegroundColor Cyan
New-Item -ItemType Directory -Force "$Frontend\electron" | Out-Null
Copy-Item "$Root\desktop\main.cjs" "$Frontend\electron\main.cjs" -Force
Set-Location $Frontend
npm install
if ($LASTEXITCODE -ne 0) { throw 'npm install failed.' }
npm run build
if ($LASTEXITCODE -ne 0) { throw 'Frontend build failed.' }
npx electron-builder --win nsis
if ($LASTEXITCODE -ne 0) { throw 'Windows installer build failed.' }

$Installer = Get-ChildItem (Join-Path $Root 'release') -Filter '13A-Order-Flow-Setup-*.exe' | Sort-Object LastWriteTime -Descending | Select-Object -First 1
if (-not $Installer) { throw 'Build completed but the installer file was not found in the release folder.' }
Write-Host "SUCCESS: $($Installer.FullName)" -ForegroundColor Green
Write-Host 'Double-click the installer, complete setup, then launch 13A from the desktop shortcut or Start Menu.' -ForegroundColor Green
