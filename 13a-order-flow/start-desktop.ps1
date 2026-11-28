$ErrorActionPreference='Stop'
$Root=Split-Path -Parent $MyInvocation.MyCommand.Path
if(-not(Test-Path "$Root\backend\.venv\Scripts\python.exe")){Write-Host 'Run setup.ps1 first.' -ForegroundColor Yellow;exit 1}
if(-not(Test-Path "$Root\frontend\node_modules\electron\dist\electron.exe")){Write-Host 'Run setup.ps1 first to install the desktop runtime.' -ForegroundColor Yellow;exit 1}
Set-Location "$Root\frontend"
npm run electron
