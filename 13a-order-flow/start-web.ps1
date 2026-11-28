$ErrorActionPreference='Stop';$Root=Split-Path -Parent $MyInvocation.MyCommand.Path
if(-not(Test-Path "$Root\backend\.venv\Scripts\python.exe")){Write-Host 'Run setup.ps1 first.' -ForegroundColor Yellow;exit 1}
Start-Process powershell -ArgumentList '-NoExit','-Command',"Set-Location '$Root\backend'; & '.\.venv\Scripts\python.exe' run.py"
Start-Sleep -Seconds 2
Set-Location "$Root\frontend"
npm run dev
