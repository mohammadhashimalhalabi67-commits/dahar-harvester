$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$python = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if (-not (Test-Path $python)) {
    $launcher = Get-Command py -ErrorAction SilentlyContinue
    if ($launcher) { & py -3.12 -m venv .venv }
    else { & python -m venv .venv }
    if ($LASTEXITCODE -ne 0) { throw 'Install Python 3.12 or newer and retry.' }
}
& $python -c "import sys; assert sys.version_info[:2] == (3,12), 'Python 3.12 required for this tested release'"
if ($LASTEXITCODE -ne 0) { throw 'Unsupported Python version.' }
& $python -m pip install -r requirements.lock.txt
if ($LASTEXITCODE -ne 0) { throw 'Dependency installation failed.' }
Write-Host 'Installed. Double-click start.bat. No desktop shortcuts or existing archive settings were changed.'
