$ErrorActionPreference = 'Stop'
$sourceRoot = $PSScriptRoot
$installRoot = Join-Path $env:USERPROFILE 'DaharHarvesterOSS'
if ((Test-Path $installRoot) -and ((Get-ChildItem $installRoot -Force | Measure-Object).Count -gt 0)) {
    throw "Installation folder already contains files: $installRoot. Choose an empty folder."
}
New-Item -ItemType Directory -Path $installRoot -Force | Out-Null
Get-ChildItem $sourceRoot -Force | Where-Object { $_.Name -notin @('.venv','.git','runtime','storage','.pytest_cache','__pycache__') -and $_.Name -notlike '*probe*.py' -and $_.Name -notlike 'inspect*.py' -and $_.Name -notlike 'patch*.py' } | Copy-Item -Destination $installRoot -Recurse
& (Join-Path $installRoot 'setup.ps1')
if ($LASTEXITCODE -ne 0) { throw 'Installation failed.' }
Write-Host "Installed at $installRoot. Double-click start.bat."
