@echo off
pushd "%~dp0"
if not exist ".venv\Scripts\python.exe" (
  powershell.exe -NoProfile -ExecutionPolicy Bypass -File "setup.ps1"
  if errorlevel 1 (pause & exit /b 1)
)
".venv\Scripts\python.exe" -X utf8 -m harvester.launcher
if errorlevel 1 pause
popd
