@echo off
setlocal

set "SCRIPT_DIR=%~dp0"
for %%I in ("%SCRIPT_DIR%..\..") do set "REPO_DIR=%%~fI"
set "ENV_FILE=%~1"

if "%ENV_FILE%"=="" set "ENV_FILE=scripts/cygwin/flink-local.env"

powershell -NoProfile -ExecutionPolicy Bypass -File "%SCRIPT_DIR%invoke-cygwin.ps1" ^
  -RepoPath "%REPO_DIR%" ^
  -ScriptPath "scripts/cygwin/status-local.sh" ^
  -EnvFile "%ENV_FILE%"

exit /b %errorlevel%
