@echo off
setlocal

set "SCRIPT_DIR=%~dp0"
for %%I in ("%SCRIPT_DIR%..\..") do set "REPO_DIR=%%~fI"
set "ENV_FILE=%~1"
set "MODE=%~2"

if "%ENV_FILE%"=="" set "ENV_FILE=scripts/cygwin/flink-remote.env"

powershell -NoProfile -ExecutionPolicy Bypass -File "%SCRIPT_DIR%invoke-cygwin.ps1" ^
  -RepoPath "%REPO_DIR%" ^
  -ScriptPath "scripts/cygwin/submit-remote.sh" ^
  -EnvFile "%ENV_FILE%" ^
  -Mode "%MODE%"

exit /b %errorlevel%
