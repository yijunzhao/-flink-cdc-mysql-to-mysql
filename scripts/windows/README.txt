Windows 包装器目录说明

本目录用于在不进入 Cygwin 终端的情况下，直接从 Windows CMD / PowerShell 调用 Cygwin Bash 脚本。

默认依赖：
- Cygwin Bash：C:\cygwin64\bin\bash.exe

当前提供：
- submit-local.bat
- submit-remote.bat
- start-local.bat
- stop-local.bat
- status-local.bat
- invoke-cygwin.ps1

说明：
- .bat 适合双击或 CMD 调用
- .ps1 适合 PowerShell 调用和二次封装
