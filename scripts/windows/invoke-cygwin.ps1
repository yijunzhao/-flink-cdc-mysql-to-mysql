param(
    [Parameter(Mandatory = $true)]
    [string]$RepoPath,

    [Parameter(Mandatory = $true)]
    [string]$ScriptPath,

    [string]$EnvFile = "",

    [string]$Mode = "",

    [string]$CygwinBash = "C:\cygwin64\bin\bash.exe"
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path $CygwinBash)) {
    throw "未找到 Cygwin Bash：$CygwinBash"
}

if (-not (Test-Path $RepoPath)) {
    throw "未找到项目目录：$RepoPath"
}

function Convert-ToCygwinPath {
    param([string]$WindowsPath)

    $fullPath = [System.IO.Path]::GetFullPath($WindowsPath)
    $normalized = $fullPath -replace '\\', '/'
    if ($normalized -match '^([A-Za-z]):/(.*)$') {
        $drive = $matches[1].ToLower()
        $rest = $matches[2]
        return "/cygdrive/$drive/$rest"
    }
    return $normalized
}

$repoCygwinPath = Convert-ToCygwinPath $RepoPath

$commandParts = @("cd ""$repoCygwinPath""")
$scriptInvoke = "bash ""$ScriptPath"""
if ($EnvFile -ne "") {
    $scriptInvoke += " ""$EnvFile"""
}
if ($Mode -ne "") {
    $scriptInvoke += " ""$Mode"""
}
$commandParts += $scriptInvoke

$bashCommand = ($commandParts -join " && ")
Write-Host "[INFO] 调用 Cygwin 命令：$bashCommand"
& $CygwinBash -lc $bashCommand
exit $LASTEXITCODE
