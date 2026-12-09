param(
    [string]$DefaultServerUrl = "https://stream.example.com:48003/agent",
    [string]$ApolloInstallerPath = "$env:USERPROFILE\Downloads\Apollo-0.4.6.exe",
    [string]$OutputDir = "d:\project\Tools\moonlight-web-stream"
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot

if (-not (Test-Path -LiteralPath $ApolloInstallerPath)) {
    throw "Khong tim thay bo cai Apollo tai: $ApolloInstallerPath"
}

$isccCandidates = @(
    "$env:LOCALAPPDATA\Programs\Inno Setup 6\ISCC.exe",
    "C:\Program Files (x86)\Inno Setup 6\ISCC.exe",
    "C:\Program Files\Inno Setup 6\ISCC.exe"
)
$iscc = $isccCandidates | Where-Object { Test-Path -LiteralPath $_ } | Select-Object -First 1
if (-not $iscc) {
    $cmd = Get-Command ISCC.exe -ErrorAction SilentlyContinue
    if ($cmd) { $iscc = $cmd.Source }
}
if (-not $iscc) {
    throw "Chua cai Inno Setup 6 (khong tim thay ISCC.exe)."
}

Push-Location $RepoRoot
try {
    $env:RUSTUP_TOOLCHAIN = "stable-x86_64-pc-windows-gnu"
    $wingetMingw = "C:\Users\MSI\AppData\Local\Microsoft\WinGet\Packages\BrechtSanders.WinLibs.POSIX.UCRT_Microsoft.Winget.Source_8wekyb3d8bbwe\mingw64\bin"
    if (Test-Path -LiteralPath $wingetMingw) {
        $env:PATH = "$env:USERPROFILE\.cargo\bin;$wingetMingw;$env:PATH"
    }

    cargo build --release --bin ml-agent
    if ($LASTEXITCODE -ne 0) {
        throw "cargo build ml-agent that bai ($LASTEXITCODE)"
    }

    $agentExe = Join-Path $RepoRoot "target\release\ml-agent.exe"
    $issPath = Join-Path $PSScriptRoot "MoonlightAgent.iss"
    New-Item -ItemType Directory -Force -Path $OutputDir | Out-Null

    & $iscc `
        "/DDefaultServerUrl=$DefaultServerUrl" `
        "/DApolloInstallerPath=$ApolloInstallerPath" `
        "/DAgentExePath=$agentExe" `
        "/DOutputDir=$OutputDir" `
        $issPath
    if ($LASTEXITCODE -ne 0) {
        throw "ISCC.exe that bai ($LASTEXITCODE)"
    }
}
finally {
    Pop-Location
}

Write-Output "BUILD_INSTALLER_OK=$(Join-Path $OutputDir 'MoonlightAgent-Setup.exe')"
