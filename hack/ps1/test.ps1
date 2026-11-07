#requires -Version 5.1
<#
.SYNOPSIS
  跑测试。envtest 只能在 Linux/macOS 上跑，所以真正执行在 WSL 里。

.DESCRIPTION
  为什么不在 Windows 跑：controller-runtime v0.25.0 的 pkg/internal/testing/process/signal_windows.go
  和 signal_unix.go 里的包级变量 signalProcess 在 Windows 构建下重复声明，
  envtest 包在 Windows 上根本编译不过（`go vet ./...` 直接报
  "signalProcess redeclared in this block"）。这是上游问题，不是本工程的。

  所以这个脚本做两件事：
    1. 没有 -Linux 时，直接把命令转发进 WSL 跑 test.ps1 -Linux，省得记两条命令；
    2. -Linux 时执行：setup-envtest 准备 KUBEBUILDER_ASSETS，然后 go test。

.PARAMETER SkipEnvtest
  只跑不需要 envtest 的纯单测（capacity / pod / analyze 这些纯函数包）。

.PARAMETER Distro
  WSL 发行版，默认 Ubuntu-24.04。

.EXAMPLE
  pwsh -File .\hack\ps1\test.ps1
  pwsh -File .\hack\ps1\test.ps1 -SkipEnvtest
#>
[CmdletBinding()]
param(
    [switch]$SkipEnvtest,
    [switch]$Linux,
    [string]$Distro = "Ubuntu-24.04",
    [string]$ProjectDir = ""
)

$ErrorActionPreference = "Stop"

if (-not $ProjectDir) {
    $ProjectDir = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
}

# ---- Windows 侧：转发到 WSL -------------------------------------------------
if (-not $Linux) {
    if (-not (Get-Command wsl -ErrorAction SilentlyContinue)) {
        Write-Host "[FAIL] wsl not found; envtest needs a Linux host" -ForegroundColor Red
        exit 1
    }
    # 把 D:\... 换成 /mnt/d/...
    $drive = $ProjectDir.Substring(0, 1).ToLower()
    $rest = $ProjectDir.Substring(2).Replace("\", "/")
    $wslDir = "/mnt/$drive$rest"
    $skip = if ($SkipEnvtest) { " -SkipEnvtest" } else { "" }
    Write-Host "forwarding to WSL ($Distro): $wslDir" -ForegroundColor Cyan
    $inner = "pwsh -NoProfile -File '$wslDir/hack/ps1/test.ps1' -Linux -ProjectDir '$wslDir'$skip"
    # WSL 里不一定装了 pwsh，退回 bash 直接调
    & wsl -d $Distro -- bash -lc "cd '$wslDir' && bash ./hack/bash/test.sh$($(if ($SkipEnvtest) {' --skip-envtest'} else {''}))"
    exit $LASTEXITCODE
}

# ---- Linux 侧：真的跑测试 ----------------------------------------------------
Push-Location $ProjectDir
try {
    Write-Host "=== test in $ProjectDir ===" -ForegroundColor Cyan

    $assets = ""
    if (-not $SkipEnvtest) {
        $se = (Get-Command setup-envtest -ErrorAction SilentlyContinue)
        if (-not $se) { $se = Join-Path $HOME "go/bin/setup-envtest" }
        if (-not (Test-Path $se)) {
            Write-Host "[FAIL] setup-envtest not found; install: go install sigs.k8s.io/controller-runtime/tools/setup-envtest@latest" -ForegroundColor Red
            exit 1
        }
        $assets = (& $se use 1.34.x --bin-dir ./bin/k8s -p path 2>$null | Select-Object -First 1).Trim()
        if (-not $assets) {
            Write-Host "[FAIL] setup-envtest returned no path" -ForegroundColor Red
            exit 1
        }
        Write-Host "KUBEBUILDER_ASSETS=$assets" -ForegroundColor Green
        $env:KUBEBUILDER_ASSETS = $assets
    }

    $pkgs = @(& go list ./... | Where-Object { $_ -notmatch "/test/e2e" })
    if ($SkipEnvtest) {
        $pkgs = $pkgs | Where-Object { $_ -notmatch "internal/controller|internal/webhook" }
    }

    & go test $pkgs -count=1
    exit $LASTEXITCODE
}
finally {
    Pop-Location
}
