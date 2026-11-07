#requires -Version 5.1
<#
.SYNOPSIS
  一键验证：生成 -> 编译 -> vet -> 单测（可选含 envtest）-> CRD 体积检查。

.DESCRIPTION
  照 ENGINEERING-PLAN-skeleton.md 第 10 节的验收清单走。这是提交前应该跑的那一条命令。

.PARAMETER SkipEnvtest
  跳过 envtest（不调 WSL），只跑纯函数单测。

.PARAMETER SkipTests
  只做生成和编译。

.EXAMPLE
  pwsh -File .\hack\ps1\verify.ps1
#>
[CmdletBinding()]
param(
    [switch]$SkipEnvtest,
    [switch]$SkipTests,
    [string]$ProjectDir = ""
)

$ErrorActionPreference = "Stop"

function Write-Step([string]$m) { Write-Host ""; Write-Host "=== $m ===" -ForegroundColor Cyan }
function Write-Ok([string]$m)   { Write-Host "  [OK]   $m" -ForegroundColor Green }
function Write-Err2([string]$m) { Write-Host "  [FAIL] $m" -ForegroundColor Red }

if (-not $ProjectDir) {
    $ProjectDir = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
}

Push-Location $ProjectDir
try {
    Write-Step "1/5 generate"
    & (Join-Path $PSScriptRoot "gen.ps1") -Target all -ProjectDir $ProjectDir
    if ($LASTEXITCODE -ne 0) { Write-Err2 "gen.ps1 failed"; exit 1 }

    Write-Step "2/5 go build"
    & go build ./...
    if ($LASTEXITCODE -ne 0) { Write-Err2 "go build failed"; exit 1 }
    Write-Ok "build ok"

    Write-Step "3/5 go vet (Windows: 跳过含 envtest 的包)"
    # envtest 在 Windows 编译不过（controller-runtime 上游 signalProcess 重复声明），
    # 见 hack/ps1/test.ps1 的说明。go vet 会递归到测试依赖，所以必须按包排除：
    # internal/controller 和 internal/webhook 的 suite_test.go 都 import envtest。
    $winPkgs = @(& go list ./...) | Where-Object {
        $_ -notmatch "/test/e2e" -and
        $_ -notmatch "/internal/controller$" -and
        $_ -notmatch "/internal/webhook/"
    }
    Write-Host "         vet 包数: $($winPkgs.Count)（其余在 WSL 里由 test.ps1 覆盖）"
    & go vet $winPkgs
    if ($LASTEXITCODE -ne 0) { Write-Err2 "go vet failed"; exit 1 }
    Write-Ok "vet ok（envtest 包的 vet 在 WSL 里做，见步骤 5）"

    Write-Step "4/5 CRD 体积检查"
    $crd = Get-ChildItem "config\crd\bases" -Filter "*.yaml" | Select-Object -First 1
    if ($crd) {
        $kb = [math]::Round($crd.Length / 1KB, 1)
        if ($kb -gt 200) {
            Write-Err2 "CRD $($crd.Name) 是 $kb KB，说明有 corev1 结构体被展开进 schema"
            exit 1
        }
        Write-Ok "CRD $($crd.Name) = $kb KB"
    }

    if ($SkipTests) { Write-Ok "跳过测试"; exit 0 }

    Write-Step "5/5 tests"
    if ($SkipEnvtest) {
        & (Join-Path $PSScriptRoot "test.ps1") -SkipEnvtest
    } else {
        & (Join-Path $PSScriptRoot "test.ps1")
    }
    if ($LASTEXITCODE -ne 0) { Write-Err2 "tests failed"; exit 1 }
    Write-Ok "all checks passed"
    exit 0
}
finally {
    Pop-Location
}
