# SPDX-License-Identifier: MIT
#
# Moves the vcpkg pin in one step: pulls the submodule, re-bootstraps it, re-resolves the manifest's
# `builtin-baseline`, and writes the same commit into ci.yml's `VCPKG_COMMIT`. Regular CI asserts that the
# two agree, so running this script and committing the three files it names is the whole upgrade.
#
# Usage: pwsh thirdparty/update_vcpkg.ps1   (from any directory)

$ErrorActionPreference = 'Stop'

$thirdparty = $PSScriptRoot
$repository = Split-Path -Parent $thirdparty
$vcpkg = Join-Path $thirdparty 'vcpkg'
$bootstrap = Join-Path $vcpkg 'bootstrap-vcpkg.bat'

if (-not (Test-Path -LiteralPath $bootstrap)) {
    throw "the vcpkg submodule is not checked out at $vcpkg; run 'git submodule update --init thirdparty/vcpkg'"
}

Push-Location -LiteralPath $vcpkg
try {
    git pull --ff-only
    if ($LASTEXITCODE -ne 0) { throw 'git pull --ff-only failed in the vcpkg submodule' }

    & $bootstrap -disablemetrics
    if ($LASTEXITCODE -ne 0) { throw 'bootstrap-vcpkg failed' }

    & (Join-Path $vcpkg 'vcpkg.exe') x-update-baseline
    if ($LASTEXITCODE -ne 0) { throw 'vcpkg x-update-baseline failed' }
}
finally {
    Pop-Location
}

$manifestPath = Join-Path $repository 'vcpkg.json'
$manifest = Get-Content -Raw -LiteralPath $manifestPath | ConvertFrom-Json
$baseline = [string] $manifest.'builtin-baseline'
if ($baseline -notmatch '^[0-9a-f]{40}$') {
    throw "vcpkg.json carries no usable builtin-baseline: '$baseline'"
}

$workflowPath = Join-Path $repository '.github/workflows/ci.yml'
$workflow = [IO.File]::ReadAllText($workflowPath)
$pattern = [regex] '(?m)^([ \t]*VCPKG_COMMIT:[ \t]*)([0-9a-f]{40})([ \t]*)$'
$found = $pattern.Match($workflow)
if (-not $found.Success) {
    throw "ci.yml has no VCPKG_COMMIT line to keep in step: $workflowPath"
}

$previous = $found.Groups[2].Value
if ($previous -eq $baseline) {
    Write-Host "VCPKG_COMMIT already matches the manifest baseline: $baseline"
    return
}

$updated = $workflow.Substring(0, $found.Index) +
    $found.Groups[1].Value + $baseline + $found.Groups[3].Value +
    $workflow.Substring($found.Index + $found.Length)
[IO.File]::WriteAllText($workflowPath, $updated, (New-Object System.Text.UTF8Encoding $false))

Write-Host "VCPKG_COMMIT: $previous -> $baseline"
Write-Host 'Commit vcpkg.json, .github/workflows/ci.yml and the thirdparty/vcpkg pointer together.'
