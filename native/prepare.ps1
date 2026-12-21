# Run from a 64-bit PowerShell with Visual Studio C++ Build Tools installed.
param([string] $Root = (Join-Path $env:TEMP 'shardis-native'))
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$vcpkg = Join-Path $Root 'vcpkg'
$env:LT_PREFIX = Join-Path $vcpkg 'installed/x64-shardis'
$env:VCPKG_ROOT = $vcpkg
if (!(Test-Path "$env:LT_PREFIX/lib/torrent-rasterbar.lib")) {
    if (!(Test-Path "$vcpkg/.git")) {
        git clone -q --depth 1 --branch 2026.10.16 https://github.com/microsoft/vcpkg.git $vcpkg
    }
    if ((git -C $vcpkg rev-parse HEAD) -ne '9eec002df1cd109f8f104cd966a763daf9751489') {
        throw "Unexpected vcpkg checkout in $vcpkg"
    }
    & "$vcpkg/bootstrap-vcpkg.bat" -disableMetrics
    if ($LASTEXITCODE) { throw 'vcpkg bootstrap failed' }
    & "$vcpkg/vcpkg.exe" install libtorrent:x64-shardis "--overlay-ports=$PSScriptRoot/ports" "--overlay-triplets=$PSScriptRoot" --clean-after-build
    if ($LASTEXITCODE) { throw 'libtorrent build failed' }
}
if (!(Test-Path "$env:LT_PREFIX/lib/torrent-rasterbar.lib")) { throw 'Missing static libtorrent' }
if ($env:GITHUB_ENV) { "LT_PREFIX=$env:LT_PREFIX" >> $env:GITHUB_ENV }
