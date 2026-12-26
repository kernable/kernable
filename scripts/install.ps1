# Installs the `kernable` binary on Windows: served as https://kernable.com/install.ps1.
#   irm https://kernable.com/install.ps1 | iex
#   $env:KERNABLE_VERSION = "0.7.0"; irm https://kernable.com/install.ps1 | iex
# It picks the Windows archive, checks it against the release's SHA256SUMS, puts kernable.exe
# into KERNABLE_INSTALL (default %LOCALAPPDATA%\kernable\bin) and adds that folder to the user's
# PATH. KERNABLE_DOWNLOAD names where releases lie (default https://kernable.com/download):
# <download>/<version>/ and <download>/latest. Windows PowerShell 5.1 and PowerShell 7 run it.
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue' # Invoke-WebRequest is slow while it draws progress
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

function Fail($message) {
    Write-Host "kernable install: $message" -ForegroundColor Red
    throw "kernable install: $message"
}

$download = if ($env:KERNABLE_DOWNLOAD) { $env:KERNABLE_DOWNLOAD } else { 'https://kernable.com/download' }
$dest = if ($env:KERNABLE_INSTALL) { $env:KERNABLE_INSTALL } else { Join-Path $env:LOCALAPPDATA 'kernable\bin' }

# x64 only: Windows on Arm runs it emulated.
$arch = $env:PROCESSOR_ARCHITECTURE
if ($arch -ne 'AMD64' -and $arch -ne 'ARM64') { Fail "no release for $arch" }
$target = 'x86_64-pc-windows-msvc'

try {
    $version = if ($env:KERNABLE_VERSION) { $env:KERNABLE_VERSION } else { (Invoke-RestMethod "$download/latest").Trim() }
} catch { Fail "cannot reach $download" }
$name = "kernable-$version-$target"
$tmp = Join-Path ([IO.Path]::GetTempPath()) ("kernable-" + [Guid]::NewGuid())
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
    Write-Host "kernable $version for $target"
    try { Invoke-WebRequest "$download/$version/$name.zip" -OutFile "$tmp\$name.zip" -UseBasicParsing }
    catch { Fail "no $name.zip in $download/$version" }
    try { $sums = (Invoke-WebRequest "$download/$version/SHA256SUMS" -UseBasicParsing).Content }
    catch { Fail "no SHA256SUMS in $download/$version" }
    if ($sums -is [byte[]]) { $sums = [Text.Encoding]::UTF8.GetString($sums) }
    $want = $null
    foreach ($line in $sums -split "`n") {
        $fields = $line.Trim() -split '\s+'
        if ($fields.Count -eq 2 -and $fields[1].TrimStart('*') -eq "$name.zip") { $want = $fields[0].ToLower() }
    }
    if (-not $want) { Fail "SHA256SUMS does not name $name.zip" }
    $got = (Get-FileHash "$tmp\$name.zip" -Algorithm SHA256).Hash.ToLower()
    if ($got -ne $want) { Fail "$name.zip does not match SHA256SUMS: not installed" }

    Expand-Archive "$tmp\$name.zip" -DestinationPath $tmp
    New-Item -ItemType Directory -Force -Path $dest | Out-Null
    try { Copy-Item "$tmp\$name\kernable.exe" (Join-Path $dest 'kernable.exe') -Force }
    catch { Fail "cannot write $dest\kernable.exe (is a kernel still running? stop it first)" }
    $installed = & (Join-Path $dest 'kernable.exe') --version
    Write-Host "installed $installed to $dest\kernable.exe"
} finally {
    Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
}

# The user's own PATH (no administrator needed): new terminals find it, this one now.
$userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
$entries = if ($userPath) { $userPath -split ';' | Where-Object { $_ } } else { @() }
if ($entries -notcontains $dest) {
    [Environment]::SetEnvironmentVariable('Path', (@($entries) + $dest) -join ';', 'User')
    Write-Host "added $dest to your PATH (new terminals have it)"
}
if (($env:Path -split ';') -notcontains $dest) { $env:Path = "$env:Path;$dest" }
