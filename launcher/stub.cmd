: << 'WIN_EOF'
@echo off
setlocal EnableExtensions DisableDelayedExpansion

set "INTENTD_SELF=%~f0"
set "JAVA_VERSION=%INTENTD_JAVA_VERSION%"
if not defined JAVA_VERSION set "JAVA_VERSION=25"
set "IMAGE_TYPE=%INTENTD_JAVA_IMAGE_TYPE%"
if not defined IMAGE_TYPE set "IMAGE_TYPE=jre"
set "JAVA_BIN=%INTENTD_JAVA_BIN%"

if defined JAVA_BIN (
  if not exist "%JAVA_BIN%" (
    echo intentd-java: INTENTD_JAVA_BIN not found: "%JAVA_BIN%" >&2
    exit /b 1
  )
)

set "RAW_ARCH=%PROCESSOR_ARCHITEW6432%"
if not defined RAW_ARCH set "RAW_ARCH=%PROCESSOR_ARCHITECTURE%"
set "ARCH="
if /I "%RAW_ARCH%"=="AMD64" set "ARCH=x64"
if /I "%RAW_ARCH%"=="ARM64" set "ARCH=aarch64"

if not defined JAVA_BIN if not defined ARCH (
  echo intentd-java: unsupported Windows CPU architecture: "%RAW_ARCH%" >&2
  exit /b 1
)

set "CACHE_BASE=%INTENTD_JAVA_CACHE_DIR%"
if not defined CACHE_BASE if defined LOCALAPPDATA set "CACHE_BASE=%LOCALAPPDATA%\intentd-java\jvm"
if not defined CACHE_BASE set "CACHE_BASE=%USERPROFILE%\.cache\intentd-java\jvm"

set "INTENTD_INSTALL_DIR=%CACHE_BASE%\temurin-%JAVA_VERSION%-%IMAGE_TYPE%-windows-%ARCH%"
set "INTENTD_WIN_ARCH=%ARCH%"
set "INTENTD_WIN_JAVA_VERSION=%JAVA_VERSION%"
set "INTENTD_WIN_IMAGE_TYPE=%IMAGE_TYPE%"
if not defined JAVA_BIN set "JAVA_BIN=%INTENTD_INSTALL_DIR%\bin\java.exe"

set "PS_EXE=powershell.exe"
if not exist "%JAVA_BIN%" (
  where powershell.exe >nul 2>&1
  if errorlevel 1 set "PS_EXE=pwsh.exe"
)
if not exist "%JAVA_BIN%" (
  "%PS_EXE%" -NoProfile -NonInteractive -ExecutionPolicy Bypass -Command "$lines = Get-Content -LiteralPath $env:INTENTD_SELF -TotalCount 200; $i = [Array]::IndexOf($lines, '# __PS_BEGIN__'); $j = [Array]::IndexOf($lines, '# __PS_END__'); if ($i -lt 0 -or $j -le $i) { throw 'missing Windows installer block' }; & ([ScriptBlock]::Create(($lines[($i+1)..($j-1)] -join [Environment]::NewLine)))"
  if errorlevel 1 exit /b 1
)

"%JAVA_BIN%" --enable-native-access=ALL-UNNAMED "-Dintentd.executable=%INTENTD_SELF%" %INTENTD_JVM_OPTS% -jar "%INTENTD_SELF%" %*
exit /b %ERRORLEVEL%
# __PS_BEGIN__
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

function Log([string]$msg) { [Console]::Error.WriteLine("intentd-java: $msg") }
function Fail([string]$msg) { Log $msg; exit 1 }

$installDir = $env:INTENTD_INSTALL_DIR
$cacheBase = Split-Path -Parent $installDir
$javaExe = Join-Path $installDir 'bin\java.exe'
$ver = $env:INTENTD_WIN_JAVA_VERSION
$img = $env:INTENTD_WIN_IMAGE_TYPE
$arch = $env:INTENTD_WIN_ARCH

if (Test-Path -LiteralPath $javaExe) { exit 0 }
New-Item -ItemType Directory -Path $cacheBase -Force | Out-Null

$lockDir = "$installDir.lock"
$lockHeld = $false
$stageDir = $null

try {
  $waited = 0
  while ($true) {
    try {
      New-Item -ItemType Directory -Path $lockDir -ErrorAction Stop | Out-Null
      $lockHeld = $true
      Set-Content -LiteralPath (Join-Path $lockDir 'pid') -Value $PID -Encoding Ascii
      break
    } catch {
      if (Test-Path -LiteralPath $javaExe) { exit 0 }
      $pidFile = Join-Path $lockDir 'pid'
      if (Test-Path -LiteralPath $pidFile) {
        $holder = (Get-Content -LiteralPath $pidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
        if ($holder -match '^\d+$' -and -not (Get-Process -Id ([int]$holder) -ErrorAction SilentlyContinue)) {
          Remove-Item -LiteralPath $lockDir -Recurse -Force -ErrorAction SilentlyContinue
          continue
        }
      }
      $waited++
      if ($waited -ge 120) { Fail "timed out waiting for JVM install lock: $lockDir" }
      Start-Sleep -Seconds 1
    }
  }

  if (Test-Path -LiteralPath $javaExe) { exit 0 }

  $binUrl = $env:INTENTD_JVM_DOWNLOAD_URL
  $expectedSha = $env:INTENTD_JVM_SHA256
  $resolvedArch = $arch

  if ([string]::IsNullOrEmpty($binUrl)) {
    $metaUrl = "https://api.adoptium.net/v3/assets/latest/$ver/hotspot?os=windows&architecture=$resolvedArch&image_type=$img&vendor=eclipse"
    $assets = @(Invoke-RestMethod -Uri $metaUrl)
    if ($assets.Count -eq 0 -and $resolvedArch -eq 'aarch64') {
      Log "Temurin $ver ($img) is not published for windows/aarch64; falling back to windows/x64"
      $resolvedArch = 'x64'
      $metaUrl = "https://api.adoptium.net/v3/assets/latest/$ver/hotspot?os=windows&architecture=$resolvedArch&image_type=$img&vendor=eclipse"
      $assets = @(Invoke-RestMethod -Uri $metaUrl)
    }
    if ($assets.Count -eq 0 -or -not $assets[0].binary.package.link) {
      Fail "failed to resolve JVM download URL from $metaUrl"
    }
    $binUrl = [string]$assets[0].binary.package.link
    $expectedSha = [string]$assets[0].binary.package.checksum
  }

  $stageDir = Join-Path $cacheBase ".stage-windows-$arch-$PID"
  $unpackDir = Join-Path $stageDir 'unpack'
  New-Item -ItemType Directory -Path $unpackDir -Force | Out-Null

  Log "installing Java $ver ($img, windows/$resolvedArch) into $installDir..."
  $archive = Join-Path $stageDir 'jvm.zip'
  Invoke-WebRequest -Uri $binUrl -OutFile $archive -UseBasicParsing

  if (-not [string]::IsNullOrEmpty($expectedSha)) {
    $actualSha = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant()
    $normExpected = $expectedSha.Trim().ToLowerInvariant()
    if ($actualSha -ne $normExpected) {
      Fail "JVM checksum mismatch (expected $normExpected, got $actualSha)"
    }
  }

  Add-Type -AssemblyName System.IO.Compression.FileSystem
  [System.IO.Compression.ZipFile]::ExtractToDirectory($archive, $unpackDir)

  $extractedHome = $null
  if (Test-Path -LiteralPath (Join-Path $unpackDir 'bin\java.exe')) {
    $extractedHome = $unpackDir
  } else {
    foreach ($dir in Get-ChildItem -LiteralPath $unpackDir -Directory) {
      if (Test-Path -LiteralPath (Join-Path $dir.FullName 'bin\java.exe')) {
        $extractedHome = $dir.FullName
        break
      }
    }
  }
  if (-not $extractedHome) { Fail 'downloaded archive did not contain bin\java.exe' }

  if (Test-Path -LiteralPath $installDir) {
    Remove-Item -LiteralPath $installDir -Recurse -Force
  }
  Move-Item -LiteralPath $extractedHome -Destination $installDir
  if (-not (Test-Path -LiteralPath $javaExe)) { Fail "installed JVM is missing bin\java.exe in $installDir" }
} finally {
  if ($stageDir -and (Test-Path -LiteralPath $stageDir)) {
    Remove-Item -LiteralPath $stageDir -Recurse -Force -ErrorAction SilentlyContinue
  }
  if ($lockHeld -and (Test-Path -LiteralPath $lockDir)) {
    Remove-Item -LiteralPath $lockDir -Recurse -Force -ErrorAction SilentlyContinue
  }
}
# __PS_END__
WIN_EOF
