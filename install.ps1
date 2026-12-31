# Installs ClearPipe ETL for the user who runs it: Windows 10 and 11, 64-bit. In PowerShell:
#
#     irm https://raw.githubusercontent.com/PhilipMok-cc/clearpipe-etl/main/install.ps1 | iex
#
# It downloads the newest release from GitHub, compares its SHA-256 with the one that GitHub shows, and puts the program
# in %LOCALAPPDATA%\Programs\clearpipe-etl. It needs no administrator and changes no settings. Run it again to update.
# $env:CLEARPIPE_VERSION = "0.2.0" first: this version instead of the newest one.
& {
    $ErrorActionPreference = "Stop"
    $ProgressPreference = "SilentlyContinue"  # the bar makes the download many times slower
    [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
    $repo = "PhilipMok-cc/clearpipe-etl"
    $api = "https://api.github.com/repos/$repo/releases"
    if (-not [Environment]::Is64BitOperatingSystem -or $env:PROCESSOR_ARCHITECTURE -eq "ARM64") { throw "There is only a download for 64-bit Intel and AMD." }
    # The list also has early versions, which releases/latest leaves out.
    $from = if ($env:CLEARPIPE_VERSION) { "$api/tags/v$($env:CLEARPIPE_VERSION.TrimStart('v'))" } else { "${api}?per_page=10" }
    try { $releases = Invoke-RestMethod -UseBasicParsing $from }
    catch { throw "GitHub did not answer for $from ($($_.Exception.Message)). It allows 60 questions an hour from one address. You can download by hand: https://github.com/$repo/releases" }
    $asset = $releases | ForEach-Object { $_.assets } | Where-Object { $_.name -like "*-windows-x64.zip" } | Select-Object -First 1
    if (-not $asset) { throw "No download for Windows at https://github.com/$repo/releases" }
    if ($asset.digest -notlike "sha256:*") { throw "GitHub shows no SHA-256 for $($asset.name)" }

    $folder = Join-Path $env:LOCALAPPDATA "Programs\clearpipe-etl"
    $program = Join-Path $folder "clearpipe.exe"
    if ((Test-Path $folder) -and -not (Test-Path (Join-Path $folder ".installed"))) { throw "$folder exists already and was not made by this script" }
    # What an update left behind because the old program was still open.
    Get-ChildItem -Force (Split-Path $folder) -Filter ".clearpipe-etl-*" -ErrorAction SilentlyContinue | Where-Object { Test-Path (Join-Path $_.FullName "old") } |
        Remove-Item -Recurse -Force -ErrorAction SilentlyContinue
    # Beside the old one, so that both only have to be renamed.
    $work = Join-Path (Split-Path $folder) (".clearpipe-etl-" + [Guid]::NewGuid())
    New-Item -ItemType Directory -Force $work | Out-Null
    try {
        Write-Host "Downloading $($asset.name)"
        $zip = Join-Path $work "download.zip"
        Invoke-WebRequest -UseBasicParsing $asset.browser_download_url -OutFile $zip
        $got = "sha256:" + (Get-FileHash -Algorithm SHA256 $zip).Hash.ToLower()
        if ($got -ne $asset.digest) { throw "The SHA-256 of the download is $got, and GitHub shows $($asset.digest). Nothing was installed." }
        $new = Join-Path $work "new"
        Expand-Archive $zip $new
        Rename-Item (Join-Path $new "ClearPipe ETL.exe") "clearpipe.exe"
        $version = & (Join-Path $new "clearpipe.exe") --version
        if ($LASTEXITCODE -ne 0) { throw "The program does not start on this computer. Nothing was installed." }
        New-Item -ItemType File (Join-Path $new ".installed") | Out-Null
        $old = Join-Path $work "old"
        if (Test-Path $folder) {
            # All of it or nothing. Windows usually lets a program be moved while it is open, but not be deleted.
            try { [IO.Directory]::Move($folder, $old) } catch { throw "Close ClearPipe first: $folder is in use. Nothing was changed; then run this again." }
        }
        foreach ($try in 1..5) {
            # A virus scanner may still be reading the new program.
            try { [IO.Directory]::Move($new, $folder); break }
            catch {
                if ($try -lt 5) { Start-Sleep -Seconds 1; continue }
                if (Test-Path $old) { [IO.Directory]::Move($old, $folder) }
                throw "$folder cannot be written: $($_.Exception.Message) Nothing was changed."
            }
        }
    } finally {
        Remove-Item -Recurse -Force $work -ErrorAction SilentlyContinue
    }
    Write-Host ""
    Write-Host "Installed: $version"
    if (Test-Path $old) { Write-Host "The old version is still open. Close it with Quit ClearPipe, then open the new one." }
    Write-Host ""
    Write-Host "  Open the pages:   & `"$program`" ui"
    Write-Host "  Guide for an AI:  & `"$program`" guide"
    Write-Host "  Remove it:        Remove-Item -Recurse `"$folder`""
    Write-Host ""
    Write-Host "Removing it leaves your projects alone."
}
