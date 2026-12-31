# Make the download for Windows: one program that opens with a double click, in a zip, with its SHA-256.
# usage: packaging\windows.ps1 [program] [folder for the result]
# Not signed: Windows warns the first time ("More info", then "Run anyway").
# Written on a Mac and not tried yet. The published download is made by windows.sh, on Linux.
param(
    [string]$Program = "$PSScriptRoot\..\target\release\clearpipe.exe",
    [string]$Out = "$PSScriptRoot\..\target\packages"
)
$ErrorActionPreference = "Stop"
$version = ((& $Program --version) -split " ")[1]
if ($LASTEXITCODE -ne 0 -or -not $version) { throw "$Program does not start" }
$arch = if ($env:PROCESSOR_ARCHITECTURE -eq "ARM64") { "arm64" } else { "x64" }
$work = Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid())
New-Item -ItemType Directory -Force $work, $Out | Out-Null
try {
    Copy-Item $Program (Join-Path $work "ClearPipe ETL.exe")
    $zip = Join-Path (Resolve-Path $Out) "clearpipe-etl-$version-windows-$arch.zip"
    # The licences of the program and of what is built into it go wherever the program goes.
    foreach ($text in "LICENSE", "NOTICE", "THIRD_PARTY_LICENSES.md") {
        $from = "$PSScriptRoot\..\..\$text"
        if (-not (Test-Path $from)) { $from = "$PSScriptRoot\..\..\public\etl\$text" }
        if (-not (Test-Path $from)) { throw "$text is missing; the download may not go out without it" }
        Copy-Item $from (Join-Path $work $text)
    }
    Compress-Archive -Force -Path (Join-Path $work "*") -DestinationPath $zip
    $hash = (Get-FileHash -Algorithm SHA256 $zip).Hash.ToLower()
    Set-Content -Encoding ascii "$zip.sha256" "$hash  $(Split-Path -Leaf $zip)"
    Write-Output $zip
} finally {
    Remove-Item -Recurse -Force $work
}
