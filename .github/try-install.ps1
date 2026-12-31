# Install as somebody does it, twice, then with the program open, without GitHub's answer, and remove it.
# Only for the machines of GitHub: it installs for the account that runs it.
$ErrorActionPreference = "Stop"
if ($env:GITHUB_ACTIONS -ne "true") { throw "only for the machines of GitHub" }
"PowerShell $($PSVersionTable.PSVersion)"
$script = Get-Content -Raw "$PSScriptRoot\..\install.ps1"
$folder = "$env:LOCALAPPDATA\Programs\clearpipe-etl"
$program = "$folder\clearpipe.exe"
function Files { (Get-ChildItem -Force $folder | Sort-Object Name | ForEach-Object Name) -join " " }
function Left { @(Get-ChildItem -Force "$env:LOCALAPPDATA\Programs" -Filter ".clearpipe-etl-*").Count }
function Refused($why) {
    try { Invoke-Expression $script } catch { "refused: $_"; if ("$_" -notlike "*$why*") { throw "expected: $why" }; return }
    throw "not refused: $why"
}
function Works { $v = & $program --version; if ($LASTEXITCODE -ne 0 -or $v -notlike "clearpipe *") { throw "$v, exit $LASTEXITCODE" }; $v }

foreach ($time in "first", "second") { "== the $time time"; Invoke-Expression $script; Works; Files }
$all = Files

"== while the program is open"
$open = Start-Process $program -ArgumentList "ui", "--port", "7499", "--home", "$env:RUNNER_TEMP\home" -PassThru -WindowStyle Hidden
Start-Sleep 5
if ($open.HasExited) { throw "the program did not stay open" }
$said = Invoke-Expression $script 6>&1 | Out-String
$said
if ($said -notlike "*The old version is still open*") { throw "it does not say that the old one is open" }
if ($open.HasExited) { throw "the open program was stopped" }
Works
if ((Files) -ne $all) { throw "files are gone: $(Files)" }
Stop-Process -Id $open.Id -Force; $open.WaitForExit()
"left behind: $(Left)"
Invoke-Expression $script *> $null
Works
if (Left) { throw "the next update did not clean up" }

"== when GitHub does not answer"
function Invoke-RestMethod { throw "The remote server returned an error: (403) rate limit exceeded." }
Refused "60 questions an hour"
Remove-Item Function:\Invoke-RestMethod
Works

"== remove"
Remove-Item -Recurse "$folder"
if (Test-Path $folder) { throw "$folder is still there" }

"== a folder of somebody else"
New-Item -ItemType Directory $folder | Out-Null
Refused "was not made by this script"
if (Left) { throw "the work folder was left" }
"== all right"
