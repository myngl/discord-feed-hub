<#
.SYNOPSIS
Registers (or removes) a silent Windows Scheduled Task to run the local FeedHub slash-command bot at logon.
#>
param(
    [switch]$Uninstall,
    [switch]$WithLocalScheduler
)

$TaskName = "DiscordFeedHubBot"
$ProjectDir = Split-Path -Parent $PSScriptRoot
$PythonExe = Join-Path $ProjectDir ".venv\Scripts\pythonw.exe"
if (-not (Test-Path $PythonExe)) {
    $PythonExe = Join-Path $ProjectDir ".venv\Scripts\python.exe"
}

if ($Uninstall) {
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
    Write-Host "Removed startup task '$TaskName'."
    exit 0
}

$ArgsStr = if ($WithLocalScheduler) { "-m feedhub.bot --with-scheduler" } else { "-m feedhub.bot" }
$Action = New-ScheduledTaskAction -Execute $PythonExe -Argument $ArgsStr -WorkingDirectory $ProjectDir
$CurrentUser = "$env:USERDOMAIN\$env:USERNAME"
$Trigger = New-ScheduledTaskTrigger -AtLogOn -User $CurrentUser
$Trigger.Delay = "PT15S"
$Principal = New-ScheduledTaskPrincipal -UserId $CurrentUser -LogonType Interactive -RunLevel Limited
$Settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Seconds 0) `
    -StartWhenAvailable `
    -RestartCount 999 `
    -RestartInterval (New-TimeSpan -Minutes 1)

Register-ScheduledTask -TaskName $TaskName -Action $Action -Trigger $Trigger -Principal $Principal -Settings $Settings -Description "Discord Feed Hub local slash-command & bookmark bot" -Force -ErrorAction Stop | Out-Null
Write-Host "Installed startup task '$TaskName' ($ArgsStr) for $CurrentUser (unlimited runtime, 15s boot delay, auto-restart)."
