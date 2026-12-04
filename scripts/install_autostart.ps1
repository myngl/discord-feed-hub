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
$Trigger = New-ScheduledTaskTrigger -AtLogOn
$Settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 2)

Register-ScheduledTask -TaskName $TaskName -Action $Action -Trigger $Trigger -Settings $Settings -Description "Discord Feed Hub local slash-command & bookmark bot" -Force | Out-Null
Write-Host "Installed startup task '$TaskName' ($ArgsStr). Runs silently at logon (~50 MB RAM)."
