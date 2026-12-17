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

# Trigger 1: Start 15s after user logon (gives Wi-Fi & USB drives time to come up)
$LogonTrigger = New-ScheduledTaskTrigger -AtLogOn -User $CurrentUser
$LogonTrigger.Delay = "PT15S"

# Trigger 2: 5-minute watchdog — with MultipleInstances=IgnoreNew this is a no-op while
# the bot is alive, and automatically revives it within <=5 min after any OS/USB crash.
$WatchdogTrigger = New-ScheduledTaskTrigger -Once -At ((Get-Date).AddMinutes(1)) -RepetitionInterval (New-TimeSpan -Minutes 5)
$WatchdogTrigger.Repetition.Duration = ""

$Principal = New-ScheduledTaskPrincipal -UserId $CurrentUser -LogonType Interactive -RunLevel Limited
$Settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Seconds 0) `
    -StartWhenAvailable `
    -MultipleInstances IgnoreNew `
    -RestartCount 999 `
    -RestartInterval (New-TimeSpan -Minutes 1)

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $Action `
    -Trigger @($LogonTrigger, $WatchdogTrigger) `
    -Principal $Principal `
    -Settings $Settings `
    -Description "Discord Feed Hub local slash-command & bookmark bot (with 5-min self-healing watchdog)" `
    -Force `
    -ErrorAction Stop | Out-Null
Write-Host "Installed startup task '$TaskName' ($ArgsStr) for $CurrentUser (unlimited runtime, 15s logon delay, 5-min crash watchdog)."
