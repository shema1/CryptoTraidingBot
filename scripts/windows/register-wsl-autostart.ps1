<#
  Задача Task Scheduler, що піднімає WSL2 при старті Windows і тримає дистрибутив запущеним (T5.10, ТЗ §12.1).

  Навіщо: служби systemd у WSL самі дистрибутив не тримають — WSL зупиняє його, щойно не лишається процесу wsl.exe
  (instanceIdleTimeout, за замовчуванням 15 с). Задача запускає `wsl.exe -d <дистрибутив> --exec sleep infinity`:
  поки вона живе, живе й дистрибутив, а systemd запускає user-служби (scripts/wsl/systemd_units.sh, потрібен linger).

  Запуск — з PowerShell від імені власника (не адміністратора, якщо Windows не вимагає):
    .\scripts\windows\register-wsl-autostart.ps1                       # при старті Windows, без входу користувача
    .\scripts\windows\register-wsl-autostart.ps1 -Trigger Logon        # запасний варіант: при вході користувача
    .\scripts\windows\register-wsl-autostart.ps1 -Distro Ubuntu-24.04  # інший дистрибутив (див. `wsl -l -v`)
    .\scripts\windows\register-wsl-autostart.ps1 -Unregister           # прибрати задачу

  TODO(verify-wsl, T5.13): запуск WSL із задачі «при старті» без входу користувача (LogonType S4U) перевіряється на ПК власника
  (docs/runbooks/autostart.md, «Перевірка після перезавантаження»). Якщо дистрибутив так не стартує — -Trigger Logon
  разом з автоматичним входом у Windows.
#>
[CmdletBinding()]
param(
    [string]$Distro = "Ubuntu",
    [ValidateSet("Startup", "Logon")]
    [string]$Trigger = "Startup",
    [switch]$Unregister
)

$ErrorActionPreference = "Stop"
$TaskName = "CryptoTradingBot WSL"

if ($Unregister) {
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
    Write-Output "прибрано: $TaskName"
    return
}

$wsl = Join-Path $env:WINDIR "System32\wsl.exe"
if (-not (Test-Path $wsl)) { throw "Немає $wsl: встановіть WSL (wsl --install)" }

$action = New-ScheduledTaskAction -Execute $wsl -Argument "-d $Distro --exec /bin/sh -c `"exec sleep infinity`""
$user = "$env:USERDOMAIN\$env:USERNAME"
if ($Trigger -eq "Startup") {
    $taskTrigger = New-ScheduledTaskTrigger -AtStartup
    # S4U: без входу користувача і без збереженого пароля.
    $principal = New-ScheduledTaskPrincipal -UserId $user -LogonType S4U -RunLevel Limited
} else {
    $taskTrigger = New-ScheduledTaskTrigger -AtLogOn -User $user
    $principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
}
# Без ліміту часу (за замовчуванням Windows зупиняє задачу через 72 год), не зупиняти від батареї, перезапуск,
# якщо wsl.exe завершився (напр. `wsl --shutdown`): раз на хвилину, без обмеження на практиці.
$settings = New-ScheduledTaskSettingsSet `
    -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) `
    -MultipleInstances IgnoreNew

Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $taskTrigger -Principal $principal `
    -Settings $settings -Force | Out-Null
Write-Output "зареєстровано: $TaskName ($Trigger, дистрибутив $Distro). Запустити зараз: Start-ScheduledTask -TaskName '$TaskName'"
