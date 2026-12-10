<#
  Задача Task Scheduler, що піднімає WSL2 при старті Windows і тримає дистрибутив запущеним (T5.10, ТЗ §12.1).

  Навіщо: служби systemd у WSL самі дистрибутив не тримають — WSL зупиняє його, щойно не лишається процесу wsl.exe
  (instanceIdleTimeout, за замовчуванням 15 с). Задача запускає `wsl.exe -d <дистрибутив> --exec sleep infinity`:
  поки вона живе, живе й дистрибутив, а systemd запускає user-служби (scripts/wsl/systemd_units.sh, потрібен linger).

  Запуск — з PowerShell «від імені адміністратора» під обліковим записом власника: задачу «при старті» (S4U, Password)
  Windows без цього не реєструє (Access is denied). Задача все одно виконується від імені власника, не адміністратора.
  -Trigger Logon реєструється і зі звичайного PowerShell.
    .\scripts\windows\register-wsl-autostart.ps1                       # при старті Windows, без входу (S4U)
    .\scripts\windows\register-wsl-autostart.ps1 -LogonType Password   # при старті, зі збереженим паролем Windows
    .\scripts\windows\register-wsl-autostart.ps1 -Trigger Logon        # запасний варіант: при вході користувача
    .\scripts\windows\register-wsl-autostart.ps1 -Distro Ubuntu-24.04  # інший дистрибутив (див. `wsl -l -v`)
    .\scripts\windows\register-wsl-autostart.ps1 -Unregister           # прибрати задачу

  Порядок спроб (T5.13, docs/runbooks/autostart.md, розділ 2, крок 6): S4U → Password → Logon з автовходом Windows.
  S4U не зберігає пароль, але не має доступу до мережевих ресурсів і, за повідомленнями користувачів, з WSL працює
  не завжди. Password просить пароль облікового запису Windows (для облікового запису Microsoft — пароль, не PIN):
  його зберігає Task Scheduler, у скрипт, аргументи й вивід він не потрапляє.

  Перевірено (T5.13, 2026-12-10; Windows 11, WSL 3.0.5): S4U піднімає WSL після перезавантаження без входу.
  Password не перевірявся.
#>
[CmdletBinding()]
param(
    [string]$Distro = "Ubuntu",
    [ValidateSet("Startup", "Logon")]
    [string]$Trigger = "Startup",
    [ValidateSet("S4U", "Password")]
    [string]$LogonType = "S4U",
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
if (-not (Test-Path $wsl)) { throw "Немає ${wsl}: встановіть WSL (wsl --install)" }

$action = New-ScheduledTaskAction -Execute $wsl -Argument "-d $Distro --exec /bin/sh -c `"exec sleep infinity`""
$user = "$env:USERDOMAIN\$env:USERNAME"
if ($Trigger -eq "Startup") {
    $taskTrigger = New-ScheduledTaskTrigger -AtStartup
} else {
    $taskTrigger = New-ScheduledTaskTrigger -AtLogOn -User $user
}
# Task Scheduler не дивиться на код виходу дії: «перезапуск при збої» (-RestartCount) спрацьовує лише тоді, коли
# задачу не вдалося запустити. Якщо wsl.exe завершився (`wsl --shutdown`, збій WSL), задачу повертає повтор тригера
# раз на 5 хв без кінця; поки задача працює, повтор ігнорується (-MultipleInstances IgnoreNew).
$taskTrigger.Repetition = (New-ScheduledTaskTrigger -Once -At (Get-Date) `
    -RepetitionInterval (New-TimeSpan -Minutes 5)).Repetition

# Без ліміту часу (за замовчуванням Windows зупиняє задачу через 72 год), не зупиняти від батареї.
$settings = New-ScheduledTaskSettingsSet `
    -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) `
    -MultipleInstances IgnoreNew

if ($Trigger -eq "Logon") {
    $principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
    Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $taskTrigger -Principal $principal `
        -Settings $settings -Force | Out-Null
} elseif ($LogonType -eq "S4U") {
    # S4U: без входу користувача і без збереженого пароля.
    $principal = New-ScheduledTaskPrincipal -UserId $user -LogonType S4U -RunLevel Limited
    Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $taskTrigger -Principal $principal `
        -Settings $settings -Force | Out-Null
} else {
    # Password: «виконувати незалежно від входу» зі збереженим паролем. Пароль вводить власник у вікні Windows.
    $cred = Get-Credential -UserName $user -Message "Пароль Windows для задачі '$TaskName' (зберігає Task Scheduler)"
    $plain = $cred.GetNetworkCredential().Password
    try {
        Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $taskTrigger -User $cred.UserName `
            -Password $plain -RunLevel Limited -Settings $settings -Force | Out-Null
    } finally {
        $plain = $null
    }
}
$mode = if ($Trigger -eq "Logon") { "Interactive" } else { $LogonType }
Write-Output "зареєстровано: $TaskName ($Trigger, $mode, дистрибутив $Distro). Запустити зараз: Start-ScheduledTask -TaskName '$TaskName'"
