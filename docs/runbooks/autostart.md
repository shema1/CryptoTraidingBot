# Автозапуск після перезавантаження (macOS і Windows + WSL2)

T5.10, ТЗ §6.4, §12, §12.1, §12.1.1, рішення [0051](../decisions/0051-autostart-services.md). Перший запуск, `.env` і
БД — [`getting-started.md`](getting-started.md); копії БД — [`backup-restore.md`](backup-restore.md).

Мета — після перезавантаження ОС без участі людини стартують БД, торговий процес (`python -m app`), колектор і
воркер. Кожен старт торгового процесу починається зі стартової звірки (ТЗ §11.1), а бот акаунта з чужим
`allowed_host_id` не стартує (ТЗ §6.4).

**Як поводяться служби (обидві ОС):**
- процес перезапускається лише після ненульового коду виходу, раз на 30 с і без обмеження спроб;
- код 0 (штатна зупинка за SIGTERM) перезапуску не викликає;
- код 15 означає, що в `.env` немає `HOST_ID` або `API_TOKEN`. Процес не торгує й перезапускається, доки конфіг не
  виправлять;
- прапорця перехоплення lock у службах немає і не буде (T0.6). Якщо процес уже запущено вручну, служба чекає lock
  `LOCK_WAIT_S` (60 с), завершується з кодом 10 і пробує знову. Ручний процес треба зупинити;
- торговий процес вмикається окремою командою `install-backend`, бо торгує ключами;
- після `git pull` повторіть `install` / `install-backend`, щоб процеси перезапустилися з новим кодом.

**Перед установкою на кожному комп'ютері:**
- у `.env` має бути власний `HOST_ID`: 2 символи `[a-z0-9]`, різні на кожному комп'ютері;
- у кожного акаунта (`exchange_accounts.allowed_host_id`) має стояти `HOST_ID` того комп'ютера, що ним торгує;
- один акаунт торгується лише з одного комп'ютера (ТЗ §6.4).

## 1. macOS

Агенти користувача launchd (`~/Library/LaunchAgents`, без sudo). Вони тримають заборону сну
(`caffeinate -i -s`, лише від мережі живлення). Скрипт — `scripts/macos/launch_agents.sh`.

**1. Docker стартує при вході.**
- Docker Desktop: Settings → General → «Start Docker Desktop when you sign in to your computer».
- OrbStack: Settings → «Start at login».

Контейнер БД має `restart: unless-stopped`, тож піднімається разом із Docker. Якщо торговий процес стартує раніше за
БД, він чекає її до `LOCK_WAIT_S`, а далі виходить з кодом 11 і перезапускається. Так само колектор і воркер. Без
автозапуску Docker після перезавантаження служби крутяться з кодом 11, доки Docker не запустять вручну, — колектор
ліквідацій за цей час втрачає дані безповоротно (2026-12-08: 2,5 год). `scripts/macos/launch_agents.sh status`
попереджає, якщо автозапуск Docker Desktop вимкнено або Mac живиться від батареї.

**2. Вхід у систему після перезавантаження.** LaunchAgents і Docker Desktop стартують лише після входу користувача.
- Без людини це можливо лише з автовходом: System Settings → Users & Groups → «Automatically log in as…».
- Автовхід недоступний з увімкненим FileVault. Тоді після перезавантаження служби чекають, доки хтось увійде.
- Поки ніхто не увійшов, біржовий SL лишається на місці, а тривогу дає dead-man's switch (T5.7).
- Mac, що не працює 24/7, — лише для розробки й Demo/Testnet (ТЗ §6.4).

**3. Живлення (команди власника, потрібен sudo).**

```bash
sudo pmset -a autorestart 1
```

`autorestart 1` вмикає Mac після зникнення живлення. Сон під час роботи служб забороняє `caffeinate` в агентах. Для
сервера, що працює 24/7, ТЗ §12.1.1 також пропонує `sudo pmset -a sleep 0 disablesleep 1`. Ноутбук із закритою
кришкою без зовнішнього монітора однаково засинає.

**4. Час.** System Settings → General → Date & Time → «Set time and date automatically». Зсув показує
`sntp time.apple.com`.

**5. Встановити служби.**

```bash
scripts/macos/launch_agents.sh install
```

```bash
scripts/macos/launch_agents.sh install-backend
```

```bash
scripts/macos/launch_agents.sh install-backup
```

`install-backup` вимагає `BACKUP_DIR` (getting-started, розділ 2). Стан служб:

```bash
scripts/macos/launch_agents.sh status
```

Прибрати — `uninstall`, `uninstall-backend`, `uninstall-backup`. Логи процесів — `logs/<процес>/`, вивід launchd —
`logs/launchd/`.

## 2. Windows + WSL2

Усе працює всередині WSL2 (Ubuntu), не в нативній консолі Windows (ТЗ §12.1):
- **БД** — Docker Engine у WSL, служба `docker.service`. Docker Desktop не годиться: він стартує лише після входу
  в Windows;
- **процеси** — user-служби systemd;
- **WSL при старті Windows** піднімає й тримає задача Task Scheduler, бо служби systemd самі дистрибутив запущеним не
  тримають (рішення 0051).

**1. WSL з systemd.** Версія WSL має бути не старша за 0.67.6 (`wsl --version`; оновлення — `wsl --update`).
В Ubuntu додайте до `/etc/wsl.conf`:

```text
[boot]
systemd=true
```

Потім у PowerShell перезапустіть WSL:

```powershell
wsl --shutdown
```

Перевірка в Ubuntu — `systemctl --user status` без помилки.

**2. Docker Engine у WSL.** Установка — за інструкцією Docker «Install Docker Engine on Ubuntu». Потім:

```bash
sudo systemctl enable --now docker
```

```bash
sudo usermod -aG docker "$USER"
```

Після `usermod` вийдіть з WSL і зайдіть знову. Якщо Docker Desktop теж встановлено, вимкніть його інтеграцію з цим
дистрибутивом: Settings → Resources → WSL integration. Інакше в WSL буде дві копії Docker.

**3. Репозиторій — у файловій системі WSL** (`~/…`), не на `/mnt/c`:
- так дані БД (іменований volume Docker у WSL) і `.venv` не лежать на диску Windows (ТЗ §12.1);
- далі — `uv sync`, `.env` з власним `HOST_ID`, `docker compose up -d timescaledb` і міграції, як у getting-started.

**4. Linger** (команда власника). Без linger user-служби стартують лише після входу в консоль WSL:

```bash
sudo loginctl enable-linger "$USER"
```

**5. Встановити служби.**

```bash
scripts/wsl/systemd_units.sh install
```

```bash
scripts/wsl/systemd_units.sh install-backend
```

```bash
scripts/wsl/systemd_units.sh install-backup
```

```bash
scripts/wsl/systemd_units.sh status
```

Деталі:
- розклад копій: `dump` щодня о 04:20, `verify` першого числа о 05:20 за місцевим часом WSL. Запуск, пропущений
  через вимкнений ПК, виконується одразу після старту (`Persistent=true`);
- `BACKUP_DIR` — на іншому фізичному диску, ніж volume БД, тобто `/mnt/<диск>/…`. `/mnt/c` не годиться, якщо
  Windows і WSL на одному диску: перевірка `st_dev` цього не бачить (T5.9);
- логи процесів — `logs/<процес>/`, вивід systemd — `logs/systemd/`;
- перевірити юніти: `systemd-analyze --user verify ~/.config/systemd/user/backend.service`.

**6. Задача Task Scheduler** (PowerShell від імені власника). Шлях до скрипту — через `\\wsl.localhost\`, а
`<дистрибутив>` — назва з `wsl -l -v`:

```powershell
powershell -ExecutionPolicy Bypass -File \\wsl.localhost\<дистрибутив>\home\<користувач>\<шлях до репозиторію>\scripts\windows\register-wsl-autostart.ps1 -Distro <дистрибутив>
```

Що робить задача:
- при старті Windows, без входу користувача, запускає `wsl.exe -d <дистрибутив> --exec sleep infinity`;
- не має ліміту часу й перезапускається, якщо `wsl.exe` завершився;
- запустити одразу: `Start-ScheduledTask -TaskName 'CryptoTradingBot WSL'`;
- прибрати: той самий скрипт із `-Unregister`.

**TODO(verify-wsl, T5.13):** скрипти WSL і PowerShell ще не запускались на Windows; старт без входу (S4U)
перевіряється на вашому ПК (розділ 3). Якщо WSL так не піднімається,
зареєструйте задачу з `-Trigger Logon` і ввімкніть автоматичний вхід у Windows.

**7. Живлення** (PowerShell від адміністратора): без сну й гібернації від мережі, план «висока продуктивність».

```powershell
powercfg /change standby-timeout-ac 0
```

```powershell
powercfg /change hibernate-timeout-ac 0
```

```powershell
powercfg /hibernate off
```

```powershell
powercfg /setactive SCHEME_MIN
```

**8. Windows Update.** Налаштування → Windows Update → Додаткові параметри → «Активні години» — задайте години
торгівлі. Повністю вимкнути автоматичне перезавантаження на Windows Home не вийде. Його покривають біржовий SL,
dead-man's switch і звірка при старті (ТЗ §12.1).

**9. Час.** Налаштування → Час і мова → «Установлювати час автоматично». Стан синхронізації в PowerShell:
`w32tm /query /status`. WSL2 бере час від Windows. Якщо Windows усе ж засинала, годинник Linux може відстати:
- порівняйте `date -u` у WSL з годинником Windows;
- обхід — `sudo hwclock -s` або `wsl --shutdown`;
- розбіжність понад 1 с блокує нові входи, стрибок годинника переводить ботів у звірку (ТЗ §4.3, T1.6).

## 3. Перевірка після перезавантаження («Готово, коли»: macOS — T5.10, Windows + WSL2 — T5.13)

Робиться на кожній ОС окремо.

1. Перезавантажте комп'ютер. Нічого не запускайте вручну: на Mac лише увійдіть, якщо автовходу немає.
2. Через 2–3 хв запустіть `status` (`launch_agents.sh` або `systemd_units.sh`). Очікування:
   - `collector`, `worker` і `backend` працюють (`state=running` на Mac, `state=active` у WSL);
   - лічильник перезапусків малий;
   - для WSL ще `linger: yes`.
3. `logs/backend/app.log` має містити:
   - `trading_runtime_assembled`;
   - для кожного акаунта цього комп'ютера — `startup_reconcile_started`, а потім `startup_reconcile_done`;
   - без акаунтів у БД звіряти нічого — записуйте результат як «звірка: акаунтів немає».
4. `logs/collector/` — свіжі записи після перезавантаження.
5. **Чужий комп'ютер.** Акаунт з `allowed_host_id`, відмінним від `HOST_ID` цього комп'ютера:
   - очікуване в лозі: `key_check_skipped_foreign_host`;
   - бот цього акаунта не стартує: команда старту дає відмову `trading_blocked` з `HOST_ID_MISMATCH`;
   - автоматичні тести цього — `tests/exchange/test_accounts.py`, `tests/trading/test_bot_control_db.py`.
6. **Dead-man's switch.** Healthchecks.io показує ping після старту, якщо задано `HEARTBEAT_URL` і є акаунт (T5.7).

## 4. Якщо щось не так

| Ознака | Причина і що робити |
|---|---|
| `last_exit=15` | у `.env` немає `HOST_ID` чи `API_TOKEN`: заповніть, служба підніметься сама за ≤ 30 с |
| `last_exit=10`, перезапуски кожні ~90 с | lock тримає інший процес (запущений вручну): зупиніть його |
| `last_exit=11` | БД недоступна `LOCK_WAIT_S`: `docker compose ps`; у WSL — `systemctl status docker` |
| `last_exit=16` | порт `API_PORT` зайнятий: інший процес слухає `127.0.0.1:8000` |
| WSL: після перезавантаження служби не працюють | `wsl -l -v` (дистрибутив `Stopped`?) — задача Task Scheduler не стартувала: журнал задачі в «Планувальнику завдань»; запасний варіант — `-Trigger Logon` + автовхід; `loginctl show-user $USER -p Linger` має бути `yes` |
| WSL: `systemctl --user` — «Failed to connect to bus» | systemd не ввімкнено (`/etc/wsl.conf`) або WSL не перезапущено (`wsl --shutdown`) |
| Mac: служби стартують лише після ручного входу | FileVault або вимкнено автовхід (розділ 1, крок 2) |
