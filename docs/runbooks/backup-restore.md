# Резервні копії БД і відновлення

ТЗ §12.2, задача T5.9, модуль `apps/backend/app/jobs/backup.py` (опис — `apps/backend/app/jobs/README.md`), рішення
0050 (тимчасово — той самий диск). Команди — з `apps/backend`, БД запущена (`docker compose up -d timescaledb`).

## Що робиться і коли

| Що | Коли | Команда |
| --- | --- | --- |
| копія (`pg_dump`) і ротація: 7 щоденних + 4 тижневі | щодня о 04:20 (місцевий час) | `uv run python -m app.jobs.backup dump` |
| перевірка відновлення в тимчасову БД | 1-го числа о 05:20 | `uv run python -m app.jobs.backup verify` |
| стан копій | вручну | `uv run python -m app.jobs.backup status` |

Розклад на Mac — `scripts/macos/launch_agents.sh install-backup` (прибрати — `uninstall-backup`, стан — `status`).
Якщо Mac спав, launchd запускає пропущене після пробудження. Якщо Mac був вимкнений, запуск пропадає, а `status`
повертає код 24, коли найновіша копія старша за 26 год. На Windows/WSL2 — таймери systemd
`scripts/wsl/systemd_units.sh install-backup` (той самий час, місцевий час WSL; `Persistent=true` — пропущений через
вимкнений ПК запуск виконується одразу після старту), передумови — [`autostart.md`](autostart.md), розділ 2.

Копії лежать у `<BACKUP_DIR>/<POSTGRES_DB>/`:

- `ctb-YYYYMMDDTHHMMSSZ.dump` — `pg_dump --format=custom` (стиснений), права 0600;
- `ctb-YYYYMMDDTHHMMSSZ.json` — маніфест: sha256 і розмір дампу, версії PostgreSQL і TimescaleDB, ревізія Alembic,
  точна кількість рядків кожної таблиці.

Копія вважається завершеною, лише коли поруч є маніфест. Недописаний `*.partial` прибирає наступний запуск. Час у
назві — UTC.

## Чому кількості точні

`pg_dump` пише зі знімка, який експортує окреме з'єднання (`pg_export_snapshot()`). Рядки рахує інше з'єднання з
тим самим знімком, і робить це до старту `pg_dump`. Тому рядки, записані під час копії, не потрапляють ні в дамп, ні в
маніфест. `verify` відновлює дамп і порівнює кількості з маніфестом без допуску: будь-яка різниця означає збій.

`verify` перевіряє і права ролі застосунку `ctb_app` у відновленій копії (рішення 0069): вона має писати ордери й
свічки, але не змінювати журнали. Копія, зроблена до міграції `0023`, цих прав ще не має, тож замість перевірки буде
попередження `restore_app_role_not_in_backup`: після відновлення такої копії потрібен `alembic upgrade head`.

З'єднання копії не тримають блокувань таблиць, поки йде дамп. Інакше фонове стиснення TimescaleDB (`candles` старші
за 7 днів), що стало в чергу за ними, заблокувало б `LOCK TABLE` самого `pg_dump`, і дамп висів би до тайм-ауту.
`pg_dump` чекає блокування таблиці не довше 5 хв (`--lock-wait-timeout`). Поки триває дамп (секунди–хвилини),
стиснення чанка, що потрапив під копію, чекає її кінця.

## Повідомлення

Якщо задано `TELEGRAM_*`, у Telegram приходить одне повідомлення без повторів у таких випадках:

- `dump` чи `verify` не вдались (з причиною);
- у новій копії менше свічок чи ордерів, ніж у попередній;
- місячна перевірка пройшла.

Наступний запуск за розкладом — наступна спроба.

## Якщо копія чи перевірка не вдалась

Причина — поле `reason` у `logs/backup/app.log` (запис `backup_failed`, деталі — `detail`):

| `reason` | Що означає | Що зробити |
| --- | --- | --- |
| `backup_dir_not_set` | немає `BACKUP_DIR` | getting-started, розділ 2 |
| `backup_dir_missing` | теки немає (диск не підключено) | підключити диск; тека не створюється автоматично |
| `backup_dir_same_disk` | тека на тому самому пристрої, що репозиторій/домашня тека | інший диск або `BACKUP_ALLOW_SAME_DISK=true` (рішення 0050) |
| `backup_dir_inside_repo` | тека всередині репозиторію | обрати теку поза ним: дампи не мають потрапити в git |
| `backup_disk_full` | після копії лишилось би < 5 ГіБ | звільнити місце; старі копії не видаляються, доки нова не вдалась |
| `backup_in_progress` | інший `dump`/`verify` на тій самій теці ще працює | дочекатися |
| `db_unavailable` | БД не відповідає | `docker compose up -d timescaledb` |
| `docker_not_found` | у `PATH` немає `docker` | Docker Desktop/OrbStack запущено? агент копій шукає в `/usr/local/bin`, `/opt/homebrew/bin`, `~/.orbstack/bin` |
| `snapshot_failed`, `pg_dump_failed` | збій знімка чи `pg_dump` (у `detail` — stderr), зокрема блокування таблиці довше 5 хв | повторити вручну; якщо повторюється — `detail` |
| `backup_checksum_mismatch` | дамп змінився після запису (диск, ручне редагування) | копія непридатна; перевірити диск, зробити нову |
| `timescaledb_version_mismatch` | копія з іншої версії TimescaleDB | відновлювати на сервері тієї самої версії (поле `timescaledb_version` маніфесту) |
| `pg_restore_failed` | `pg_restore` відмовив (у `detail` — stderr) | копія непридатна для відновлення: зробити нову копію й перевірити її |
| `app_role_rights_wrong` | у відновленій копії права `ctb_app` не ті, що задумано, або вимкнено тригер захисту (`detail` — що саме; прав рівня БД у дампі немає, їх `verify` не перевіряє) | подивитися, чи стартує бот на робочій БД (`db_role_unsafe`, getting-started, розділ 8.1); виправити права й зробити нову копію |
| `row_count_mismatch` | кількість рядків після відновлення інша, ніж у маніфесті (`detail` — які таблиці) | копія недостовірна: зробити нову й перевірити; якщо повторюється — розбиратися до наступного Demo/Live |

`pg_dump` у полі `stderr` пише `warning: there are circular foreign-key constraints on this table` для `hypertable` і
`chunk`. Це службові таблиці TimescaleDB, і на результат це не впливає: копія з таким попередженням проходить
`verify` (T5.13, 2026-12-10). Тривожні ознаки — лише `backup_failed` чи `restore_verified`, що не з'явився.

Попередження `backup_rows_decreased`: у копії менше свічок чи ордерів, ніж у попередній. Ці таблиці не мають
зменшуватись. Найімовірніше, дані видалено або відновлено стару копію. Старі копії ротація ще тримає (до 4 тижнів):
не відновлюйте нічого, доки не з'ясовано причину.

## Повне відновлення після аварії (вручну)

Біржа — джерело фактів (позиції, ордери, fills, баланс), а БД відновлює наміри й історію. Тому після відновлення
торговий процес **обов'язково** стартує зі звірки (ТЗ §11.1) і розходження вирішує за біржею.

1. Зупиніть усі процеси, що пишуть у БД: торговий процес, воркер, колектор
   (`scripts/macos/launch_agents.sh uninstall`; торговий процес — Ctrl-C або його служба).
2. Оберіть копію: найновішу, яка пройшла `verify`. Подивіться в маніфесті `timescaledb_version`: сервер має бути тієї
   самої версії.
3. Пошкоджену БД **не видаляйте**, а перейменуйте. Ця й наступні команди виконуються з кореня репозиторію:

   ```bash
   docker compose exec -T timescaledb sh -c 'psql -U "$POSTGRES_USER" -d postgres -c "ALTER DATABASE ctb RENAME TO ctb_broken_20261204"'
   ```

4. Створіть порожню БД, роль застосунку `ctb_app` і підготуйте БД до відновлення. Роль має існувати **до**
   `pg_restore`: дамп видає їй права, і без ролі відновлення зупиниться з `role "ctb_app" does not exist`. Пароль
   (`POSTGRES_APP_PASSWORD`) має бути в `.env` до запуску контейнера:

   ```bash
   docker compose exec -T timescaledb sh -c 'psql -U "$POSTGRES_USER" -d postgres -c "CREATE DATABASE ctb"'
   ```

   ```bash
   docker compose exec -T timescaledb sh /docker-entrypoint-initdb.d/02-app-role.sh
   ```

   ```bash
   docker compose exec -T timescaledb sh -c 'psql -U "$POSTGRES_USER" -d ctb -c "CREATE EXTENSION IF NOT EXISTS timescaledb" -c "SELECT timescaledb_pre_restore()"'
   ```

5. Відновіть дамп (шлях — до файла `.dump`):

   ```bash
   docker compose exec -T timescaledb sh -c 'pg_restore --exit-on-error -U "$POSTGRES_USER" -d ctb' < /шлях/до/ctb-YYYYMMDDTHHMMSSZ.dump
   ```

   ```bash
   docker compose exec -T timescaledb sh -c 'psql -U "$POSTGRES_USER" -d ctb -c "SELECT timescaledb_post_restore()"'
   ```

6. Звірте кількості рядків `public.candles` і `public.orders` з маніфестом (`SELECT count(*) FROM candles`). Потім
   **обов'язково** застосуйте міграції: `cd apps/backend && uv run alembic upgrade head`. Копія, старша за `0023`, прав
   `ctb_app` не містить, і без міграції процеси не стартують (код 15, `db_role_unsafe`). Перевірка входу й прав —
   `scripts/check_db.sh` (getting-started, розділ 4).
7. Запустіть торговий процес. Звірка при старті зведе позиції й ордери з біржею, а розбіжності опише в
   `docs/runbooks/startup-reconcile.md`. Потім запустіть воркер і колектор. Прогалини в історії ринку (з часу копії)
   докачає backfill: `uv run python -m app.jobs.enqueue market-data`.
8. Пошкоджену `ctb_broken_…` видаляйте лише після того, як бот відпрацював на відновленій БД.

**Ніколи** не запускайте торговий процес на іншій БД, поки працює процес на цій. Advisory lock діє в межах однієї БД
(T0.6, рішення 0006), тож два процеси на двох копіях одного акаунта торгували б одночасно. Тимчасову БД перевірки
(`<POSTGRES_DB>_restore_check`) `verify` видаляє сам, також після збою.

## `.env` і `models/`

ТЗ §12.2, §14: ці копії зберігаються окремо від дампів.

- **`.env`** (ключі біржі, паролі) — лише в менеджері паролів або іншому зашифрованому сховищі (рішення 0002), не в
  теці копій.
- **`models/`** (артефакти моделей) — копіюйте вручну на диск копій після кожної нової моделі, наприклад
  `rsync -a models/ <BACKUP_DIR>/models/`. Автоматичної копії `models/` поки немає. Без файлів моделі бот зі
  статусом `APPROVED` не стартує: файл звіряється з sha256 у БД.
