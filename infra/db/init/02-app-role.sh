#!/bin/sh
# Роль застосунку `ctb_app` (T0.14, рішення 0069): вхід, пароль і права рівня БД. Права на таблиці видає міграція 0023.
# Ідемпотентний. На новому volume його виконує образ postgres, на наявному — людина:
#   docker compose exec -T timescaledb sh /docker-entrypoint-initdb.d/02-app-role.sh
# Запускати також після `CREATE DATABASE` і до `pg_restore` (docs/runbooks/backup-restore.md) та після зміни пароля.
set -eu

run_psql() { psql --no-psqlrc -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" "$@"; }

if [ -z "${POSTGRES_APP_PASSWORD:-}" ]; then
    echo "02-app-role.sh: POSTGRES_APP_PASSWORD не задано, тож роль ctb_app увійти не зможе." >&2
    echo "Заповніть змінну, виконайте docker compose up -d --wait timescaledb і запустіть цей скрипт ще раз." >&2
    # Під час ініціалізації volume сервер слухає лише сокет. Помилка тут лишила б БД напівстворену: образ удруге
    # init-скриптів не запускає. Тож тоді — лише попередження. Окреме присвоєння: якщо psql не підключився, `set -e`
    # зупиняє скрипт з помилкою, а порожній вивід не сприймається як ініціалізація.
    listen="$(run_psql -tAc 'SHOW listen_addresses')"
    if [ -z "$listen" ]; then exit 0; fi
    exit 1
fi

# Пароль читає сам psql з оточення (\getenv): у командному рядку, тобто в `ps`, його немає. Журнал сервера теж не має
# його побачити, навіть якщо команда завершиться помилкою.
run_psql --quiet <<'SQL'
SET log_statement = 'none';
SET log_min_error_statement = 'panic';
SET log_min_duration_statement = -1;
\getenv app_password POSTGRES_APP_PASSWORD
SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ctb_app') AS role_missing \gset
\if :role_missing
CREATE ROLE ctb_app;
\endif
ALTER ROLE ctb_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'app_password';

SELECT current_database() AS db,
       EXISTS (
           SELECT FROM pg_roles
           WHERE rolname = 'ctb_readonly' AND has_database_privilege(oid, current_database(), 'CONNECT')
       ) AS readonly_connects \gset
-- Хто досі заходив лише через PUBLIC (ctb_readonly у БД, створеній заново), права на вхід не втрачає.
\if :readonly_connects
GRANT CONNECT ON DATABASE :"db" TO ctb_readonly;
\endif
-- TEMP: тимчасова таблиця з назвою журналу могла б підмінити його для тригерів.
REVOKE CONNECT, TEMPORARY ON DATABASE :"db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"db" TO ctb_app;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SQL
echo "02-app-role.sh: роль ctb_app готова, БД $POSTGRES_DB."
