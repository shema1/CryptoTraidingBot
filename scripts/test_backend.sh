#!/usr/bin/env bash
# pytest бекенду на окремій тестовій TimescaleDB (docker-compose.test.yml, 127.0.0.1:5433), без паролів робочої БД.
# Кожен checkout чи worktree має свою назву БД, тож прогони в різних worktree не заважають одне одному.
# Два прогони в одному worktree йдуть по черзі. Недоступна БД — помилка, а не пропуск тестів.
# Використання: scripts/test_backend.sh -q -n 4 -m "not slow"   (аргументи — як у pytest, шляхи — від apps/backend)
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
id="$(printf '%s' "$root" | cksum | cut -d' ' -f1)"

# Змінні оточення мають пріоритет над файлом налаштувань, тож робоча БД недосяжна, навіть якщо він є.
export POSTGRES_HOST=127.0.0.1 POSTGRES_PORT=5433 POSTGRES_USER=ctb POSTGRES_DB="ctb_wt${id}"
export POSTGRES_PASSWORD=ctb-test-only POSTGRES_READONLY_PASSWORD=ctb-test-only POSTGRES_APP_PASSWORD=ctb-test-only
export CTB_REQUIRE_DB=1
# Тести резервних копій викликають `docker compose -f docker-compose.yml exec`: контейнер визначає назва проєкту.
export COMPOSE_PROJECT_NAME=ctb-test

dc() { docker compose -f "$root/docker-compose.test.yml" "$@"; }
owner() { dc exec -T timescaledb psql -h 127.0.0.1 -U ctb -v ON_ERROR_STOP=1 -tAq "$@" </dev/null; }
# flock є в Linux і WSL2; на macOS його немає — там не запускайте два прогони в одному worktree одночасно.
lock() { if command -v flock >/dev/null; then flock "$1"; fi; }

lock_dir="${TMPDIR:-/tmp}"
exec 8>"$lock_dir/ctb-test-backend-${id}.lock"
lock 8

exec 9>"$lock_dir/ctb-test-backend-start.lock"
lock 9
# --no-recreate: зміна compose-файлу в одному worktree не має перезапустити БД посеред прогону в іншому.
dc up -d --wait --no-recreate timescaledb >&2

test_db="${POSTGRES_DB}_test"
if [[ "$(owner -d postgres -c "SELECT 1 FROM pg_database WHERE datname = '$test_db'")" != "1" ]]; then
    owner -d postgres -c "CREATE DATABASE \"$test_db\"" -c "REVOKE CONNECT ON DATABASE \"$test_db\" FROM PUBLIC"
fi
# Роль застосунку одна на кластер. Пароль їй ставить той самий скрипт, що й у робочій БД (тести `ALTER ROLE` не роблять),
# і лише коли його ще немає: паралельні прогони з інших worktree вже нею користуються.
if [[ "$(owner -d postgres -c "SELECT 1 FROM pg_authid WHERE rolname = 'ctb_app' AND rolcanlogin AND rolpassword IS NOT NULL")" != "1" ]]; then
    dc exec -T -e POSTGRES_APP_PASSWORD -e POSTGRES_DB="$test_db" timescaledb sh -s <"$root/infra/db/init/02-app-role.sh" >&2
fi
exec 9>&-
owner -d "$test_db" -c "SET client_min_messages = error" -c "CREATE EXTENSION IF NOT EXISTS timescaledb"

cd "$root/apps/backend"
uv run pytest "$@"
