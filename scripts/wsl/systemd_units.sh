#!/bin/sh
# user-служби systemd у WSL2 (Ubuntu): колектор і воркер, торговий процес, резервні копії БД (T5.10, ТЗ §12, §12.1).
# Без sudo: юніти користувача в ~/.config/systemd/user. Передумови (docs/runbooks/autostart.md, розділ «Windows»):
# `[boot] systemd=true` у /etc/wsl.conf, `sudo loginctl enable-linger <користувач>` (служби стартують без входу в
# консоль WSL) і задача Task Scheduler, що тримає WSL запущеним (scripts/windows/register-wsl-autostart.ps1).
#
#   scripts/wsl/systemd_units.sh install           # колектор і воркер: створити/оновити, увімкнути й запустити
#   scripts/wsl/systemd_units.sh uninstall         # колектор і воркер: зупинити (SIGTERM, код 0) і прибрати
#   scripts/wsl/systemd_units.sh install-backend   # торговий процес `python -m app`: створити/оновити і запустити
#   scripts/wsl/systemd_units.sh uninstall-backend # торговий процес: зупинити (SIGTERM, код 0) і прибрати
#   scripts/wsl/systemd_units.sh install-backup    # таймери: копія БД щодня о 04:20, перевірка 1-го о 05:20
#   scripts/wsl/systemd_units.sh uninstall-backup  # прибрати таймери копій (самі копії лишаються)
#   scripts/wsl/systemd_units.sh status            # стан усіх служб і таймерів
#   scripts/wsl/systemd_units.sh render <ім'я>.service|<ім'я>.timer   # лише вивести юніт
#
# Служби перезапускають процес після ненульового коду виходу (рішення 0051), зокрема після коду 15 (неповний конфіг) —
# раз на 30 с. Копії — за розкладом (місцевий час WSL), без перезапуску в циклі; пропущений запуск — після старту.
# Торговий процес торгує ключами, тому вмикається окремою командою install-backend; кожен його старт починається зі
# звірки (ТЗ §11.1), прапорця перехоплення lock у службі немає (T0.6).
set -eu

REPO="$(cd "$(dirname "$0")/../.." && pwd)"
# Шлях іде в sed і в юніт: символи, які там щось означають ('%' — специфікатор systemd), — відмова.
case "$REPO" in
    *[\&\|\$\`\"\'\\%]* | *"
"*)
        echo "Шлях репозиторію містить символи, небезпечні для юніта ('&', '|', '\$', '%', лапки, '\\', новий рядок): $REPO" >&2
        exit 2
        ;;
esac
BACKEND="$REPO/apps/backend"
PYTHON="$BACKEND/.venv/bin/python"
LOGS="$REPO/logs/systemd"
UNITS="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
TEMPLATES="$REPO/infra/linux/systemd"

# ім'я | модуль Python
SERVICES="collector:app.data.collector worker:app.jobs.worker"
BACKEND_SERVICES="backend:app"
# ім'я | команда `python -m app.jobs.backup`; розклад — backup_calendar
BACKUPS="backup-dump:dump backup-verify:verify"

backup_calendar() {
    case "$1" in
        backup-dump) echo "*-*-* 04:20:00" ;;
        backup-verify) echo "*-*-01 05:20:00" ;;
        *) return 1 ;;
    esac
}

render_service() {
    sed -e "s|__NAME__|$1|g" \
        -e "s|__MODULE__|$2|g" \
        -e "s|__PYTHON__|$PYTHON|g" \
        -e "s|__BACKEND__|$BACKEND|g" \
        -e "s|__LOGS__|$LOGS|g" \
        "$TEMPLATES/service.template"
}

render_backup_service() {
    sed -e "s|__NAME__|$1|g" \
        -e "s|__COMMAND__|$2|g" \
        -e "s|__PYTHON__|$PYTHON|g" \
        -e "s|__BACKEND__|$BACKEND|g" \
        -e "s|__LOGS__|$LOGS|g" \
        "$TEMPLATES/backup.service.template"
}

render_backup_timer() {
    sed -e "s|__NAME__|$1|g" \
        -e "s|__CALENDAR__|$(backup_calendar "$1")|g" \
        "$TEMPLATES/backup.timer.template"
}

require_user_systemd() {
    if [ ! -x "$PYTHON" ]; then
        echo "Немає $PYTHON — спершу: cd apps/backend && uv sync" >&2
        exit 1
    fi
    if ! systemctl --user show-environment >/dev/null 2>&1; then
        echo "systemd користувача недоступний: увімкніть '[boot] systemd=true' у /etc/wsl.conf і виконайте" \
            "'wsl --shutdown' у PowerShell (docs/runbooks/autostart.md)" >&2
        exit 1
    fi
    if [ "$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null || true)" != "yes" ]; then
        echo "УВАГА: linger вимкнено — служби не стартують після перезавантаження без входу в WSL." >&2
        echo "Команда власника: sudo loginctl enable-linger $(id -un)" >&2
    fi
    mkdir -p "$UNITS" "$LOGS"
    chmod 700 "$LOGS"
}

# $1 — шлях юніта; stdin — вміст. Атомарна заміна, щоб systemd не прочитав половину файлу.
write_unit() {
    cat > "$1.tmp"
    mv "$1.tmp" "$1"
}

# $1 — список «ім'я:модуль» (SERVICES або BACKEND_SERVICES).
install_services() {
    require_user_systemd
    for item in $1; do
        name="${item%%:*}"
        render_service "$name" "${item#*:}" | write_unit "$UNITS/$name.service"
    done
    systemctl --user daemon-reload
    for item in $1; do
        name="${item%%:*}"
        systemctl --user enable "$name.service" >/dev/null
        # Оновлення: restart = SIGTERM (штатна зупинка, код 0) і новий старт зі звіркою. `systemctl restart` ставить
        # у чергу stop+start і повертається після завершення завдання, тож гонки зупинки з повторним стартом, як у
        # launchd (`bootout` без очікування), тут немає: до TimeoutStopSec команда чекає, далі SIGKILL (T5.10).
        systemctl --user restart "$name.service"
        echo "запущено: $name.service (${item#*:})"
    done
}

uninstall_services() {
    for item in $1; do
        name="${item%%:*}"
        systemctl --user disable --now "$name.service" 2>/dev/null || true
        rm -f "$UNITS/$name.service"
        echo "прибрано: $name.service"
    done
    systemctl --user daemon-reload
}

install_backups() {
    require_user_systemd
    for item in $BACKUPS; do
        name="${item%%:*}"
        render_backup_service "$name" "${item#*:}" | write_unit "$UNITS/$name.service"
        render_backup_timer "$name" | write_unit "$UNITS/$name.timer"
    done
    systemctl --user daemon-reload
    for item in $BACKUPS; do
        name="${item%%:*}"
        systemctl --user enable --now "$name.timer" >/dev/null
        echo "встановлено: $name.timer ($(backup_calendar "$name"))"
    done
    echo "Перевірте теку копій: cd apps/backend && uv run python -m app.jobs.backup status"
}

uninstall_backups() {
    for item in $BACKUPS; do
        name="${item%%:*}"
        systemctl --user disable --now "$name.timer" 2>/dev/null || true
        rm -f "$UNITS/$name.timer" "$UNITS/$name.service"
        echo "прибрано: $name.timer"
    done
    systemctl --user daemon-reload
}

status_units() {
    for item in $SERVICES $BACKEND_SERVICES; do
        unit="${item%%:*}.service"
        if [ -f "$UNITS/$unit" ]; then
            state="$(systemctl --user show "$unit" -p ActiveState --value 2>/dev/null || echo '?')"
            code="$(systemctl --user show "$unit" -p ExecMainStatus --value 2>/dev/null || echo '—')"
            restarts="$(systemctl --user show "$unit" -p NRestarts --value 2>/dev/null || echo '?')"
            echo "$unit: state=$state last_exit=$code restarts=$restarts"
        else
            echo "$unit: не встановлено"
        fi
    done
    for item in $BACKUPS; do
        unit="${item%%:*}.timer"
        if [ -f "$UNITS/$unit" ]; then
            last="$(systemctl --user show "$unit" -p LastTriggerUSec --value 2>/dev/null || echo '?')"
            code="$(systemctl --user show "${item%%:*}.service" -p ExecMainStatus --value 2>/dev/null || echo '—')"
            echo "$unit: last_run=${last:-—} last_exit=$code"
        else
            echo "$unit: не встановлено"
        fi
    done
    echo "linger: $(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null || echo '?')"
}

render_one() {
    unit="${1:-}"
    base="${unit%.*}"
    case "$unit" in
        *.service)
            for item in $SERVICES $BACKEND_SERVICES; do
                if [ "${item%%:*}" = "$base" ]; then
                    render_service "$base" "${item#*:}"
                    return 0
                fi
            done
            for item in $BACKUPS; do
                if [ "${item%%:*}" = "$base" ]; then
                    render_backup_service "$base" "${item#*:}"
                    return 0
                fi
            done
            ;;
        *.timer)
            for item in $BACKUPS; do
                if [ "${item%%:*}" = "$base" ]; then
                    render_backup_timer "$base"
                    return 0
                fi
            done
            ;;
    esac
    echo "Невідомий юніт: $unit (collector|worker|backend|backup-dump|backup-verify .service; backup-* .timer)" >&2
    exit 2
}

case "${1:-}" in
    install) install_services "$SERVICES" ;;
    uninstall) uninstall_services "$SERVICES" ;;
    install-backend)
        install_services "$BACKEND_SERVICES"
        echo "Перевірте: $0 status (last_exit=15 — у конфігу немає HOST_ID або API_TOKEN) і logs/backend/"
        ;;
    uninstall-backend) uninstall_services "$BACKEND_SERVICES" ;;
    install-backup) install_backups ;;
    uninstall-backup) uninstall_backups ;;
    status) status_units ;;
    render) render_one "${2:-}" ;;
    *)
        echo "Використання: $0 install|uninstall|install-backend|uninstall-backend|install-backup|uninstall-backup|status|render <юніт>" >&2
        exit 2
        ;;
esac
