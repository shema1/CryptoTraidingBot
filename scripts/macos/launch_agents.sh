#!/bin/sh
# launchd-агенти на macOS: колектор і воркер (T1.12, ТЗ §12.1.1), резервні копії БД (T5.9, ТЗ §12.2).
# Без sudo: агенти користувача в ~/Library/LaunchAgents.
#
#   scripts/macos/launch_agents.sh install           # колектор і воркер: створити/оновити агенти і запустити
#   scripts/macos/launch_agents.sh uninstall         # колектор і воркер: зупинити (SIGTERM, код 0) і прибрати
#   scripts/macos/launch_agents.sh install-backup    # копія БД щодня о 04:20, перевірка відновлення 1-го о 05:20
#   scripts/macos/launch_agents.sh uninstall-backup  # прибрати агенти копій (самі копії лишаються)
#   scripts/macos/launch_agents.sh status            # стан усіх агентів
#   scripts/macos/launch_agents.sh render collector|worker|backup-dump|backup-verify  # лише вивести plist
#
# Агент колектора/воркера тримає заборону сну (`caffeinate -i -s`) і перезапускає процес після ненульового коду виходу.
# Агенти копій запускаються за розкладом (місцевий час) і після збою не перезапускаються: про збій повідомляє сама
# команда `python -m app.jobs.backup` (лог і Telegram). Перед install-backup задайте BACKUP_DIR (див. getting-started).
# Торговий процес (`python -m app`) сюди не входить: його автозапуск — T5.10, разом із HOST_ID і звіркою.
set -eu

REPO="$(cd "$(dirname "$0")/../.." && pwd)"
# Шлях іде в sed і в рядок `/bin/sh -c` plist: символи, які там щось означають, — відмова, а не тиха підстановка.
case "$REPO" in
    *[\&\|\$\`\"\'\\]* | *"
"*)
        echo "Шлях репозиторію містить символи, небезпечні для plist ('&', '|', '\$', лапки, '\\', новий рядок): $REPO" >&2
        exit 2
        ;;
esac
BACKEND="$REPO/apps/backend"
PYTHON="$BACKEND/.venv/bin/python"
LOGS="$REPO/logs/launchd"
AGENTS="$HOME/Library/LaunchAgents"
TEMPLATE="$REPO/infra/macos/launch-agent.plist.template"
BACKUP_TEMPLATE="$REPO/infra/macos/backup-agent.plist.template"
DOMAIN="gui/$(id -u)"

# ім'я | модуль Python
SERVICES="collector:app.data.collector worker:app.jobs.worker"
# ім'я | команда `python -m app.jobs.backup` | година | хвилина | день місяця (0 — щодня); час місцевий
BACKUPS="backup-dump:dump:4:20:0 backup-verify:verify:5:20:1"

label() { echo "com.cryptotradingbot.$1"; }

render() {
    name="$1"
    module="$2"
    sed -e "s|__LABEL__|$(label "$name")|g" \
        -e "s|__PYTHON__|$PYTHON|g" \
        -e "s|__MODULE__|$module|g" \
        -e "s|__BACKEND__|$BACKEND|g" \
        -e "s|__LOGS__|$LOGS|g" \
        -e "s|__NAME__|$name|g" \
        "$TEMPLATE"
}

render_backup() {
    name="$1"
    rest="$2"
    command="${rest%%:*}"
    rest="${rest#*:}"
    hour="${rest%%:*}"
    rest="${rest#*:}"
    minute="${rest%%:*}"
    day="${rest#*:}"
    if [ "$day" = "0" ]; then
        day_xml=""
    else
        day_xml="<key>Day</key><integer>$day</integer>"
    fi
    # HOME іде в PATH plist (OrbStack) — та сама перевірка, що й для шляху репозиторію.
    case "$HOME" in
        *[\&\|\$\`\"\'\\]* | *"
"*)
            echo "Шлях HOME містить символи, небезпечні для plist: $HOME" >&2
            exit 2
            ;;
    esac
    sed -e "s|__LABEL__|$(label "$name")|g" \
        -e "s|__PYTHON__|$PYTHON|g" \
        -e "s|__COMMAND__|$command|g" \
        -e "s|__BACKEND__|$BACKEND|g" \
        -e "s|__HOME__|$HOME|g" \
        -e "s|__DAY__|$day_xml|g" \
        -e "s|__HOUR__|$hour|g" \
        -e "s|__MINUTE__|$minute|g" \
        -e "s|__LOGS__|$LOGS|g" \
        -e "s|__NAME__|$name|g" \
        "$BACKUP_TEMPLATE"
}

install_backup_agents() {
    if [ ! -x "$PYTHON" ]; then
        echo "Немає $PYTHON — спершу: cd apps/backend && uv sync" >&2
        exit 1
    fi
    mkdir -p "$AGENTS" "$LOGS"
    chmod 700 "$LOGS"
    for item in $BACKUPS; do
        name="${item%%:*}"
        target="$AGENTS/$(label "$name").plist"
        render_backup "$name" "${item#*:}" > "$target.tmp"
        plutil -lint "$target.tmp" >/dev/null
        mv "$target.tmp" "$target"
        launchctl bootout "$DOMAIN/$(label "$name")" 2>/dev/null || true
        launchctl bootstrap "$DOMAIN" "$target"
        echo "встановлено: $(label "$name") (за розкладом)"
    done
    echo "Перевірте теку копій: cd apps/backend && uv run python -m app.jobs.backup status"
}

uninstall_backup_agents() {
    for item in $BACKUPS; do
        name="${item%%:*}"
        launchctl bootout "$DOMAIN/$(label "$name")" 2>/dev/null || true
        rm -f "$AGENTS/$(label "$name").plist"
        echo "прибрано: $(label "$name")"
    done
}

install_agents() {
    if [ ! -x "$PYTHON" ]; then
        echo "Немає $PYTHON — спершу: cd apps/backend && uv sync" >&2
        exit 1
    fi
    mkdir -p "$AGENTS" "$LOGS"
    chmod 700 "$LOGS"
    for item in $SERVICES; do
        name="${item%%:*}"
        module="${item#*:}"
        target="$AGENTS/$(label "$name").plist"
        render "$name" "$module" > "$target.tmp"
        plutil -lint "$target.tmp" >/dev/null
        mv "$target.tmp" "$target"
        # Оновлення: спершу зупинити наявний агент (SIGTERM → штатна зупинка, код 0).
        launchctl bootout "$DOMAIN/$(label "$name")" 2>/dev/null || true
        launchctl bootstrap "$DOMAIN" "$target"
        echo "запущено: $(label "$name") ($module)"
    done
}

uninstall_agents() {
    for item in $SERVICES; do
        name="${item%%:*}"
        target="$AGENTS/$(label "$name").plist"
        launchctl bootout "$DOMAIN/$(label "$name")" 2>/dev/null || true
        rm -f "$target"
        echo "прибрано: $(label "$name")"
    done
}

status_agents() {
    for item in $SERVICES $BACKUPS; do
        name="${item%%:*}"
        if launchctl print "$DOMAIN/$(label "$name")" >/dev/null 2>&1; then
            state="$(launchctl print "$DOMAIN/$(label "$name")" | awk -F' = ' '/^\tstate/ {print $2; exit}')"
            code="$(launchctl print "$DOMAIN/$(label "$name")" | awk -F' = ' '/last exit code/ {print $2; exit}')"
            echo "$(label "$name"): state=${state:-?} last_exit=${code:-—}"
        else
            echo "$(label "$name"): не встановлено"
        fi
    done
}

render_one() {
    for item in $SERVICES; do
        if [ "${item%%:*}" = "${1:-}" ]; then
            render "${item%%:*}" "${item#*:}"
            return 0
        fi
    done
    for item in $BACKUPS; do
        if [ "${item%%:*}" = "${1:-}" ]; then
            render_backup "${item%%:*}" "${item#*:}"
            return 0
        fi
    done
    echo "Невідома служба: ${1:-} (collector|worker|backup-dump|backup-verify)" >&2
    exit 2
}

case "${1:-}" in
    install) install_agents ;;
    render) render_one "${2:-}" ;;
    uninstall) uninstall_agents ;;
    install-backup) install_backup_agents ;;
    uninstall-backup) uninstall_backup_agents ;;
    status) status_agents ;;
    *)
        echo "Використання: $0 install|uninstall|install-backup|uninstall-backup|status|render <служба>" >&2
        exit 2
        ;;
esac
