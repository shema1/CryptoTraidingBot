#!/bin/sh
# launchd-агенти на macOS: колектор і воркер (T1.12, ТЗ §12.1.1), резервні копії БД (T5.9, ТЗ §12.2),
# торговий процес (T5.10). Без sudo: агенти користувача в ~/Library/LaunchAgents — стартують лише після входу
# користувача (автовхід і FileVault — docs/runbooks/autostart.md).
#
#   scripts/macos/launch_agents.sh install           # колектор і воркер: створити/оновити агенти і запустити
#   scripts/macos/launch_agents.sh uninstall         # колектор і воркер: зупинити (SIGTERM, код 0) і прибрати
#   scripts/macos/launch_agents.sh install-backend   # торговий процес `python -m app`: створити/оновити і запустити
#   scripts/macos/launch_agents.sh uninstall-backend # торговий процес: зупинити (SIGTERM, код 0) і прибрати
#   scripts/macos/launch_agents.sh install-backup    # копія БД щодня о 04:20, перевірка відновлення 1-го о 05:20
#   scripts/macos/launch_agents.sh uninstall-backup  # прибрати агенти копій (самі копії лишаються)
#   scripts/macos/launch_agents.sh status            # стан усіх агентів і що може зупинити збір (живлення, Docker)
#   scripts/macos/launch_agents.sh render collector|worker|backend|backup-dump|backup-verify  # лише вивести plist
#
# Агенти колектора, воркера й торгового процесу тримають заборону сну (`caffeinate -i -s`) і перезапускають процес
# після ненульового коду виходу (рішення 0051), зокрема після коду 15 (немає HOST_ID чи API_TOKEN) — раз на 30 с.
# Агенти копій запускаються за розкладом (місцевий час) і після збою не перезапускаються: про збій повідомляє сама
# команда `python -m app.jobs.backup` (лог і Telegram). Перед install-backup задайте BACKUP_DIR (див. getting-started).
# Торговий процес торгує ключами, тому вмикається окремою командою install-backend; кожен його старт починається зі
# звірки (ТЗ §11.1), прапорця перехоплення lock у службі немає (T0.6).
# `status` також попереджає, що зупинить збір ліквідацій (T1.10): живлення від батареї (`caffeinate -s` не діє) і
# Docker Desktop без автозапуску при вході (після перезавантаження БД немає, доки його не запустять вручну).
# CTB_DOCKER_SETTINGS — інший файл налаштувань Docker Desktop (для тестів).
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
BACKEND_SERVICES="backend:app"
# ім'я | команда `python -m app.jobs.backup` | година | хвилина | день місяця (0 — щодня); час місцевий
BACKUPS="backup-dump:dump:4:20:0 backup-verify:verify:5:20:1"

label() { echo "com.cryptotradingbot.$1"; }

# `launchctl bootout` повертається раніше, ніж launchd прибирає завдання (SIGTERM → штатна зупинка до ExitTimeOut):
# негайний `bootstrap` падає з «Bootstrap failed: 5: Input/output error», і агент лишається не завантаженим (T5.10).
# Тому після bootout чекаємо, доки `launchctl print` перестане знаходити завдання. Межа — ExitTimeOut агента (30 с) і
# запас 10 с; після неї — явна помилка, а не тихий bootstrap. Перевірка двічі на секунду; CTB_BOOTOUT_WAIT_S
# (межа, с) і CTB_BOOTOUT_SLEEP (пауза між перевірками, с) — лише для тестів.
BOOTOUT_WAIT_S="${CTB_BOOTOUT_WAIT_S:-40}"
BOOTOUT_SLEEP="${CTB_BOOTOUT_SLEEP:-0.5}"

# $1 — ім'я служби. Зупиняє агент (якщо завантажений) і повертається, лише коли launchd його вже не бачить.
bootout_and_wait() {
    target="$DOMAIN/$(label "$1")"
    launchctl bootout "$target" 2>/dev/null || true
    ticks=0
    limit=$((BOOTOUT_WAIT_S * 2))
    while launchctl print "$target" >/dev/null 2>&1; do
        if [ "$ticks" -ge "$limit" ]; then
            echo "launchd не вивантажив $(label "$1") за ${BOOTOUT_WAIT_S} с після bootout: агент не перезапущено." \
                "Дочекайтеся зупинки процесу й повторіть команду." >&2
            exit 1
        fi
        ticks=$((ticks + 1))
        sleep "$BOOTOUT_SLEEP"
    done
}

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
        bootout_and_wait "$name"
        launchctl bootstrap "$DOMAIN" "$target"
        echo "встановлено: $(label "$name") (за розкладом)"
    done
    echo "Перевірте теку копій: cd apps/backend && uv run python -m app.jobs.backup status"
}

uninstall_backup_agents() {
    for item in $BACKUPS; do
        name="${item%%:*}"
        bootout_and_wait "$name"
        rm -f "$AGENTS/$(label "$name").plist"
        echo "прибрано: $(label "$name")"
    done
}

# $1 — список «ім'я:модуль» (SERVICES або BACKEND_SERVICES).
install_agents() {
    if [ ! -x "$PYTHON" ]; then
        echo "Немає $PYTHON — спершу: cd apps/backend && uv sync" >&2
        exit 1
    fi
    mkdir -p "$AGENTS" "$LOGS"
    chmod 700 "$LOGS"
    for item in $1; do
        name="${item%%:*}"
        module="${item#*:}"
        target="$AGENTS/$(label "$name").plist"
        render "$name" "$module" > "$target.tmp"
        plutil -lint "$target.tmp" >/dev/null
        mv "$target.tmp" "$target"
        # Оновлення: спершу зупинити наявний агент (SIGTERM → штатна зупинка, код 0).
        bootout_and_wait "$name"
        launchctl bootstrap "$DOMAIN" "$target"
        echo "запущено: $(label "$name") ($module)"
    done
}

uninstall_agents() {
    for item in $1; do
        name="${item%%:*}"
        target="$AGENTS/$(label "$name").plist"
        bootout_and_wait "$name"
        rm -f "$target"
        echo "прибрано: $(label "$name")"
    done
}

status_agents() {
    for item in $SERVICES $BACKEND_SERVICES $BACKUPS; do
        name="${item%%:*}"
        if launchctl print "$DOMAIN/$(label "$name")" >/dev/null 2>&1; then
            state="$(launchctl print "$DOMAIN/$(label "$name")" | awk -F' = ' '/^\tstate/ {print $2; exit}')"
            code="$(launchctl print "$DOMAIN/$(label "$name")" | awk -F' = ' '/last exit code/ {print $2; exit}')"
            echo "$(label "$name"): state=${state:-?} last_exit=${code:-—}"
        else
            echo "$(label "$name"): не встановлено"
        fi
    done
    environment_warnings
}

# Що зупиняє збір ліквідацій (T1.10): години, пропущені у сні Mac чи без БД, не докачати — лише прогалини.
environment_warnings() {
    if command -v pmset >/dev/null 2>&1; then
        power="$(pmset -g batt 2>/dev/null | sed -n "s/^Now drawing from '\(.*\)'.*/\1/p")"
        case "$power" in
            "") ;;
            "AC Power") echo "живлення: мережа (закрита кришка без зовнішнього монітора однаково присипляє Mac)" ;;
            *) echo "УВАГА: живлення — $power: caffeinate -s діє лише від мережі; кришка, «Сон» у меню чи низький заряд присплять Mac, і години ліквідацій у сні втрачаються" ;;
        esac
    fi
    docker_settings="${CTB_DOCKER_SETTINGS:-$HOME/Library/Group Containers/group.com.docker/settings-store.json}"
    if [ -f "$docker_settings" ] && grep -Eq '"[Aa]uto[Ss]tart"[[:space:]]*:[[:space:]]*false' "$docker_settings"; then
        echo "УВАГА: Docker Desktop не стартує при вході (Settings → General → Start Docker Desktop when you sign in): після перезавантаження колектор і воркер виходять з кодом 11 і чекають БД, доки Docker не запустять вручну"
    fi
}

render_one() {
    for item in $SERVICES $BACKEND_SERVICES; do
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
    echo "Невідома служба: ${1:-} (collector|worker|backend|backup-dump|backup-verify)" >&2
    exit 2
}

case "${1:-}" in
    install) install_agents "$SERVICES" ;;
    render) render_one "${2:-}" ;;
    uninstall) uninstall_agents "$SERVICES" ;;
    install-backend)
        install_agents "$BACKEND_SERVICES"
        echo "Перевірте: $0 status (last_exit=15 — у конфігу немає HOST_ID або API_TOKEN) і logs/backend/"
        ;;
    uninstall-backend) uninstall_agents "$BACKEND_SERVICES" ;;
    install-backup) install_backup_agents ;;
    uninstall-backup) uninstall_backup_agents ;;
    status) status_agents ;;
    *)
        echo "Використання: $0 install|uninstall|install-backend|uninstall-backend|install-backup|uninstall-backup|status|render <служба>" >&2
        exit 2
        ;;
esac
