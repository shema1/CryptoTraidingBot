#!/usr/bin/env bash
# SSH-тунель до БД віддаленого комп'ютера для читання даних з Mac (docs/runbooks/remote-read-access.md).
# Локальний кінець — лише 127.0.0.1:$RO_PORT; віддалений — 127.0.0.1:5432 (БД там не слухає назовні).
# Використання:
#   scripts/remote/tunnel.sh up       # підняти тунель у фоні
#   scripts/remote/tunnel.sh status   # чи живий
#   scripts/remote/tunnel.sh down     # закрити
# Адреса віддаленого в репозиторій не пишеться: змінна REMOTE_SSH або `git config --local ctb.remote user@host`.
set -euo pipefail

REMOTE="${REMOTE_SSH:-$(git -C "$(dirname "$0")" config --get ctb.remote || true)}"
if [ -z "$REMOTE" ]; then
    echo "Немає адреси віддаленого: git config --local ctb.remote user@host (або змінна REMOTE_SSH)" >&2
    exit 2
fi
RO_PORT="${RO_PORT:-15432}"
CONTROL="${TMPDIR:-/tmp}/ctb-ro-tunnel-${RO_PORT}.sock"

case "${1:-}" in
    up)
        if ssh -S "$CONTROL" -O check "$REMOTE" 2>/dev/null; then
            echo "тунель уже піднято: 127.0.0.1:$RO_PORT"
            exit 0
        fi
        # -f: у фоні після автентифікації; ExitOnForwardFailure: якщо порт зайнятий — помилка, а не мовчання.
        ssh -f -N -M -S "$CONTROL" \
            -o BatchMode=yes -o ConnectTimeout=15 \
            -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=3 \
            -L "127.0.0.1:${RO_PORT}:127.0.0.1:5432" "$REMOTE"
        echo "тунель піднято: 127.0.0.1:$RO_PORT → $REMOTE:127.0.0.1:5432"
        ;;
    status)
        if ssh -S "$CONTROL" -O check "$REMOTE" 2>/dev/null; then
            echo "тунель живий: 127.0.0.1:$RO_PORT"
        else
            echo "тунеля немає"
            exit 1
        fi
        ;;
    down)
        ssh -S "$CONTROL" -O exit "$REMOTE" 2>/dev/null && echo "тунель закрито" || echo "тунеля не було"
        ;;
    *)
        echo "Використання: $0 up|status|down" >&2
        exit 2
        ;;
esac
