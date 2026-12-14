# Віддалений доступ до ПК бота (Ubuntu) з ноутбука

Як керувати комп'ютером, на якому працює бот (нативна Ubuntu з GNOME), з ноутбука (macOS), у тому числі з іншої
мережі: термінал через SSH, екран через RDP, вебінтерфейс бота. Перший запуск бота описано в
[`getting-started.md`](getting-started.md), автозапуск — в [`autostart.md`](autostart.md).

**Модель безпеки.** На ПК бота лежать ключі біржі, тому:
- на роутері **не відкривається жоден порт**. Зв'язок іде через приватну мережу Tailscale (WireGuard), до якої
  потрапляють лише пристрої вашого акаунта;
- ззовні відкритий лише SSH (порт 22), лише на інтерфейсі Tailscale і лише за ключем;
- екран (RDP, порт 3389) ззовні закритий брандмауером і доступний лише через SSH-тунель;
- сервіси бота (API, вебінтерфейс, БД) і далі слухають лише `127.0.0.1` (AGENTS.md, інваріант 13), ноутбук бачить їх
  через той самий тунель. Перемикати їх на `0.0.0.0` не можна.

**Заглушки.** Підставте свої значення. Реальні імена, адреси, користувачів, паролі й відбитки **не записуйте в
репозиторій**:

| Заглушка | Що це | Де взяти |
| --- | --- | --- |
| `<pc>` | ім'я ПК у Tailscale | `tailscale status` на ПК |
| `<pc-ip>` | адреса ПК у Tailscale (`100.x.x.x`) | `tailscale ip -4` на ПК |
| `<user>` | користувач Ubuntu | `whoami` на ПК |
| `<rdp-user>` | окреме ім'я для RDP (не обов'язково збігається з `<user>`) | придумати на кроці 3 |

## 1. Tailscale (ПК і ноутбук)

На ПК:

```bash
curl -fsSL https://tailscale.com/install.sh | sh   # офіційний скрипт: репозиторій apt, пакет, служба tailscaled з автозапуском
sudo tailscale up                                  # друкує посилання для входу в акаунт Tailscale
tailscale status                                   # ПК у списку
```

На ноутбуці: Tailscale з App Store, вхід **тим самим акаунтом**. Після цього ноутбук видно в `tailscale status` на ПК.

Обов'язково:
- **login.tailscale.com → Machines → `<pc>` → «…» → Disable key expiry.** Інакше приблизно через 180 днів ПК вийде з
  мережі й чекатиме повторного входу;
- **двофакторна автентифікація** в акаунті, через який ви входите в Tailscale (Google, Apple, GitHub тощо). Хто
  зайде в цей акаунт, той може додати свій пристрій у вашу мережу.

## 2. SSH лише за ключем

На ПК:

```bash
sudo apt install openssh-server     # SSH-сервер на порту 22, автозапуск
```

На ноутбуці:

```bash
ssh <user>@<pc>                     # перший вхід: звірте відбиток ключа ПК і відповідайте yes
ssh-keygen -t ed25519               # якщо ключа ще немає; на питання — Enter
ssh-copy-id <user>@<pc>             # востаннє просить пароль Ubuntu
ssh -o PasswordAuthentication=no <user>@<pc>   # має пустити БЕЗ пароля
```

Відбиток ключа ПК для звірки (на ПК): `ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub`.

**Лише після того, як остання команда пустила без пароля**, вимкніть вхід за паролем на ПК:

```bash
echo 'PasswordAuthentication no' | sudo tee /etc/ssh/sshd_config.d/10-keys-only.conf
sudo systemctl restart ssh
```

Ubuntu бере перше знайдене значення параметра, тому префікс `10-` має бути меншим за інші файли в
`/etc/ssh/sshd_config.d/` (наприклад, `50-cloud-init.conf`). Уже відкриті SSH-сесії перезапуск не обриває.

## 3. Екран: віддалений робочий стіл GNOME (RDP)

Режим «спільний доступ до робочого столу» показує поточний сеанс, тобто те, що на моніторі. Усе налаштовується
для вашого користувача, без `sudo`. Виконуйте в терміналі **на самому ПК**, а не через SSH: службі потрібні
графічний сеанс і keyring.

```bash
d=~/.local/share/gnome-remote-desktop && mkdir -p "$d" && chmod 700 "$d"
openssl req -new -newkey rsa:4096 -days 3650 -nodes -x509 -subj "/CN=<pc>" \
  -keyout "$d/rdp-tls.key" -out "$d/rdp-tls.crt" && chmod 600 "$d/rdp-tls.key"
grdctl rdp set-tls-cert "$d/rdp-tls.crt"
grdctl rdp set-tls-key "$d/rdp-tls.key"
grdctl rdp disable-view-only        # керування мишею й клавіатурою, а не лише перегляд
grdctl rdp enable
grdctl rdp set-credentials          # запитає <rdp-user> і пароль; пароль окремий від пароля Ubuntu
systemctl --user enable --now gnome-remote-desktop.service
```

Перевірка:

```bash
grdctl status                       # Status: enabled, View-only: no, Username: (hidden)
```

`Username: (empty)` означає, що облікові дані не збереглися: повторіть `grdctl rdp set-credentials` і
`systemctl --user restart gnome-remote-desktop.service`. Відбиток сертифіката для звірки на ноутбуці — рядок
`TLS fingerprint` у `grdctl status`. Повідомлення `RDP server certificate is invalid` до встановлення сертифіката
стосується старого порожнього значення, на результат воно не впливає.

Те саме можна зробити в Налаштування → Система → Віддалений робочий стіл.

## 4. Брандмауер: ззовні лише SSH через Tailscale

На ПК:

```bash
sudo ufw default deny incoming                              # усі вхідні з'єднання блокуються
sudo ufw allow in on tailscale0 to any port 22 proto tcp    # виняток: SSH з пристроїв Tailscale
sudo ufw enable                                             # вмикає брандмауер і додає в автозапуск
sudo ufw status verbose
```

Очікуваний результат: `deny (вхідні), allow (вихідні)` і одне правило `22/tcp on tailscale0 ALLOW IN` (плюс
`(v6)`). Вихідні з'єднання (Bybit, Telegram, оновлення) брандмауер не чіпає. RDP 3389 серед дозволених немає, і
так має бути: до нього дістаються лише через тунель (крок 5).

Повторний запуск цих команд нічого не змінює: ufw пропускає вже наявне правило.

## 5. Ноутбук: тунель, екран, вебінтерфейс

Ярлик з тунелем (один раз), `~/.ssh/config` на ноутбуці:

```text
Host pc
  HostName <pc>
  User <user>
  LocalForward 3390 127.0.0.1:3389
  LocalForward 5173 127.0.0.1:5173
  LocalForward 8000 127.0.0.1:8000
```

`8000` — це `API_PORT` за замовчуванням. Якщо в `.env` ПК стоїть інший порт, підставте його.

**Windows App** (Microsoft, App Store) — один раз: **+** → Add PC → PC name `127.0.0.1:3390`, User account —
`<rdp-user>` і пароль RDP. Під час першого підключення звірте відбиток сертифіката (Show Certificate → SHA-256) з
`TLS fingerprint` на ПК і натисніть Continue.

**Щоразу:**

```bash
ssh pc            # вікно не закривати, поки працюєте
```

- екран: у Windows App відкрити `127.0.0.1:3390`;
- вебінтерфейс бота: `http://127.0.0.1:5173` у браузері ноутбука;
- термінал: це саме вікно `ssh pc`.

Закрили `ssh pc` — доступ до екрана й вебінтерфейсу закрито.

## 6. Обмеження

- **ПК не повинен засинати:** Налаштування → Живлення → вимкнути автоматичне призупинення. Сплячий ПК недоступний.
- **Після перезавантаження ПК** SSH працює одразу (`ssh` і `tailscaled` — системні служби), а екран — лише після
  входу в сеанс на самому ПК: спільний доступ показує вже відкритий сеанс. Бот від цього не залежить
  ([`autostart.md`](autostart.md)).
- **Заблокований екран — RDP не підключається.** GNOME (перевірено на GNOME Shell 50) не віддає заблокований
  сеанс у спільний доступ: Windows App доходить до «Configuring remote PC» і падає з `Unable to connect`,
  `Error code: 0x1`. Екран блокується сам після бездіяльності, тому це трапляється щоразу, коли ви не біля ПК.
  Розблокуйте сеанс через SSH і підключайтеся знову:

  ```bash
  ssh pc 'loginctl unlock-session "$(loginctl show-user "$USER" -p Display --value)"'
  ```

  Номер графічного сеансу береться автоматично (`Display` користувача), тож команда не залежить від перезавантажень.
  Екран розблокується й на моніторі ПК, тому після роботи заблокуйте його назад:

  ```bash
  ssh pc 'loginctl lock-session "$(loginctl show-user "$USER" -p Display --value)"'
  ```

  Перевірка стану: `ssh pc 'loginctl show-session "$(loginctl show-user "$USER" -p Display --value)" -p LockedHint'`
  (`yes` — заблоковано).
- **Без світла чи інтернету вдома** доступу немає, і сам бот про це не повідомить: у Telegram пише процес бота на
  цьому ПК. Сигнал дасть лише зовнішній сервіс dead-man's switch (`HEARTBEAT_URL`), і лише якщо з цього ПК раніше
  йшли ping-и ([`getting-started.md`](getting-started.md), розділ 2, «Dead-man's switch»).
- **Ноутбук — теж ключ до ПК** (SSH-ключ, пароль RDP): тримайте на ньому пароль входу і FileVault.

## 7. Якщо щось не так

| Симптом | Причина | Що зробити |
| --- | --- | --- |
| `ssh: … port 22: Connection refused` | на ПК немає SSH-сервера або він зупинений | крок 2, `systemctl is-active ssh` |
| `ssh` висне до тайм-ауту | Tailscale вимкнений на ноутбуці чи ПК, або немає правила ufw | `tailscale status` на обох; крок 4 |
| `Permission denied (publickey)` | ключ ноутбука не додано, а пароль вимкнено | додати публічний ключ у `~/.ssh/authorized_keys` на ПК (з консолі ПК) |
| Windows App: `0x104`, «the PC can't be found» | неправильне ім'я ПК або немає тунелю | PC name — `127.0.0.1:3390`, спершу `ssh pc`; System Settings → Privacy & Security → Local Network → Windows App |
| Windows App: `Unable to connect`, «Your admin might have ended your session», `Error code: 0x1` (після «Configuring remote PC») | екран ПК заблоковано; у журналі ПК (`journalctl --user -u gnome-remote-desktop.service`) — `Session creation inhibited` | розблокувати сеанс через SSH, розділ 6, «Заблокований екран» |
| Windows App не пускає з правильним паролем | облікові дані RDP не збереглися | `grdctl status` → `Username: (hidden)`; крок 3 |
| попередження про сертифікат | сертифікат власний, без центру сертифікації | звірити SHA-256 з `TLS fingerprint` у `grdctl status`; якщо не збігається — Cancel |
| `ssh pc` → `bind … Address already in use` | порт 3390, 5173 чи 8000 на ноутбуці вже зайнятий (наприклад, локальний `npm run dev`) | зупинити локальну програму або змінити лівий порт у `LocalForward` |

Чого не робити: не відкривати порти 22 і 3389 на роутері, не вмикати вхід за паролем назад, не перемикати сервіси
бота на `0.0.0.0`, не записувати в репозиторій реальні імена, адреси, користувачів і відбитки.
