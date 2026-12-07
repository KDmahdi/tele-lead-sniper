# Telegram Outreach Listener & Project Scout (`tg_listener`)

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Telethon](https://img.shields.io/badge/Telethon-MTProto_User_Client-26A5E4?logo=telegram&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-3-003B57?logo=sqlite&logoColor=white)

An asynchronous MTProto Telegram user-client built with Telethon that monitors target freelance and job channels in real time, filters out irrelevant posts via Persian/Arabic text normalization, validates extracted user handles, and executes rate-limited, single-touch initial outreach with SQLite deduplication and Saved Messages (`me`) reporting.

---

## Key Features

- **Concurrent Multi-Channel Monitoring**: Subscribes to `events.NewMessage` across multiple public or private Telegram channels and supergroups simultaneously using normalized peer IDs (`utils.get_peer_id`).
- **Persian & Arabic Glyph Normalization**: Normalizes Arabic character variants (`ي` -> `ی`, `ك` -> `ک`, `ى` -> `ی`, `أ/إ` -> `ا`, `ة` -> `ه`) and zero-width non-joiners (`\u200c`) before evaluating `BLACKLIST_WORDS` to prevent filter bypasses.
- **Strict Handle Extraction & Entity Validation**: Parses `@username` and `t.me/<username>` links via lookbehind-guarded regex (ignoring email addresses and reserved Telegram paths) and resolves each candidate through `client.get_entity` to reject bots, channels, groups, the source chat, and your own account.
- **Crash-Safe SQLite Deduplication (`ContactStore`)**: Registers each candidate immediately with a `pending` state in `history.db` (`COLLATE NOCASE` unique index) before network resolution, transitioning to `sent`, `failed`, `invalid`, or `dry_run` so concurrent messages or process restarts never trigger duplicate DMs.
- **Human-Like Jitter & RPC Exception Handling**: Introduces randomized `asyncio.sleep` intervals (`REPLY_DELAY_RANGE`) prior to outreach and gracefully handles `FloodWaitError` (auto-sleeping and retrying once), `UserPrivacyRestrictedError`, `UserNotMutualContactError`, `UserIsBlockedError`, and `ChatWriteForbiddenError`.
- **Automated Saved Messages Audit Trail**: Dispatches structured Persian outreach reports—containing `@username`, numeric Telegram ID, source channel title, message ID, timestamp, and a 300-character message snippet—to Saved Messages (`me`).
- **Built-In Dry-Run Mode**: Leaving `MESSAGE_TEMPLATE` empty runs the full extraction, validation, and SQLite logging pipeline without sending any direct messages.

---

## Tech Stack

| Layer | Technology | Purpose |
| :--- | :--- | :--- |
| **Runtime & Language** | Python 3.10+ (`asyncio`) | Asynchronous event loop and type-annotated pipeline (`from __future__ import annotations`) |
| **Telegram Protocol** | Telethon (`MTProto`) | User-client authentication, real-time `NewMessage` event handling, and entity resolution |
| **Persistence** | SQLite3 (`sqlite3`) | Local transactional state store (`history.db`) for idempotent contact deduplication |
| **Text Processing** | Python `re` & `str.maketrans` | Unicode glyph normalization and boundary-safe handle extraction |
| **Observability** | `logging.handlers.RotatingFileHandler` | Dual console + size-rotated file logging (`listener.log`, 2 MB x 3 backups) |

---

## Directory Structure

```text
tg-listener/
├── tg_listener.py           # Main entry point, configuration, SQLite store, and event pipeline
├── requirements.txt         # Python package dependencies (telethon)
├── client_session.session   # Telethon MTProto auth session file (auto-generated on first login)
├── history.db               # SQLite database tracking processed handles and statuses (auto-generated)
├── listener.log             # Rotating application runtime logs (auto-generated)
└── README.md                # Project documentation
```

---

## Setup & Installation

### 1. Prerequisites

- **Python 3.10 or higher** (`python3 --version`)
- A **Telegram account** with active API credentials (`API_ID` and `API_HASH`) from [my.telegram.org](https://my.telegram.org)

### 2. Clone & Install Dependencies

```bash
git clone [https://github.com/KDmahdi/tg-listener.git](https://github.com/KDmahdi/tg-listener.git)
cd tg-listener
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Configure `tg_listener.py`

Open `tg_listener.py` and configure the constants in Section `1) CONFIGURATION`:

```python
API_ID: int = 2040
API_HASH: str = "b18441a1ff607e10a989891a5462e627"
SESSION_NAME: str = "client_session"

TARGET_CHANNELS: list = [
    "[https://t.me/freelancer_job](https://t.me/freelancer_job)",
    "@example_channel",
    -1001234567890,
]

BLACKLIST_WORDS: list[str] = [
    "مجری هستم",
    "نمونه کار",
    "تبلیغات",
    "استخدام حضوری",
    "ادمین",
]

# Leave empty ("") to enable DRY-RUN mode
MESSAGE_TEMPLATE: str = "سلام. وقتتون بخیر. جزئیات پروژه رو بررسی کردم و برای همکاری آماده هستم."
```

### 4. Run the Listener

```bash
python3 tg_listener.py
```

On the first launch, Telethon prompts interactively in the terminal for your phone number and Telegram login verification code, creating `client_session.session` for passwordless subsequent runs.

---

## Usage & Runtime Output

### Console Log Flow

When a qualifying post arrives in one of the monitored channels, `ChannelListener` executes the 6-stage pipeline and logs each step:

```text
2026-12-07 10:15:02 | INFO     | logged in as mahdi_dev (id=194827361)
2026-12-07 10:15:03 | INFO     | target resolved: '[https://t.me/freelancer_job](https://t.me/freelancer_job)' -> id -1001482910421 (Freelancer Jobs)
2026-12-07 10:15:03 | INFO     | listening on 1 channel(s) — press Ctrl+C to stop.
2026-12-07 10:18:41 | INFO     | new message #8421 from «Freelancer Jobs»
2026-12-07 10:18:41 | INFO     | candidates: @client_handle
2026-12-07 10:18:42 | INFO     | waiting 5.4s before DM to @client_handle ...
2026-12-07 10:18:47 | INFO     | initial message delivered to @client_handle — reporting.
```

### Saved Messages (`me`) Report Format

After every successful outreach message, `build_report()` sends an audit card to your Saved Messages:

```text
گزارش مخاطب جدید
─────────────────────
شناسه: @client_handle
آیدی عددی: 519283746
مبدأ پیام: Freelancer Jobs
شناسه پیام: 8421
زمان ارسال: 2026-12-07 10:18:49 +0330
متن پیام: نیازمند برنامه نویس فرانت اند مسلط به Next.js و TypeScript برای طراحی داشبورد مدیریتی ...
```

### Querying Processed Contacts in SQLite

Inspect outreach states directly from `history.db`:

```bash
sqlite3 history.db "SELECT username, status, source_channel, created_at FROM contacted_users ORDER BY id DESC LIMIT 10;"
```

---

## Architecture & Configuration Reference

### Event Processing Pipeline

```text
events.NewMessage
  └─► 1. is_blacklisted()       # Normalize Persian/Arabic glyphs & match BLACKLIST_WORDS
        └─► 2. extract_usernames()  # Extract unique @user & t.me/user handles
              └─► 3. ContactStore.exists() # Deduplicate & reserve row as 'pending'
                    └─► 4. resolve_valid_user() # Verify human User (exclude bots/chats/self)
                          └─► 5. send_initial_message() # Randomized delay + single DM
                                └─► 6. log_to_saved_messages() # Audit report to 'me'
```

### Configuration Parameters

| Constant | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `API_ID` | `int` | `2040` | Telegram application API ID from `my.telegram.org`. |
| `API_HASH` | `str` | `"..."` | Telegram application API hash string. |
| `SESSION_NAME` | `str` | `"client_session"` | Base filename for the Telethon `.session` file. |
| `TARGET_CHANNELS` | `list` | `[...]` | List of `@usernames`, `t.me/` URLs, or numeric `-100...` peer IDs to monitor. |
| `BLACKLIST_WORDS` | `list[str]` | `[...]` | Case- and glyph-insensitive phrases that cause an incoming post to be skipped. |
| `MESSAGE_TEMPLATE` | `str` | `"""..."""` | Initial DM text sent to validated users. Setting `""` activates Dry-Run mode. |
| `DB_PATH` | `str` | `"history.db"` | Path to the SQLite deduplication database. |
| `LOG_FILE` | `str` | `"listener.log"` | Path to the rotating log file (`2 MB` max size, `3` backups). |
| `INCOMING_ONLY` | `bool` | `True` | Ignores outgoing messages sent by your own account when `True`. |
| `REPLY_DELAY_RANGE` | `tuple[float, float]` | `(3.0, 8.0)` | Minimum and maximum random delay (in seconds) before sending a DM. |
| `SAVED_LOG_DELAY` | `float` | `2.0` | Delay (in seconds) between sending the DM and logging to Saved Messages. |
| `MESSAGE_SNIPPET_LIMIT` | `int` | `300` | Maximum character length of the source message excerpt included in reports. |

### SQLite `contacted_users` Status Lifecycle

| Status | Meaning |
| :--- | :--- |
| `pending` | Handle extracted and locked in SQLite prior to network resolution (prevents race conditions). |
| `sent` | Valid human user resolved and `MESSAGE_TEMPLATE` delivered successfully. |
| `dry_run` | Valid human user resolved while `MESSAGE_TEMPLATE` was empty; no DM sent. |
| `invalid` | Handle does not exist, belongs to a bot/channel/group, or matches your own/source username. |
| `failed` | Delivery blocked by user privacy settings (`UserPrivacyRestrictedError`), mutual-contact rules, or RPC error. |

---

## Disclaimer & License

- **Usage Policy**: Automated user-clients (`MTProto`) are subject to Telegram's Terms of Service and anti-spam limits. Keep `REPLY_DELAY_RANGE` conservative and only contact relevant public listings to avoid account restrictions.
- **License**: Unlicensed / Private Repository.
