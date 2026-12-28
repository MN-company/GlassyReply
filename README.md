# GlassyReply

[![GitHub Pages](https://img.shields.io/badge/demo-live-2ea44f?style=for-the-badge&logo=githubpages&logoColor=white)](https://mn-company.github.io/GlassyReply/)
[![Python](https://img.shields.io/badge/Python-telegram%20bot-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Gmail](https://img.shields.io/badge/Gmail-API-EA4335?style=for-the-badge&logo=gmail&logoColor=white)](https://developers.google.com/gmail/api)
[![Telegram](https://img.shields.io/badge/Telegram-inline%20actions-26A5E4?style=for-the-badge&logo=telegram&logoColor=white)](https://core.telegram.org/bots)
[![Gemini](https://img.shields.io/badge/Gemini-draft%20replies-8E75B2?style=for-the-badge&logo=googlegemini&logoColor=white)](https://ai.google.dev/)
[![Pixel Tracking](https://img.shields.io/badge/Pixel%20tracking-reply%20telemetry-62d9ff?style=for-the-badge)](docs/pixel-tracker-research.md)
[![Cloudflare](https://img.shields.io/badge/Cloudflare-optional%20worker-F38020?style=for-the-badge&logo=cloudflare&logoColor=white)](https://workers.cloudflare.com/)
[![License](https://img.shields.io/github/license/MN-company/GlassyReply?style=for-the-badge)](LICENSE)

**Know when your Gmail messages are opened. Your own server, no signature, no third party.**

An extension for Chrome and Safari adds an invisible pixel to the emails you send from Gmail and
shows what happened next to each one in Sent:

| Mark | Meaning |
|---|---|
| ○ | No signal: not opened, or images are blocked |
| ◐ | Only loaded automatically by the mail service |
| ● | Probably opened (hover for how many times and when) |
| ↩ | The recipient replied |
| ? | Cannot tell: the mail app loads images even if nobody reads |

> The first version, a Telegram bot with Gemini drafts, is still in this
> repository and documented [further down](#version-1-telegram-bot).

## Install

You need Chrome or Safari 18.4+ on a Mac, Node.js 22 and a free Cloudflare account.

**1. Deploy the tracker**

```bash
cd tracker && npm install
```
```bash
npx wrangler d1 create glassyreply-tracker
```

Paste the printed `database_id` into `tracker/wrangler.toml`, then:

```bash
npm run deploy
```

Choose a long random key and store it on the server. Keep it at hand for step 2:

```bash
npx wrangler secret put API_KEY
```

**2. Load the extension in Chrome**

Open `chrome://extensions`, turn on Developer mode, choose *Load unpacked* and
pick the `extension` folder. In the page that opens, enter the tracker address
and the key, save, and reload Gmail.

**Or load it in Safari**

Both browsers use the same `extension` folder. Safari has three ways in:

| Way | Needs | Lasts |
|---|---|---|
| *Settings → Developer → Add Temporary Extension…*, then pick the folder | Nothing | Until Safari quits, 24 hours at most |
| App from the *Build Safari app* workflow (Actions → latest run → Artifacts) | *Allow unsigned extensions* in the Developer settings | That setting resets whenever Safari quits |
| Your own build with Xcode, signed with your Apple ID | Xcode | Longer, but free signatures may expire and need a rebuild |

The Developer tab appears after turning on *Settings → Advanced → Show features
for web developers*. For the Xcode route:

```bash
xcrun safari-web-extension-packager extension --app-name GlassyReply --macos-only
```

Then allow the extension on `mail.google.com` when Safari asks. Safari has no
notifications for extensions, so the toolbar icon shows a count instead.

**What to expect**

An eye appears next to Send. Green means the email will be tracked; click it to
turn tracking off for that email. **No eye means the email is not tracked.**

## How it decides

The hard part is not the pixel, it is telling people from machines. Each request
is classified by its headers and network, then all requests for a message are
judged together with the time since sending (`tracker/src/classify.ts` and
`tracker/src/verdict.ts`).

- Gmail prefetches images with one user agent and displays them with another.
- Outlook's scanners run headless Chrome from Microsoft's network.
- Apple Mail Privacy Protection downloads everything, so it is never an open.
- Your own views are detected in Gmail and discarded.
- A reply, seen when Gmail shows the thread, overrides everything else.

The sources are in [docs/pixel-tracker-research.md](docs/pixel-tracker-research.md).

## Limits

- An open is always *probable*, never proof that somebody read the message.
- Only emails sent with the Send button or Ctrl/Cmd+Enter in Gmail on desktop
  Chrome or Safari are tracked. The phone app and scheduled sends are not.
- Reading your own Sent copy on a phone can count as an open.
- With several recipients you learn that someone opened it, not who.
- The rules come from published measurements and can age. Gmail's page structure
  can change too: everything that depends on it is in `extension/gmail.js`.

## Data and responsibility

The server stores random message ids, times and request headers, never addresses,
subjects or IP addresses. Those ids are linked to recipients only inside your
browser. Records are deleted after 180 days. Tracking email opens may require
consent where you live; whoever deploys this is responsible for that.

## Check the rules against real mailboxes

Send a tracked email to a mailbox of yours on another service, open it, then list
the raw requests. The id is the 22-character code in the pixel address
(*Show original* in Gmail):

```bash
curl -H "Authorization: Bearer $API_KEY" https://YOUR-TRACKER.workers.dev/api/events/MESSAGE_ID
```

## Extension and tracker tests

```bash
cd tracker && npm test && npm run typecheck
```
```bash
node --test extension/test/*.mjs
```

`node tests/e2e/run.mjs` runs the real extension against a local tracker and a
stand-in Gmail page. It needs Playwright with Chromium. `SAFARI_MODE=1` repeats it
without the APIs Safari lacks, which is not the same as testing in Safari.

---

# Version 1: Telegram bot

**A one-user Gmail triage assistant with Gemini drafts and self-hosted reply telemetry.**

GlassyReply watches Gmail, forwards new inbox messages to Telegram, generates
Gemini-assisted reply drafts, and lets the owner act from inline keyboards:
send, save draft, trash, star, label, forward, and download attachments.

The project is built for personal email operations: fast triage, quick reply
drafting, private configuration, delivery feedback, and deployment on a small
self-hosted runtime.

## What it solves

- Turn Gmail into a Telegram-native triage workflow
- Generate draft replies without opening the inbox first
- Keep actions explicit through owner-only inline buttons
- Configure the bot from Telegram or a signed private dashboard
- Run locally, in Docker, or on Fly.io with persistent SQLite state
- Attach self-hosted pixel telemetry to outbound HTML drafts
- Separate noisy proxy fetches from likely human opens using confidence scoring

## Architecture

```mermaid
flowchart LR
    A["Gmail API"] --> B["GlassyReply bot"]
    B --> C["Telegram owner"]
    B --> D["Gemini API"]
    B --> E["SQLite state"]
    B --> F["Private dashboard"]
    B --> G["Signed pixel routes"]
    G --> H["Open confidence scoring"]
```

## Core capabilities

- Gmail inbox polling with optional Gmail Push wake-up
- Telegram inline keyboards for direct message actions
- Gemini-powered reply drafting
- Attachment download flow
- Labels, stars, trash, forwarding, draft creation, and send actions
- Owner claim flow through `/start`
- Guided setup through `/setup`
- Private signed dashboard for runtime configuration
- SQLite persistence for settings, Gmail state, and pending follow-ups
- Reply telemetry with signed image, CSS background, dark-mode, and font routes
- Telegram stats that separate proxy fetches, likely human opens, and reopens
- Docker and Fly.io deployment support
- Optional Cloudflare Worker for separate edge-hosted tracking experiments

## Technical foundation

- **Runtime**: Python 3.11+
- **Bot layer**: Telegram Bot API
- **Mail layer**: Gmail API + OAuth Web client
- **AI layer**: Gemini API
- **Web layer**: Quart routes for landing, dashboard, OAuth callback, health,
  Gmail push, and pixel telemetry
- **Telemetry layer**: signed tracking tokens, multi-route pixels, confidence
  scoring, proxy classification, optional Worker mode
- **State**: SQLite and local JSON token files
- **Deploy**: Docker, Docker Compose, Fly.io, optional Cloudflare Worker
- **Tests**: Python unit tests and Worker dry-run checks

## Quick start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python3 tg_email.py --mode polling
```

Then open Telegram:

1. Send `/start` to claim the bot owner.
2. Send `/setup` and follow the guided configuration.
3. Add a Gemini API key.
4. Upload Google OAuth Web client credentials.
5. Connect Gmail through the generated login link.

## Required configuration

At minimum:

```env
TELEGRAM_BOT_TOKEN=...
```

Common runtime paths:

```env
DATA_DIR=./data
STATE_DB_PATH=./data/state.db
GMAIL_TOKEN_PATH=./data/token.json
GMAIL_CREDENTIALS_PATH=./data/credentials.json
PUBLIC_BASE_URL=http://127.0.0.1:8080
```

Most values can also be configured later through Telegram or the private
dashboard.

## Deployment options

### Docker

```bash
docker compose up --build
```

### Fly.io

GlassyReply can run on Fly with a persistent volume mounted at `/app/data`.
The bot supports polling, webhook mode, Gmail Push wake-up, and health checks.

## Pixel tracking and reply telemetry

GlassyReply includes a self-hosted telemetry layer for outbound HTML replies.
The goal is not to pretend that email opens are perfect truth; the goal is to
extract useful delivery feedback from a messy environment where Gmail image
proxy, Apple Mail Privacy Protection, security scanners, and real humans can
all fetch remote assets.

The telemetry system supports:

- signed pixel URLs so events cannot be spoofed casually
- same-app tracking routes on Fly:
  - `/track/img/...`
  - `/track/bg/...`
  - `/track/dark/...`
  - `/track/font/...`
- optional Cloudflare Worker mode for a separate edge-hosted tracker
- webhook-secret validation before parsing telemetry events
- confidence scoring for likely human opens
- separation between proxy fetches, probable opens, and probable reopens
- readable timestamps using the configured timezone
- Telegram-side stats for tracked drafts

Tracked replies are handled carefully: the draft can be edited cleanly first,
then sent with tracking only when the owner explicitly chooses the tracked send
flow from Telegram. This avoids counting the owner's own Gmail draft editing as
an open event.

This feature should be used carefully and only in contexts where tracking is
allowed and appropriate.

## Tests

```bash
python3 -m unittest discover -s tests -v
npm run worker:check
```

## Files worth knowing

- `tg_email.py`: bot runtime, Gmail wrapper, Quart server, SQLite state
- `src/index.ts`: optional Cloudflare Worker telemetry route
- `scripts/pixel_smoke_test.py`: local telemetry smoke-test helpers
- `docs/pixel-tracker-research.md`: notes on email-client tracking limits

## Security notes

- Only the configured Telegram owner can use bot handlers.
- Dashboard links are signed and time-limited.
- Gmail OAuth uses a Web client callback.
- Push and telemetry webhook secrets are checked before parsing payloads.
- Pixel tokens are signed.
- Gmail state and bot settings persist in SQLite.

## Project status

GlassyReply is a personal automation project. The core triage, setup,
configuration, and deployment paths are present; advanced telemetry should be
treated as optional and experimental.
