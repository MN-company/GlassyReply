# GlassyReply

[![GitHub Pages](https://img.shields.io/badge/demo-live-2ea44f?style=for-the-badge&logo=githubpages&logoColor=white)](https://mn-company.github.io/GlassyReply/)
[![Python](https://img.shields.io/badge/Python-telegram%20bot-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Gmail](https://img.shields.io/badge/Gmail-API-EA4335?style=for-the-badge&logo=gmail&logoColor=white)](https://developers.google.com/gmail/api)
[![Telegram](https://img.shields.io/badge/Telegram-inline%20actions-26A5E4?style=for-the-badge&logo=telegram&logoColor=white)](https://core.telegram.org/bots)
[![Gemini](https://img.shields.io/badge/Gemini-draft%20replies-8E75B2?style=for-the-badge&logo=googlegemini&logoColor=white)](https://ai.google.dev/)
[![Pixel Tracking](https://img.shields.io/badge/Pixel%20tracking-reply%20telemetry-62d9ff?style=for-the-badge)](docs/pixel-tracker-research.md)
[![Cloudflare](https://img.shields.io/badge/Cloudflare-optional%20worker-F38020?style=for-the-badge&logo=cloudflare&logoColor=white)](https://workers.cloudflare.com/)
[![License](https://img.shields.io/github/license/MN-company/GlassyReply?style=for-the-badge)](LICENSE)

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
