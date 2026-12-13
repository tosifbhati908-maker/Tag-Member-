# Telegram Smart Auto-Tagger & Reply Controller

A full-stack FastAPI + Telethon web dashboard designed for **GitHub -> Railway** deployment.

## Features
- **Alternate-Message Tagging Rule**: Tags a user on their 1st message, skips the 2nd, tags on the 3rd, and so on up to `10` tags.
- **Per-User 30-Minute Cooldown**: Once a user hits `10` tags, only that specific user enters a `30-minute` cooldown while other users in the group continue getting tagged normally.
- **Multi-Group Engine (20+ Groups)**: Select and toggle any number of joined groups directly from the dashboard.
- **Anti-Ban Shield**:
  - Direct Reply Mode (no `@username` spam flags)
  - Randomized human-like jitter delay (`3.5s - 6.5s` default)
  - Per-minute global rate limiter
  - Automatic `FloodWaitError` sleep & resume handler
  - Auto-skip bots, group admins, and self messages

## Quick Deploy on Railway
1. Upload all files in this repository to a new **GitHub** repo.
2. Go to [Railway](https://railway.app/), click **New Project -> Deploy from GitHub repo**, and select your repository.
3. (Recommended) Attach a **Railway Volume** mounted at `/app/data` so your Telegram session and settings survive restarts.
4. Open the generated Railway public domain URL.
5. Enter your Telegram `API ID`, `API Hash` (from `my.telegram.org`), and phone number to log in via OTP/2FA.
6. Select up to 20+ target groups, set your reply template, and click **Start Engine**.
