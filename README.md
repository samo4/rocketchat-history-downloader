# Export and Download Rocket.Chat Logs, History and Attachments

## TLDR

run `run.sh` for an incremental export and attachment download.

## Overview

`export-history.py` downloads the raw JSON history of every room your account
can read: joined public channels, private groups, discussions, teams, direct
messages and, optionally, public channels you have not joined. It stores one
JSON file per room per UTC day and remembers how far it got, so you can re-run
it periodically.

`download-attachments.py` downloads every uploaded file (images, PDFs and
others) referenced by the exported history.

## Setup

Requires Python 3.8 or later and `requests`.

    python -m venv .venv
    .venv/bin/pip install -r requirements.txt      # Windows: .venv\Scripts\pip
    cp settings.cfg.EXAMPLE settings.cfg

In `settings.cfg`, set `server` and either a personal access token
(`user_id` + `auth_token`, created under _My Account → Personal Access
Tokens_) or `user` + `pass`. A token is recommended, because password login
does not work with 2FA or SSO.

## Usage

```
python export-history.py settings.cfg              # incremental: new messages since last run
python export-history.py --full settings.cfg       # re-sweep everything (repairs gaps, picks up edits)
python export-history.py -c room-name settings.cfg # a single room (name or _id)
python export-history.py -s 2020-01-01 -e 2020-12-31 -r settings.cfg   # one-off window, state untouched

python download-attachments.py settings.cfg        # all files, resumable
python download-attachments.py --dry-run settings.cfg
python download-attachments.py --thumbnails settings.cfg   # also server-made thumbnails
```

### Viewer and search

```
python viewer.py settings.cfg        # indexes new/changed day files, opens http://127.0.0.1:8765
python viewer.py --reindex settings.cfg
```

`viewer.py` builds an SQLite FTS5 index (`archive.sqlite`) and serves a local
web UI. The server listens on 127.0.0.1 only. The UI offers:

- **Search:** full-text search across all rooms (`words`, `"phrase"`,
  `prefix*`, `-exclude`), filtered by room, user, date range or "with files".
- **Room browsing:** a room timeline with older/newer paging and a jump to any
  date.
- **Threads:** a thread panel. Thread replies found by search open inside
  their thread.
- **Message details:** quoted replies, including their images, with a link to
  the original message. Also images, files, video, link previews, reactions
  and edit markers.

Images come from `attachments/`. If a file has not been downloaded yet, the
viewer falls back to the small blurred preview embedded in the message.

`run.sh` runs an incremental export followed by an attachment download, so you
can schedule it with cron or Task Scheduler.

## Output

```
history-files/<room>/<YYYY-MM-DD>.json   {"messages": [...newest first...], "success": true}
attachments/<room>/<YYYY-MM-DD>_<fileId>_<name>
attachments/_index.jsonl                 file id -> room, message, thread, author, ts, path
```

Each run merges messages into the existing day files by message `_id`:

- Running again never duplicates anything.
- Edits are updated.
- Messages later deleted on the server are kept locally.

Thread replies are part of the room history. Their `tmid` field holds the id of
the thread's parent message.

## How it treats the server

- **Few requests.** History is paged with a cursor, newest to oldest, fetching
  `page_size` messages per request (default 1000). A full sweep of about 500k
  messages takes a few hundred calls; an incremental run takes about 2 calls
  per room.
- **Rate limits.** Rocket.Chat limits REST calls per user per endpoint and
  reports the budget in the `X-RateLimit-Limit`, `-Remaining` and `-Reset`
  headers. The exporter issues REST calls one at a time, at most one every
  `pause_seconds`. Parallel calls would only drain the same per-user budget
  faster. When the remaining budget runs low, it sleeps until the window
  resets. On HTTP 429 or `error-too-many-requests` it waits as instructed, and
  it retries server errors with exponential backoff.
- **Attachment downloads.** `/file-upload/` is not covered by the REST rate
  limiter. A small thread pool (`download_workers`, default 4) is used, and
  every worker backs off on 429 or 503 responses.

## Limitations

- Servers usually hide some system messages from history (for example "user
  added" and "user removed"), so a room's message counter can be higher than
  the number of messages exported.
- Livechat rooms are skipped.
- Not archived:
  - user avatars
  - custom emoji images
  - images in link previews (they are hosted on outside sites)
  - earlier versions of edited messages (only the current text and the
    edit time are kept)
