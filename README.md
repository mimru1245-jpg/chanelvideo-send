# chanelvideo-send — /mm + /custom environments

Old `bot.py` is ignored. `app.py` is only the root/router.
One bot, two environments, switch by command. No `/api` command.

```
app.py          root: /start /mm /custom /cancel, startup, health
mm_mode.py      /mm environment: original app bot — preview, approve,
                censor thumb, title, queue, download + trim last 4s,
                upload, videosdb save
custom_mode.py  /custom environment: album algorithm (below), NO trim
censor.py       NudeNet thumbnail censor (censor_image_file)
config.py       all env settings
db.py           MongoDB: videosdb, counters, state, videohubdbbot_albums
state.py        per-admin active environment (mm/custom) — no conflicts
utils.py        album chunking, download, trim, record builder
```

## Commands
- `/start` — current environment + MM / Custom buttons
- `/mm` — MM environment ON (original app bot): `/page`, `/resume`,
  `/slug`, `/queue`, `/refresh`, preview, approve, censor thumb,
  title, background queue, trim last 4s, upload, save
- `/custom` — custom album environment
- `/done` — finish collecting (or just write `done`)
- `/cancel` — cancel current environment work

Only one environment is active per admin at a time. Switching clears
the other environment's half-finished work; the MM background queue
keeps running.

## Custom album algorithm (no trimming at all)
1. `/custom`
2. Send **album(s)** and/or **single** video / photo / audio /
   document items, any number (duplicates skipped, max
   `CUSTOM_MAX_ITEMS`, default 100). Album items and single items are
   all collected — nothing is missed. One status message shows count
   + album plan.
3. Write **`done`** (or `/done`).
4. Album plan: an album stays an album; single items are made into
   album(s). Telegram albums hold max 10. Photo+video mix together,
   audio only with audio, documents only with documents, animation
   alone. Example: 25 videos = 3 albums (10 + 10 + 5). A single item
   alone is posted as a single message.
5. Bot asks for a **thumbnail photo** → `censor.py` checks/masks it →
   preview with **Use Censored / Use Original / Another Thumb**.
6. Bot asks for a **headline**.
7. **No trim** — media uploads exactly as sent. Thumbnail + album(s)
   post to `DB_CHANNEL_ID`, record saves in `videosdb` (new
   structure) + each album in `videohubdbbot_albums` so
   videohubdbbot can expand any single ID.

Saved record:
```json
{
  "id": 123, "unique_id": "abcdefg", "slug": "custom-abcdefg",
  "source": "custom", "channel_id": -1001234567890,
  "channel_main_thumb_msg_id": null,
  "channel_custom_thumb_msg_id": 900,
  "channel_video_msg_id": 901,
  "channel_video_msg_ids": [901, 902, 903],
  "media_count": 3, "album_count": 1, "is_album": true,
  "media_types": {"video": 3}, "duration": "04:32",
  "title": "Headline", "title_custom": "Headline",
  "created_at": "..."
}
```
MM environment records use the same fields with `source: "mm"`,
`channel_video_msg_ids: [<one id>]`.

If upload/save fails midway, already-uploaded channel messages are
deleted (no orphans) and the headline can be resent to retry.

## Run
```bash
cp .env.example .env   # fill BOT_TOKEN, API_BASE_URL, DB_CHANNEL_ID,
                       # ADMIN_IDS, MONGO_URI
pip install -r requirements.txt
python app.py
```
Docker: `docker build -t chanelvideo-send . && docker run --env-file .env chanelvideo-send`
(ffmpeg included; health check on `PORT` `/health`).

Optional: put `640m.onnx` next to the code for the bigger censor model,
otherwise the default NudeNet model is used.

## Railway + Local Bot API server
If the bot and the `telegram-bot-api` server are **two separate Railway
services** (separate containers/filesystems), use:
```env
BOT_API_URL=http://<api-service>.railway.internal:8081
BOT_API_IS_LOCAL=false
```
`BOT_API_IS_LOCAL=true` only when bot and API server run in the **same
container / same filesystem**, because then file paths are passed
directly instead of uploading file contents. With separate Railway
services, `true` makes uploads/downloads look for files on the wrong
filesystem and fail. `false` still uses your Local Bot API server (big
file limits), files just travel over HTTP. `BOT_API_URL` is the server
base only — no `/bot<token>` suffix.

## Thumbnail download failure (local API 404)
Censor needs to download the thumbnail. Download now rechecks:
local API 3 attempts (fresh getFile each time), then Telegram
official cloud API fallback. If all fail, the bot warns in chat
with the local API URL + error and shows **Recheck Censor** /
**Use Original** buttons. Use Original uploads the thumbnail to
the DB channel via Telegram official API (local API fallback if
official rejects the file_id). A persistent 404 on
`/file/bot<token>/...` means the local server does not have the
file (wrong service URL, multiple replicas, or no volume) — check
`BOT_API_URL` points at the telegram-bot-api service and
`BOT_API_IS_LOCAL=false` for separate Railway services.

## Watermark + ZIP (2026-12-28)
- `watermark.json`: two ad texts, separate px sizes, color, opacity,
  position (left-middle/left-bottom/...), pixel margins, show_seconds.
  Set text1/text2 before deploying (placeholder text = watermark skipped).
  Timing: <60s video shows once at halfway; longer shows every 30s for 3s.
  Applies to every video in /custom and /mm. Quality: same resolution/FPS,
  crf 18, audio copied.
- /custom accepts a .zip document: unzips and takes video/photo/audio
  inside (nested folders too) as custom items.
- Live status messages: receiving, censoring (bar+seconds), watermark
  rendering %, album sending.
- Watermark selection: after headline in /custom, choose all videos /
  all photos / both / first N media / none. Photo watermark uses the
  same watermark.json text/size/color/position, always visible.
- Preview before channel: /custom and /mm both send a preview with
  Approve/Cancel; nothing uploads or saves until Approve. In /mm the
  queue waits while a preview is pending (1 hour timeout = cancel).
