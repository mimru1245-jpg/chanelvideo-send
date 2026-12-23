# chanelvideo-send v2 — root + mode modules

Old `bot.py` is ignored. `app.py` is only the root/router.

```
app.py          root: /start /api /custom /mmbaba /exit /cancel, startup, health
api_mode.py     /api mode: API preview, approve, censor thumb, title, queue,
                download + trim last 4s, upload, videosdb save
custom_mode.py  /custom + /mmbaba album algorithm (below)
censor.py       NudeNet thumbnail censor (censor_image_file)
config.py       all env settings
db.py           MongoDB: videosdb, counters, state, videohubdbbot_albums
state.py        per-admin active mode (api/custom/off) — no conflicts
utils.py        album chunking, download, trim, record builder
```

## Commands
- `/start` — mode menu with buttons
- `/api` — API mode ON: `/page`, `/resume`, `/slug`, `/queue`, `/refresh`
- `/custom` — custom album mode
- `/mmbaba` — same album algorithm, record `source: "mmbaba"`
- `/done` — finish collecting (or just write `done`)
- `/cancel` — cancel current work, `/exit` — mode off

Only one mode is active per admin at a time. Switching mode clears the
other mode's half-finished workflow.

## Custom album algorithm
1. `/custom` or `/mmbaba`
2. Send any number of **video / photo / audio / document** items
   (forwarding an album also works; duplicates are skipped, max
   `CUSTOM_MAX_ITEMS`, default 100). One status message shows count +
   album plan.
3. Write **`done`** (or `/done`).
4. Album plan: Telegram albums hold max 10. Photo+video mix together,
   audio only with audio, documents only with documents, animation
   alone. Example: 25 videos = 3 albums (10 + 10 + 5).
5. Bot asks for a **thumbnail photo** → `censor.py` checks/masks it →
   preview with **Use Censored / Use Original / Another Thumb**.
6. Bot asks for a **headline**.
7. Upload: censored thumb, then album(s), to `DB_CHANNEL_ID`.
   Save in `videosdb` (new structure) + each album in
   `videohubdbbot_albums` so videohubdbbot can expand any single ID.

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
API mode records use the same fields with `source: "api"`,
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
