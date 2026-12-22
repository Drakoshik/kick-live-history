# kick-live-history

Hourly snapshots of live streams on Kick, made with the official [Kick API](https://docs.kick.com).

For each channel seen live with at least 5 viewers: language, categories, viewers, stream times, last stream title,
channel description and subscriber count. History is kept for 60 days.

- Data: [`history.sqlite.gz`](../../releases/download/data/history.sqlite.gz) (gzipped SQLite), updated about once an hour
- Last update: [`status.json`](../../releases/download/data/status.json)

`collect.py` needs the repository secrets `KICK_CLIENT_ID` and `KICK_CLIENT_SECRET`.
