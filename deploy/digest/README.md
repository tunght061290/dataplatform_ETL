# Daily job report (Telegram)

One message a day per Telegram group, edited in place as the day goes on:
how many automatic jobs finished, which failed or wait for their source, and
which run later. A short reply closes the day once everything is done. Late
sources get their own message.

It runs on the Docker host (Python 3.9+, standard library only) and asks the
worker container for the data, so it needs no credentials of its own.

## Prerequisites

- Settings → Telegram: bot token saved, at least one group added, saved and
  tested (**Kiểm tra** must succeed — an untested group receives nothing),
  and the group ticked under **ETL Batch → Khi lỗi**.
- The account running the timer can use `docker exec`.

## Install

```bash
sudo cp deploy/digest/etl-digest.service deploy/digest/etl-digest.timer /etc/systemd/system/
sudoedit /etc/systemd/system/etl-digest.service   # paths, User/Group, STACK_PREFIX
sudo systemctl daemon-reload
sudo systemctl enable --now etl-digest.timer
```

Check it without sending anything:

```bash
python3 deploy/digest/etl_telegram_digest.py --dry-run --state-dir /tmp/etl-digest-check
```

State (which messages were sent, for editing them later) lives in
`backups/etl_digest/` (mode 700). Deleting it makes the next tick post a new
message instead of editing the old one.

## Options (environment of the service)

| Variable | Default | Meaning |
|---|---|---|
| `ETL_DIGEST_LABEL` | `ETL` | Name at the top of each message |
| `ETL_DIGEST_CONTAINER` | `<STACK_PREFIX>_worker` | Worker container to ask |
| `ETL_DIGEST_INCLUDE_OPS` | off | Also send the report to the groups ticked under **Hạ tầng** |

The report for a day opens at 09:00 (Vietnam time); before that the timer keeps
editing yesterday's message.
