# nest-logger

Home climate stack: logs a Google Nest thermostat (Google SDM API) and Zigbee room sensors
(Zigbee2MQTT) to one SQLite database, and serves a chart UI with a furnace fan timer.

| Service | What it does |
|---|---|
| `zigbee2mqtt` | Zigbee coordinator (Sonoff dongle, by its `/dev/serial/by-id/…` name; restarts by itself within about a minute after the stick is replugged) → MQTT. UI on `zigbee2mqtt:8080` (caddy_network, host port 8082) → https://zigbee.tengs.ca |
| `mochi-mqtt` | MQTT broker (host port 1883, no auth — LAN only) |
| `nest-logger` | Nest Pub/Sub events in real time + a poll every 30 min, every Zigbee2MQTT device message, and outdoor temperature from Environment Canada (virtual sensor `outdoor`) → `data/nest.db` |
| `nest-web` | Chart page + JSON API + fan timer on `nest-web:8087` (caddy_network) → https://nest.tengs.ca (LAN only) |

## Data (`data/`, gitignored — never commit it, this repo is public)
- `nest.db` — tables `readings` (Nest snapshots), `events` (raw Nest Pub/Sub messages), `zigbee` (every Zigbee device message, history since 2026-04-30; also the outdoor virtual sensor, `device_id = 'outdoor'`, one row per hourly observation)
- `nest_token.json` — Nest OAuth refresh token (written by `auth`, refreshed by the logger/web)
- `pubsub-key.json` — Pub/Sub subscriber service-account key
- `zigbee2mqtt/` — Zigbee2MQTT state: `configuration.yaml` (**Zigbee network key**), `coordinator_backup.json`, `database.db` (paired devices)
- `.env` (next to compose.yml) — OAuth client id/secret, SDM project id, Pub/Sub subscription (see `.env.example`)

A copy of the Zigbee2MQTT config + coordinator backup is kept in the private homelab repo
(`backups/zigbee2mqtt/`) as the off-disk backup. Refresh it after pairing devices or changing settings:

    cp data/zigbee2mqtt/{configuration.yaml,coordinator_backup.json} ~/homelab/backups/zigbee2mqtt/ && \
      git -C ~/homelab add backups/zigbee2mqtt && git -C ~/homelab commit -m "Refresh Zigbee2MQTT backup" && git -C ~/homelab push

## Outdoor temperature

`nest-logger` stores Environment Canada observations as a virtual sensor (`device_id = 'outdoor'` in the `zigbee` table), set in `compose.yml`:
`OUTDOOR_CITYPAGE` (city page for live conditions, checked every 15 min; `bc-74` = Vancouver, observed at YVR),
`OUTDOOR_CLIMATE_ID` (climate station for hourly history, refilled daily for the last 60 days; `1108395` = Vancouver Int'l A) and
`OUTDOOR_NAME`. Rows are keyed by the observation hour in UTC, so live and history rows dedupe. The web UI draws it on a right-hand axis.

## Common tasks
    docker compose up -d --build          # after a git pull
    docker logs -f nest-logger            # or zigbee2mqtt, mochi-mqtt, nest-web
    docker compose run --rm -it nest-logger python nest_logger.py auth     # re-authorise Nest (password change etc.)
    docker compose run --rm nest-logger python nest_logger.py devices
    # outdoor history (Environment Canada hourly, UTC dates); the logger also refills the last 60 days daily
    docker compose run --rm nest-logger python nest_logger.py import-outdoor 2026-04-30
    # import zigbee2mqtt JSONL logs (DIR/<device>/*.jsonl); exact duplicates are skipped
    docker compose run --rm -v /path/to/logs:/zlogs:ro nest-logger python nest_logger.py import-zigbee /zlogs
