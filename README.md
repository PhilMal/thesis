# OASA snapshot collector

Collects live data from the OASA Telematics API (Athens buses) for the whole network, 24/7,
to test the ETA models against real-world data.

What it saves (in `snapshots/`, gzipped JSONL):
- `bus_location/` — the position of every active vehicle on every route, each cycle (default 30s via the wrappers)
- `stop_arrivals/` — OASA's own arrival predictions (`btime2`) per stop: the baseline to beat
- `daily_schedule/` — the scheduled trips for each line, once a day
- `metadata.json` — lines → routes → stops (re-downloaded every 7 days)
- `heartbeat.json` — last cycle / vehicle count / errors (to check it's alive)
- `logs/collector_YYYY-MM-DD.log`

## Setup (Linux)
```bash
git clone <this repo> && cd <repo>
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python oasa_snapshots.py --once --routes 2043 1987 5567   # quick test
nohup ./run_collector.sh >/dev/null 2>&1 &                          # run 24/7
crontab -e   # add:  @reboot /full/path/run_collector.sh >/dev/null 2>&1
```
Windows: `pip install -r requirements.txt`, then add `run_collector.bat` to Task Scheduler ("At startup").

Save location: `snapshots/` next to the script, or set `OASA_SNAP_DIR=/path` / `--out-dir /path`.

## Check that it's running
```bash
cat snapshots/heartbeat.json
tail -f snapshots/logs/collector_$(date +%F).log
```

## Loading the data in a notebook
```python
from oasa_snapshots import load_bus_locations, load_stop_arrivals, set_snap_dir
# set_snap_dir("/path/to/snapshots")   # if it's not next to the script
df_live = load_bus_locations()          # veh_no, event_datetime (Athens), lat, lon, route_code, route_code_hist
df_oasa = load_stop_arrivals()          # OASA btime2 predictions
```

Notebook routes: B9 = 2043, 6 = 1987, A2 = 5567 (live; it was 3610 in the historical data, mapped automatically).
