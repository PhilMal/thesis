# -*- coding: utf-8 -*-
"""
OASA Telematics API snapshot collector — ΟΛΟ το δίκτυο.

Μαζεύει real-world snapshots για να τεστάρεις τα μοντέλα του oasa_bus_location.ipynb:
  - getBusLocation   -> ζωντανές θέσεις οχημάτων για ΚΑΘΕ route του δικτύου (~700 routes)
  - getStopArrivals  -> εκτιμώμενες αφίξεις ΟΑΣΑ (btime2, λεπτά) ανά στάση
  - getDailySchedule -> προγραμματισμένα δρομολόγια ημέρας ανά line_code (475 γραμμές)

Docs: https://oasa-telematics-api.readthedocs.io/
ΠΡΟΣΟΧΗ: χρησιμοποιούμε HTTPS (το σκέτο http:// port 80 συχνά δεν αποκρίνεται).

Χρήση:
    python oasa_snapshots.py                          # ΟΛΟ το δίκτυο, κάθε 60s (Ctrl+C για stop)
    python oasa_snapshots.py --once                   # ένας κύκλος και έξοδος
    python oasa_snapshots.py --routes 2043 1987 5567  # μόνο συγκεκριμένα routes (π.χ. οι 3 του notebook)
    python oasa_snapshots.py --interval 30 --duration 7200
    python oasa_snapshots.py --no-arrivals            # χωρίς sweep αφίξεων
    python oasa_snapshots.py --active-today           # μόνο γραμμές με δρομολόγια σήμερα (~κόβει 25%)
    python oasa_snapshots.py --arrivals-routes 2043 1987 5567   # + αφίξεις ΚΑΘΕ κύκλο για τις
                                                                # γραμμές μελέτης (tier 1), πλήρες
                                                                # sweep κάθε 10 κύκλους (tier 2)

Σημείωση για τις 3 γραμμές του notebook: Β9=2043, 6=1987, Α2=3610.
Το ιστορικό route 3610 (Α2 ΑΚΑΔΗΜΙΑ->ΒΟΥΛΑ) έχει αποσυρθεί από το ζωντανό σύστημα·
διάδοχός του είναι το 5567 (line_code 1421) με τις ίδιες 55 στάσεις (+2 νέες) στην ίδια σειρά.
Το mapping γίνεται αυτόματα μέσω HIST_ROUTE_ALIASES (στήλη route_code_hist στα δεδομένα).

Έξοδος (φάκελος snapshots/ — gzip by default, βλ. --no-gzip):
    metadata.json                                    # όλες οι γραμμές/routes/στάσεις (cache, 1 φορά)
    bus_location/bus_location_YYYY-MM-DD_<run>.jsonl.gz    # 1 γραμμή ανά όχημα ανά snapshot
    stop_arrivals/stop_arrivals_YYYY-MM-DD_<run>.jsonl.gz  # 1 γραμμή ανά (στάση, άφιξη) ανά sweep
      (<run> = ώρα εκκίνησης + PID: κάθε restart γράφει σε ΔΙΚΟ του αρχείο, ώστε ένα crash
       στη μέση του append να χαλάει μόνο την ουρά εκείνου του αρχείου, όχι όλη τη μέρα)
    daily_schedule/YYYY-MM-DD/line_<code>.json.gz    # 1 φορά την ημέρα ανά γραμμή

Για πολυήμερη συλλογή χωρίς επίβλεψη τρέξε το run_collector.bat (auto-restart + log).

Φόρτωμα στο notebook:
    from oasa_snapshots import load_bus_locations, load_stop_arrivals, load_metadata
    df_live = load_bus_locations()   # veh_no, event_datetime (Europe/Athens), lon, lat, route_code, route_code_hist
"""

import argparse
import gzip
import json
import os
import sys
import traceback
import zlib
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

BASE_URL = "https://telematics.oasa.gr/api/"
ATHENS = ZoneInfo("Europe/Athens")

# Οι 3 γραμμές του notebook — μόνο ως βολικό παράδειγμα για --routes / --arrivals-routes
EXAMPLE_ROUTES = ["2043", "1987", "5567"]

# live route_code -> route_code του ιστορικού dataset/μοντέλου (για joins με τα trained models)
HIST_ROUTE_ALIASES = {"5567": "3610", "5566": "3609"}

PROJECT_DIR = Path(__file__).resolve().parent
# Φάκελος εξόδου: --out-dir  >  env OASA_SNAP_DIR  >  ./snapshots δίπλα στο script
SNAP_DIR = Path(os.environ.get("OASA_SNAP_DIR") or PROJECT_DIR / "snapshots").expanduser().resolve()
META_PATH = SNAP_DIR / "metadata.json"

# Μοναδικό ανά εκτέλεση — μπαίνει στο όνομα των jsonl αρχείων (βλ. docstring)
RUN_ID = datetime.now(ATHENS).strftime("%H%M%S") + f"_{os.getpid()}"


def set_snap_dir(path):
    """Αλλάζει τον φάκελο εξόδου (ισχύει και για τους loaders του notebook)."""
    global SNAP_DIR, META_PATH
    SNAP_DIR = Path(path).expanduser().resolve()
    META_PATH = SNAP_DIR / "metadata.json"

TIMEOUT = 20
RETRIES = 3
DEFAULT_WORKERS = 8

_thread_local = threading.local()


def _get_session():
    if not hasattr(_thread_local, "session"):
        s = requests.Session()
        s.headers.update({"Accept": "application/json",
                          "User-Agent": "oasa-eta-research/1.0"})
        _thread_local.session = s
    return _thread_local.session


def api_call(**params):
    """GET στο telematics API με retries. Επιστρέφει το JSON ή None σε αποτυχία."""
    last_err = None
    for attempt in range(RETRIES):
        try:
            r = _get_session().get(BASE_URL, params=params, timeout=TIMEOUT)
            r.raise_for_status()
            return r.json()  # το API γυρίζει και "" / null όταν δεν έχει δεδομένα
        except (requests.RequestException, ValueError) as e:
            last_err = e
            time.sleep(1.0 * (attempt + 1))
    print(f"  [!] api_call {params} απέτυχε μετά από {RETRIES} προσπάθειες: {last_err}")
    return None


def parallel_map(fn, items, workers):
    """Τρέχει fn(item) παράλληλα, κρατάει τη σειρά των items."""
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(fn, items))


def now_stamps():
    utc = datetime.now(timezone.utc)
    return utc.isoformat(timespec="seconds"), utc.astimezone(ATHENS).isoformat(timespec="seconds")


def parse_cs_date(cs_date):
    """'Jul  6 2026 12:35:56:000AM' -> ISO string σε ώρα Αθήνας (το API δίνει τοπική ώρα)."""
    if not cs_date:
        return None
    cleaned = " ".join(str(cs_date).split())             # διπλά κενά -> μονά
    # Το API άλλαξε format (2026): '2026-12-04 14:49:08.000' — κρατάμε και το παλιό
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%b %d %Y %I:%M:%S:%f%p"):
        try:
            dt = datetime.strptime(cleaned, fmt)
            return dt.replace(tzinfo=ATHENS).isoformat(timespec="seconds")
        except ValueError:
            continue
    return None


def append_jsonl(path, records, compress=True):
    """Append σε jsonl, με gzip by default (multi-member gzip — το pandas το διαβάζει κανονικά)."""
    if not records:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    if compress:
        path = path.with_name(path.name + ".gz")
        f = gzip.open(path, "at", encoding="utf-8")
    else:
        f = open(path, "a", encoding="utf-8")
    with f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


# ---------------------------------------------------------------- metadata

def build_metadata(workers=DEFAULT_WORKERS):
    """Ανακαλύπτει ΟΛΟ το δίκτυο: γραμμές -> routes -> στάσεις. Cache στο metadata.json."""
    print("Χτίσιμο metadata για όλο το δίκτυο (τρέχει μία φορά, γίνεται cache)...")
    lines = api_call(act="webGetLines") or []
    print(f"  {len(lines)} γραμμές")

    def routes_of(line):
        return line, api_call(act="webGetRoutes", p1=line["LineCode"]) or []

    routes = {}
    for line, rts in parallel_map(routes_of, lines, workers):
        for rt in rts:
            rc = str(rt["RouteCode"])
            routes[rc] = {
                "route_code": rc,
                "hist_route_code": HIST_ROUTE_ALIASES.get(rc, rc),
                "line_code": str(line["LineCode"]),
                "line_id": line["LineID"],                 # π.χ. 'Β9', '040', 'Χ96'
                "line_descr": line["LineDescr"],
                "route_descr": rt["RouteDescr"],
                "route_type": rt.get("RouteType"),
                "route_distance_m": rt.get("RouteDistance"),
                "stops": [],
            }
    print(f"  {len(routes)} routes — κατέβασμα στάσεων ανά route...")

    done = {"n": 0}
    lock = threading.Lock()

    def fetch_stops(rc):
        stops = api_call(act="webGetStops", p1=rc) or []
        with lock:
            done["n"] += 1
            if done["n"] % 100 == 0:
                print(f"    στάσεις: {done['n']}/{len(routes)} routes")
        return rc, [
            {
                "stop_code": s["StopCode"],       # για getStopArrivals
                "stop_id": s["StopID"],           # μοιάζει με το stop_id του ιστορικού dataset
                "stop_descr": s["StopDescr"],
                "stop_lat": float(s["StopLat"]),
                "stop_lng": float(s["StopLng"]),
                "stop_order": int(s["RouteStopOrder"]),
            }
            for s in stops
        ]

    for rc, stops in parallel_map(fetch_stops, list(routes), workers):
        routes[rc]["stops"] = stops

    n_stops = len({s["stop_code"] for r in routes.values() for s in r["stops"]})
    meta = {
        "built_athens": datetime.now(ATHENS).isoformat(timespec="seconds"),
        "lines": {str(l["LineCode"]): {"line_id": l["LineID"], "line_descr": l["LineDescr"]}
                  for l in lines},
        "routes": routes,
    }
    SNAP_DIR.mkdir(parents=True, exist_ok=True)
    with open(META_PATH, "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=1)
    print(f"  OK: {len(lines)} γραμμές, {len(routes)} routes, {n_stops} μοναδικές στάσεις -> {META_PATH.name}")
    return meta


def load_or_build_metadata(refresh=False, workers=DEFAULT_WORKERS, max_age_days=None):
    if META_PATH.exists() and not refresh:
        with open(META_PATH, encoding="utf-8") as f:
            meta = json.load(f)
        if "routes" in meta and "lines" in meta:   # v2 format
            age_days = (time.time() - META_PATH.stat().st_mtime) / 86400
            if max_age_days and age_days > max_age_days:
                print(f"metadata.json είναι {age_days:.1f} ημερών (> {max_age_days}) — ανανέωση.")
            else:
                return meta
        else:
            print("Παλιό format metadata.json — ξαναχτίζεται.")
    meta = build_metadata(workers)
    if not meta["routes"]:
        # API down την ώρα του build: μην κρατήσεις άδειο metadata, κράτα το παλιό αν υπάρχει
        raise RuntimeError("Το API δεν έδωσε routes — αδύνατο το χτίσιμο metadata.")
    return meta


class _DailyLog:
    """Γράφει stdout/stderr ΚΑΙ σε logs/collector_YYYY-MM-DD.log (νέο αρχείο κάθε μέρα)."""

    def __init__(self, stream, log_dir):
        self.stream, self.log_dir, self.day, self.f = stream, Path(log_dir), None, None
        self.log_dir.mkdir(parents=True, exist_ok=True)

    def _file(self):
        day = datetime.now(ATHENS).strftime("%Y-%m-%d")
        if day != self.day:
            if self.f:
                self.f.close()
            self.f = open(self.log_dir / f"collector_{day}.log", "a", encoding="utf-8")
            self.day = day
        return self.f

    def write(self, s):
        if self.stream:
            try:
                self.stream.write(s)
            except (OSError, ValueError):
                pass
        f = self._file()
        f.write(s)
        f.flush()
        return len(s)

    def flush(self):
        if self.stream:
            try:
                self.stream.flush()
            except (OSError, ValueError):
                pass


def write_heartbeat(**info):
    """snapshots/heartbeat.json — για να ελέγχεις απομακρυσμένα ότι τρέχει."""
    info["updated_athens"] = datetime.now(ATHENS).isoformat(timespec="seconds")
    tmp = SNAP_DIR / "heartbeat.json.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(info, f, ensure_ascii=False, indent=1)
    os.replace(tmp, SNAP_DIR / "heartbeat.json")


# ---------------------------------------------------------------- snapshots

def snapshot_bus_locations(route_codes, workers, compress=True):
    """getBusLocation για κάθε route -> jsonl. Επιστρέφει (πλήθος οχημάτων, ενεργά routes)."""
    utc, athens = now_stamps()
    day = athens[:10]

    def fetch(rc):
        data = api_call(act="getBusLocation", p1=rc)
        out = []
        for v in data or []:   # "" / null όταν δεν υπάρχει ενεργό όχημα
            # route_code_hist / ώρα Αθήνας ΔΕΝ αποθηκεύονται — παράγωγα, τα βγάζουν οι loaders
            out.append({
                "snapshot_utc": utc,
                "route_code": str(v.get("ROUTE_CODE") or rc),
                "veh_no": v.get("VEH_NO"),
                "cs_date_raw": v.get("CS_DATE"),
                "event_datetime": parse_cs_date(v.get("CS_DATE")),
                "lat": float(v["CS_LAT"]) if v.get("CS_LAT") else None,
                "lon": float(v["CS_LNG"]) if v.get("CS_LNG") else None,
                "veh_heading": v.get("VEH_HEADING"),
            })
        return out

    records = [r for chunk in parallel_map(fetch, route_codes, workers) for r in chunk]
    append_jsonl(SNAP_DIR / "bus_location" / f"bus_location_{day}_{RUN_ID}.jsonl", records, compress)
    return len(records), len({r["route_code"] for r in records})


def snapshot_stop_arrivals(meta, route_codes, workers, compress=True):
    """getStopArrivals για τις μοναδικές στάσεις των route_codes -> jsonl.

    Η απάντηση περιέχει αφίξεις ΟΛΩΝ των γραμμών της στάσης· τις κρατάμε όλες
    (χρήσιμο για bus_density) και το φιλτράρισμα γίνεται στη φόρτωση.
    """
    stops = {}
    for rc in route_codes:
        for s in meta["routes"].get(rc, {}).get("stops", []):
            stops.setdefault(s["stop_code"], s)

    utc, athens = now_stamps()
    day = athens[:10]

    def fetch(item):
        stop_code, s = item
        arrivals = api_call(act="getStopArrivals", p1=stop_code) or []
        return [{
            "snapshot_utc": utc,
            "stop_code": stop_code,
            "stop_id": s["stop_id"],
            "route_code": str(a.get("route_code")),
            "veh_code": a.get("veh_code"),
            "btime2_min": int(a["btime2"]) if str(a.get("btime2", "")).isdigit() else None,
        } for a in arrivals]

    records = [r for chunk in parallel_map(fetch, list(stops.items()), workers) for r in chunk]
    append_jsonl(SNAP_DIR / "stop_arrivals" / f"stop_arrivals_{day}_{RUN_ID}.jsonl", records, compress)
    return len(records), len(stops)


def snapshot_daily_schedules(meta, route_codes, workers, compress=True):
    """getDailySchedule μία φορά την ημέρα ανά line_code (μόνο όσα λείπουν)."""
    day = datetime.now(ATHENS).strftime("%Y-%m-%d")
    out_dir = SNAP_DIR / "daily_schedule" / day
    line_codes = sorted({meta["routes"][rc]["line_code"] for rc in route_codes
                         if rc in meta["routes"]})
    missing = [lc for lc in line_codes
               if not (out_dir / f"line_{lc}.json").exists()
               and not (out_dir / f"line_{lc}.json.gz").exists()]
    if not missing:
        return 0

    def fetch(lc):
        data = api_call(act="getDailySchedule", line_code=lc)
        if data is None:
            return 0
        out_dir.mkdir(parents=True, exist_ok=True)
        payload = {"fetched_athens": datetime.now(ATHENS).isoformat(timespec="seconds"),
                   "line_code": lc, "schedule": data}
        if compress:
            with gzip.open(out_dir / f"line_{lc}.json.gz", "wt", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False)
        else:
            with open(out_dir / f"line_{lc}.json", "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False)
        return 1

    return sum(parallel_map(fetch, missing, workers))


def lines_with_trips_today(day):
    """line_codes με τουλάχιστον 1 δρομολόγιο στο αποθηκευμένο πρόγραμμα της ημέρας."""
    active = set()
    for f in (SNAP_DIR / "daily_schedule" / day).glob("line_*.json*"):
        opener = gzip.open if f.name.endswith(".gz") else open
        with opener(f, "rt", encoding="utf-8") as fh:
            data = json.load(fh)
        s = data.get("schedule") or {}
        if (s.get("come") or []) or (s.get("go") or []):
            active.add(str(data["line_code"]))
    return active


# ---------------------------------------------------------------- loaders (για το notebook)

def _codes_to_str(series):
    """Route/stop codes ως καθαρά strings ('5231', όχι '5231.0'/'nan' από pandas inference)."""
    s = series.astype(str).str.replace(r"\.0$", "", regex=True)
    return s.mask(s.isin(["nan", "None", "<NA>"]))


def _read_jsonl_lenient(path):
    """Διαβάζει jsonl/jsonl.gz γραμμή-γραμμή και σώζει ό,τι είναι ακέραιο.

    Αν το αρχείο κόπηκε στη μέση (crash/διακοπή ρεύματος την ώρα του append),
    χάνεται μόνο η μισογραμμένη ουρά — όχι ολόκληρη η μέρα.
    """
    rows = []
    opener = gzip.open if path.name.endswith(".gz") else open
    try:
        with opener(path, "rt", encoding="utf-8") as f:
            for line in f:
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    pass                      # μισογραμμένη γραμμή
    except (EOFError, OSError, zlib.error):   # κομμένο/χαλασμένο gzip block
        print(f"  [!] {path.name}: κομμένο αρχείο — σώθηκαν {len(rows)} εγγραφές")
    return rows


def _load_jsonl_files(files):
    import pandas as pd
    frames = [pd.DataFrame(rows) for f in files if (rows := _read_jsonl_lenient(f))]
    if not frames:
        raise RuntimeError(f"Κανένα αναγνώσιμο δεδομένο στα: {[f.name for f in files]}")
    return pd.concat(frames, ignore_index=True)

def load_bus_locations(day=None, only_routes=None):
    """DataFrame συμβατό με το pipeline: veh_no, event_datetime (Europe/Athens), lon, lat,
    route_code, route_code_hist (=ιστορικό route_code για join με τα trained models).

    Κάνει dedupe σε (veh_no, cs_date_raw) — το ίδιο GPS fix εμφανίζεται σε πολλά snapshots.
    day: 'YYYY-MM-DD' για συγκεκριμένη μέρα, αλλιώς όλα τα αρχεία.
    only_routes: λίστα route codes (ταιριάζει και σε route_code και σε route_code_hist).
    """
    import pandas as pd
    pattern = f"bus_location_{day}*.jsonl*" if day else "bus_location_*.jsonl*"
    files = sorted((SNAP_DIR / "bus_location").glob(pattern))  # .jsonl και .jsonl.gz
    if not files:
        raise FileNotFoundError(f"Δεν βρέθηκαν αρχεία {pattern} στο {SNAP_DIR / 'bus_location'}")
    df = _load_jsonl_files(files)
    df = df.drop_duplicates(["veh_no", "cs_date_raw"]).reset_index(drop=True)
    # παλιές εγγραφές με κενό event_datetime (άγνωστο format τότε) -> ξαναπαρσάρισμα από το raw
    missing = df["event_datetime"].isna()
    if missing.any():
        df.loc[missing, "event_datetime"] = df.loc[missing, "cs_date_raw"].map(parse_cs_date)
    df["event_datetime"] = pd.to_datetime(df["event_datetime"], errors="coerce", utc=True).dt.tz_convert("Europe/Athens")
    df["snapshot_athens"] = (pd.to_datetime(df["snapshot_utc"], errors="coerce", utc=True)
                             .dt.tz_convert("Europe/Athens"))
    df["route_code"] = _codes_to_str(df["route_code"])
    if "route_code_hist" not in df.columns:
        df["route_code_hist"] = pd.NA
    df["route_code_hist"] = (_codes_to_str(df["route_code_hist"])
                             .fillna(df["route_code"])
                             .map(lambda r: HIST_ROUTE_ALIASES.get(r, r) if isinstance(r, str) else r))
    df["veh_no"] = _codes_to_str(df["veh_no"])
    if only_routes:
        wanted = {str(r) for r in only_routes}
        df = df[df["route_code"].isin(wanted) | df["route_code_hist"].isin(wanted)].reset_index(drop=True)
    return df.sort_values(["veh_no", "event_datetime"]).reset_index(drop=True)


def load_stop_arrivals(day=None, only_routes=None):
    """DataFrame με τις προβλέψεις αφίξεων του ΟΑΣΑ (btime2) — baseline σύγκρισης για το δικό σου ETA."""
    import pandas as pd
    pattern = f"stop_arrivals_{day}*.jsonl*" if day else "stop_arrivals_*.jsonl*"
    files = sorted((SNAP_DIR / "stop_arrivals").glob(pattern))  # .jsonl και .jsonl.gz
    if not files:
        raise FileNotFoundError(f"Δεν βρέθηκαν αρχεία {pattern} στο {SNAP_DIR / 'stop_arrivals'}")
    df = _load_jsonl_files(files)
    df["snapshot_athens"] = (pd.to_datetime(df["snapshot_utc"], errors="coerce", utc=True)
                             .dt.tz_convert("Europe/Athens"))
    df["route_code"] = _codes_to_str(df["route_code"])
    if "route_code_hist" not in df.columns:
        df["route_code_hist"] = pd.NA
    df["route_code_hist"] = (_codes_to_str(df["route_code_hist"])
                             .fillna(df["route_code"])
                             .map(lambda r: HIST_ROUTE_ALIASES.get(r, r) if isinstance(r, str) else r))
    df["stop_code"] = _codes_to_str(df["stop_code"])
    df["stop_id"] = _codes_to_str(df["stop_id"])   # ως έχει, ΜΕ τα μπροστινά μηδενικά — έτσι κουμπώνει με το ιστορικό
    if only_routes:
        wanted = {str(r) for r in only_routes}
        df = df[df["route_code"].isin(wanted) | df["route_code_hist"].isin(wanted)].reset_index(drop=True)
    return df


def load_metadata():
    with open(META_PATH, encoding="utf-8") as f:
        return json.load(f)


# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description="OASA API snapshot collector (όλο το δίκτυο)")
    ap.add_argument("--routes", nargs="+", default=None, metavar="RC",
                    help="route codes για συλλογή (default: ΟΛΑ τα routes του δικτύου). "
                         f"π.χ. οι 3 του notebook: {' '.join(EXAMPLE_ROUTES)}")
    ap.add_argument("--arrivals-routes", nargs="+", default=None, metavar="RC",
                    help="γραμμές μελέτης (tier 1): sweep αφίξεων ΚΑΘΕ κύκλο μόνο για τις "
                         "στάσεις τους — για πυκνή σύγκριση btime2 vs μοντέλου")
    ap.add_argument("--interval", type=float, default=60,
                    help="δευτερόλεπτα ανάμεσα σε κύκλους (default 60)")
    ap.add_argument("--duration", type=float, default=None,
                    help="συνολική διάρκεια σε δευτερόλεπτα (default: μέχρι Ctrl+C)")
    ap.add_argument("--once", action="store_true", help="ένας κύκλος και έξοδος")
    ap.add_argument("--arrivals-every", type=int, default=10, metavar="N",
                    help="πλήρες sweep αφίξεων (tier 2: όλες οι στάσεις των --routes) κάθε N "
                         "κύκλους (default 10, 0=μόνο tier 1 — για όλο το δίκτυο είναι "
                         "~8000 requests/sweep)")
    ap.add_argument("--no-arrivals", action="store_true", help="χωρίς getStopArrivals")
    ap.add_argument("--workers", type=int, default=DEFAULT_WORKERS,
                    help=f"παράλληλα requests (default {DEFAULT_WORKERS})")
    ap.add_argument("--refresh-meta", action="store_true", help="ξαναχτίσιμο metadata.json")
    ap.add_argument("--no-gzip", action="store_true",
                    help="αποθήκευση χωρίς συμπίεση (default: gzip, ~10x μικρότερα αρχεία)")
    ap.add_argument("--active-today", action="store_true",
                    help="συλλογή μόνο για γραμμές με δρομολόγια στο σημερινό πρόγραμμα "
                         "(ξαναϋπολογίζεται αυτόματα κάθε μέρα — κόβει σχολικές, "
                         "εναλλακτικές λαϊκής κ.λπ. όταν δεν τρέχουν)")
    ap.add_argument("--out-dir", default=None,
                    help="φάκελος αποθήκευσης (default: env OASA_SNAP_DIR ή ./snapshots "
                         "δίπλα στο script)")
    ap.add_argument("--log-dir", default=None,
                    help="γράφει και ημερήσια logs εδώ (π.χ. snapshots/logs)")
    ap.add_argument("--meta-max-age", type=float, default=7, metavar="DAYS",
                    help="ανανέωση metadata.json όταν είναι παλιότερο από DAYS μέρες "
                         "(ελέγχεται και κατά τη λειτουργία· default 7, 0=ποτέ)")
    args = ap.parse_args()
    compress = not args.no_gzip

    if args.out_dir:
        set_snap_dir(args.out_dir)
    SNAP_DIR.mkdir(parents=True, exist_ok=True)
    if args.log_dir:
        sys.stdout = sys.stderr = _DailyLog(sys.stdout, args.log_dir)

    meta = load_or_build_metadata(refresh=args.refresh_meta, workers=args.workers,
                                  max_age_days=args.meta_max_age)
    all_routes = list(meta["routes"])

    if args.routes:
        route_codes = [str(r) for r in args.routes]
        unknown = [r for r in route_codes if r not in meta["routes"]]
        for r in unknown:
            hint = {v: k for k, v in HIST_ROUTE_ALIASES.items()}.get(r)
            print(f"  [!] route {r} δεν υπάρχει στο ζωντανό δίκτυο"
                  + (f" — ο διάδοχος είναι το {hint}" if hint else ""))
        route_codes = [r for r in route_codes if r in meta["routes"]]
    else:
        route_codes = all_routes

    study_routes = [str(r) for r in (args.arrivals_routes or [])
                    if str(r) in meta["routes"]]

    def stop_count(rcs):
        return len({s["stop_code"] for rc in rcs for s in meta["routes"][rc]["stops"]})

    if args.no_arrivals:
        arr_desc = "όχι"
    else:
        parts = []
        if study_routes:
            parts.append(f"μελέτη {stop_count(study_routes)} στάσεις κάθε κύκλο")
        if args.arrivals_every:
            parts.append(f"πλήρες {stop_count(route_codes)} στάσεις κάθε {args.arrivals_every} κύκλους")
        arr_desc = " + ".join(parts) or "όχι"

    print(f"Συλλογή για {len(route_codes)}/{len(all_routes)} routes | "
          f"αφίξεις: {arr_desc} | workers: {args.workers} | φάκελος: {SNAP_DIR}")
    if not args.no_arrivals and args.arrivals_every and stop_count(route_codes) > 2000:
        print(f"  [i] Μεγάλο πλήρες sweep αφίξεων (~{stop_count(route_codes)} requests) — "
              f"υπολόγιζε αρκετά λεπτά ανά sweep. Ρύθμισε με --arrivals-every ή --no-arrivals.")

    started = time.monotonic()
    state = {"meta": meta, "base_routes": route_codes, "route_codes": route_codes,
             "active_day": None}

    def maybe_refresh_meta():
        """Περιοδική ανανέωση metadata (νέες/αποσυρμένες γραμμές) σε πολυήμερη λειτουργία."""
        if not (args.meta_max_age and META_PATH.exists()):
            return
        if (time.time() - META_PATH.stat().st_mtime) / 86400 <= args.meta_max_age:
            return
        try:
            state["meta"] = load_or_build_metadata(workers=args.workers,
                                                   max_age_days=args.meta_max_age)
            if not args.routes:
                state["base_routes"] = state["route_codes"] = list(state["meta"]["routes"])
            state["active_day"] = None             # ξαναϋπολογισμός active-today
        except Exception as e:                     # κράτα το παλιό metadata
            print(f"  [!] ανανέωση metadata απέτυχε ({e}) — συνεχίζω με το παλιό")
            META_PATH.touch()                      # ξαναδοκιμή σε meta_max_age μέρες

    def run_cycle(cycle):
        maybe_refresh_meta()
        meta, base_routes = state["meta"], state["base_routes"]
        n_sched = snapshot_daily_schedules(meta, base_routes, args.workers, compress)
        if args.active_today:
            day = datetime.now(ATHENS).strftime("%Y-%m-%d")
            if day != state["active_day"]:         # πρώτος κύκλος + αλλαγή ημέρας
                active_lcs = lines_with_trips_today(day)
                state["route_codes"] = [rc for rc in base_routes
                                        if meta["routes"][rc]["line_code"] in active_lcs]
                state["active_day"] = day
                print(f"  [i] active-today {day}: {len(state['route_codes'])}/{len(base_routes)} "
                      f"routes με δρομολόγια σήμερα")
        route_codes = state["route_codes"]
        n_veh, n_active = snapshot_bus_locations(route_codes, args.workers, compress)
        arr_msg = ""
        if not args.no_arrivals:
            # tier 2 (πλήρες) κάθε N κύκλους, tier 1 (γραμμές μελέτης) κάθε κύκλο
            full_due = args.arrivals_every and (cycle == 1 or cycle % args.arrivals_every == 0)
            sweep = (list(dict.fromkeys(route_codes + study_routes)) if full_due
                     else study_routes)
            if sweep:
                n_arr, n_stops = snapshot_stop_arrivals(meta, sweep, args.workers, compress)
                arr_msg = f", {n_arr} αφίξεις από {n_stops} στάσεις"
        return n_veh, n_active, n_sched, arr_msg

    cycle = 0
    errors_in_row = 0
    try:
        while True:
            cycle += 1
            t0 = time.monotonic()
            n_veh = None
            try:
                n_veh, n_active, n_sched, arr_msg = run_cycle(cycle)
                errors_in_row = 0
                took = time.monotonic() - t0
                print(f"[{datetime.now(ATHENS).strftime('%Y-%m-%d %H:%M:%S')}] κύκλος {cycle}: "
                      f"{n_veh} οχήματα σε {n_active} ενεργά routes{arr_msg}"
                      + (f", {n_sched} ημερήσια προγράμματα" if n_sched else "")
                      + f" ({took:.1f}s)")
            except Exception:                      # ένας χαλασμένος κύκλος δεν ρίχνει τη συλλογή
                errors_in_row += 1
                took = time.monotonic() - t0
                print(f"[{datetime.now(ATHENS).strftime('%Y-%m-%d %H:%M:%S')}] κύκλος {cycle}: "
                      f"ΣΦΑΛΜΑ ({errors_in_row} συνεχόμενα) — συνεχίζω\n{traceback.format_exc()}")
            try:
                write_heartbeat(cycle=cycle, last_vehicles=n_veh, cycle_seconds=round(took, 1),
                                errors_in_row=errors_in_row, pid=os.getpid(),
                                snap_dir=str(SNAP_DIR))
            except OSError as e:
                print(f"  [!] heartbeat: {e}")

            if args.once:
                break
            if args.duration and time.monotonic() - started >= args.duration:
                print("Συμπληρώθηκε η ζητούμενη διάρκεια.")
                break
            # backoff όταν το API/δίκτυο είναι πεσμένο (έως 10 λεπτά)
            wait = (args.interval if errors_in_row == 0
                    else min(600.0, args.interval * 2 ** min(errors_in_row, 10)))
            time.sleep(max(0.0, wait - took))
    except KeyboardInterrupt:
        print("\nΔιακοπή από χρήστη — τα δεδομένα έχουν ήδη γραφτεί στα jsonl.")


if __name__ == "__main__":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
    except (AttributeError, ValueError):
        pass
    main()