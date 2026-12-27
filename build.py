#!/usr/bin/env python3
"""Snow to Flow online helper.

Collects river, snow and reservoir readings once, works out the normals, and writes small files the
app can open quickly instead of every phone doing all of that itself.

    python3 build.py                     everything in areas/ and regions/
    python3 build.py --only 1704,1601    just some areas (a name from areas/, or a basin number)
    python3 build.py --finish            keeps going, waiting out USGS's hourly limit, until it has everything
    python3 build.py --check             looks over what's in out/ and prints a summary

What it writes:
    out/v1/index.json                list of areas
    out/v1/overview.json             every station's latest reading, for the zoomed-out map
    out/v1/basins.json               outlines of the river basins
    out/v1/<area>/rivers.json        the river channels, each piece matched to the gauge that measures it
    out/v1/<area>/recent.json        stations, normals, and readings since the start of last water year
    out/v1/<area>/history.json       readings before that, back 15 water years (rarely changes)
    out/v1/<area>/now.json           the last 8 days, every 15 minutes for rivers and hourly for snow

It's meant to run every hour. Each run gets the newest short-interval readings for everything; the
once-a-day numbers are only asked for again every few hours. Fifteen years of history for a whole
region is a lot, so it's built up over several runs, and each run picks up where the last one stopped.

It needs nothing but Python 3.9 or newer. Settings, all optional (environment variables):
    USGS_API_KEY    a free key from https://api.waterdata.usgs.gov/signup. Needed for a whole region.
                    On your own computer it can be in a file called .usgs-key in your home folder instead.
    PREVIOUS_URL    where the last build is published, in case the saved copy is lost
"""
import argparse, concurrent.futures as cf, datetime as dt, gzip, hashlib, json, math, os, pathlib, re, sys, time
import urllib.error, urllib.parse, urllib.request
from zoneinfo import ZoneInfo

SCHEMA = 1
HISTORY_YEARS = 15          # same as the app
NOW_DAYS = 8                # how much 15-minute and hourly data to publish
DAILY_HOURS = 3.5           # how long before asking for daily numbers again
REFRESH_DAYS = 30           # how long before downloading an area's history again, for corrections
LIST_DAYS = 7               # how long before looking for new or closed stations
MIN_YEARS = 10              # gauges need about this much record for a meaningful normal
ROOT = pathlib.Path(__file__).resolve().parent
OUT = ROOT / "out"
USGS = os.environ.get("USGS_BASE", "https://api.waterdata.usgs.gov/ogcapi/v1/collections/")
AWDB = os.environ.get("AWDB_BASE", "https://wcc.sc.egov.usda.gov/awdbRestApi/services/v1/")
NLDI = os.environ.get("NLDI_BASE", "https://api.water.usgs.gov/nldi/linked-data/")
WBD = os.environ.get("WBD_BASE", "https://hydro.nationalmap.gov/arcgis/rest/services/wbd/MapServer/2/query")
CDEC = os.environ.get("CDEC_BASE", "https://cdec.water.ca.gov/dynamicapp/req/JSONDataServlet")
CDEC_LIST = os.environ.get("CDEC_LIST_BASE", "https://ferix.water.ca.gov/arcgis/rest/services/Misc/TestCDEC/MapServer/0/query")
DWR = os.environ.get("DWR_BASE", "https://dwr.state.co.us/Rest/GET/api/v2/")
CALIFORNIA = pathlib.Path(os.environ.get("CALIFORNIA_LIST", ROOT / "states" / "california.json"))
AGENT = "SnowToFlow-helper/1.0"
RETRY_WAIT = float(os.environ.get("RETRY_WAIT", "4"))

# ---------------------------------------------------------------- days and water years

EPOCH = dt.date(1970, 1, 1).toordinal()

def day_index(d): return d.toordinal() - EPOCH
def to_date(day): return dt.date.fromordinal(day + EPOCH)
def ymd(day): return to_date(day).isoformat()

def parse_day(s):
    try: return day_index(dt.date.fromisoformat(s[:10]))
    except (TypeError, ValueError): return None

def water_year(day):
    d = to_date(day)
    return d.year + 1 if d.month >= 10 else d.year

def wy_start(wy): return day_index(dt.date(wy - 1, 10, 1))

def today_index():
    fixed = os.environ.get("TODAY")
    return parse_day(fixed) if fixed else day_of(time.time())

def day_of(seconds): return day_index(dt.datetime.fromtimestamp(seconds, ZoneInfo("America/Boise")).date())

# ---------------------------------------------------------------- downloads

class Refused(Exception):
    def __init__(self, code, host): super().__init__(f"{host} answered HTTP {code}"); self.code = code

class Slow(Refused):
    """Too many requests this hour. Asking again only makes it worse, so leave it for the next run."""

usgs_full = False           # set once USGS says so, to skip the rest of this run's USGS requests
usgs_down = False           # the same, when it has failed several times in a row
usgs_failures = 0

def get_json(url, headers=None, tries=4, body=None):
    host = urllib.parse.urlparse(url).netloc
    for attempt in range(tries):
        try:
            req = urllib.request.Request(url, data=body, headers={"User-Agent": AGENT, "Accept": "application/json", **(headers or {})})
            with urllib.request.urlopen(req, timeout=90) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 429 and url.startswith(USGS): raise Slow(429, host) from None
            if (e.code != 429 and e.code < 500) or attempt == tries - 1: raise Refused(e.code, host) from None
        except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError):
            if attempt == tries - 1: raise
        time.sleep(RETRY_WAIT * (attempt + 1) ** 2)

def usgs_headers():
    """The key goes in a header so it can never show up in a log or an error message."""
    key = os.environ.get("USGS_API_KEY", "").strip()
    if not key:
        try: key = (pathlib.Path.home() / ".usgs-key").read_text().strip()
        except OSError: pass
    return {"X-Api-Key": key} if key else {}

def number(x):
    try: v = float(x)
    except (TypeError, ValueError): return None
    return v if v == v and abs(v) != float("inf") else None

def usgs_rows(collection, sites, parameter, span, **more):
    """{site: [(time, value)]} for one query. Several gauges at once go in the body of the request,
    which is far fewer requests than asking for each. Temperature arrives in °C and leaves in °F."""
    global usgs_full, usgs_down, usgs_failures
    if usgs_full or usgs_down: raise Slow(429 if usgs_full else 503, "USGS")
    temp = parameter == "00010"
    headers = usgs_headers()
    names = {f"USGS-{s}": s for s in sites}
    q = {"parameter_code": parameter, **more, "datetime": span, "f": "json", "limit": "50000", "skipGeometry": "true",
         "properties": "monitoring_location_id,time,value"}
    body = None
    if len(sites) == 1: q["monitoring_location_id"] = next(iter(names))
    else:
        headers["Content-Type"] = "application/query-cql-json"
        body = json.dumps({"op": "in", "args": [{"property": "monitoring_location_id"}, list(names)]}).encode()
    first = lambda: f"{USGS}{collection}/items?{urllib.parse.urlencode(q)}"
    url, out = first(), {s: [] for s in sites}
    for _ in range(60):
        try: page = get_json(url, headers, body=body)
        except Slow: usgs_full = True; raise
        except Exception as e:
            if not isinstance(e, Refused) or e.code >= 500:
                usgs_failures += 1
                if usgs_failures >= 3: usgs_down = True
                raise
            if e.code != 400 or q["limit"] == "5000" or any(out.values()): raise
            q["limit"] = "5000"; del q["properties"]        # ask in the plainest way instead
            url = first()
            continue
        usgs_failures = 0
        rows = page.get("features") or []
        for f in rows:
            p = f.get("properties") or {}
            who = p.get("monitoring_location_id")
            if who is None and len(sites) == 1: site = sites[0]
            elif who in names: site = names[who]
            else: raise ValueError(f"USGS sent readings for {who}, which wasn't asked for")
            v = number(p.get("value"))
            if v is None or v <= -900 or (v < 0 and not temp): continue
            out[site].append((p.get("time"), v * 9 / 5 + 32 if temp else v))
        url = next((l.get("href") for l in page.get("links") or [] if l.get("rel") == "next"), None)
        if not rows or not url: break
    return out

def usgs_each(collection, sites, parameter, span, **more):
    """Like usgs_rows, but if asking for them together fails, asks one at a time.
    Returns the readings and {site: error} for any that didn't work."""
    if len(sites) > 1:
        try: return usgs_rows(collection, sites, parameter, span, **more), {}
        except Slow as e: return {}, {s: e for s in sites}
        except Exception as e:
            if usgs_down: return {}, {s: Slow(503, "USGS") for s in sites}
            print(f"  asking USGS for {len(sites)} gauges at once didn't work ({e}); trying one at a time")
    got, failed = {}, {}
    for s in sites:
        try: got.update(usgs_rows(collection, [s], parameter, span, **more))
        except Exception as e: failed[s] = e
    return got, failed

def daily_points(rows):
    """Daily means as {day: value}."""
    return {d: v for t, v in rows for d in [parse_day(t)] if d is not None}

def quarter_hours(rows):
    """15-minute readings as {seconds since 1970: value}, on even quarter hours."""
    out = {}
    for t, v in rows:
        try: at = dt.datetime.fromisoformat(re.sub(r"\.\d+", "", t).replace("Z", "+00:00")).timestamp()
        except (TypeError, ValueError): continue
        slot = round(at / 900) * 900
        if slot not in out or at == slot: out[slot] = v
    return out

def iso(t): return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def awdb(path, **q): return get_json(f"{AWDB}{path}?{urllib.parse.urlencode(q)}")

def awdb_stations(triplets, element):
    this_year = to_date(today_index()).year
    rows = awdb("stations", stationTriplets=",".join(triplets), elements=element, activeOnly="true",
                returnReservoirMetadata="true", returnStationElements="false", returnForecastPointMetadata="false")
    def active(s):
        end = str(s.get("endDate") or "")[:4]
        return not end.isdigit() or int(end) >= this_year
    return [s for s in rows if active(s) and s.get("latitude") is not None and s.get("longitude") is not None]

def awdb_data(triplets, elements, duration, first, last):
    return awdb("data", stationTriplets=",".join(triplets), elements=",".join(elements), duration=duration,
                beginDate=ymd(first), endDate=ymd(last), periodRef="END", returnFlags="false")

def awdb_daily(triplets, elements, first, last):
    """{triplet: {element: {day: value}}}"""
    out = {}
    for st in awdb_data(triplets, elements, "DAILY", first, last):
        for el in st.get("data") or []:
            code = (el.get("stationElement") or {}).get("elementCode")
            if not code: continue
            pts = {}
            for v in el.get("values") or []:
                d, x = parse_day(v.get("date")), number(v.get("value"))
                if d is not None and x is not None: pts[d] = x
            out.setdefault(st["stationTriplet"], {})[code] = pts
    return out

def awdb_hourly(zones, elements, first, last):
    """{triplet: {element: {seconds since 1970: value}}}. `zones` is each station's hours from UTC."""
    q = dict(stationTriplets=",".join(zones), elements=",".join(elements), duration="HOURLY", periodRef="END", returnFlags="false",
             beginDate=ymd(day_of(first) - 1) + " 00:00", endDate=ymd(day_of(last) + 1) + " 23:00")
    out = {}
    for st in awdb("data", **q):
        for el in st.get("data") or []:
            code = (el.get("stationElement") or {}).get("elementCode")
            pts = {}
            for v in el.get("values") or []:
                m, x = re.match(r"(\d{4}-\d\d-\d\d)[ T](\d\d?):(\d\d)", v.get("date") or ""), number(v.get("value"))
                if not m or x is None: continue
                at = parse_day(m[1]) * 86400 + int(m[2]) * 3600 + int(m[3]) * 60 - zones[st["stationTriplet"]] * 3600
                if first <= at <= last: pts[int(at)] = x
            if code: out.setdefault(st["stationTriplet"], {})[code] = pts
    return out

def awdb_monthly_storage(triplets, first, last):
    """For lakes that only report once a month. Days between two month ends are filled in evenly."""
    out = {}
    for st in awdb_data(triplets, ["RESC"], "MONTHLY", first, last):
        ends = {}
        for el in st.get("data") or []:
            for v in el.get("values") or []:
                y, m, x = v.get("year"), v.get("month"), number(v.get("value"))
                if not y or not m or not 1 <= m <= 12 or x is None or x < 0: continue
                ends[day_index(dt.date(y + 1, 1, 1) if m == 12 else dt.date(y, m + 1, 1)) - 1] = x
        pts, days = dict(ends), sorted(ends)
        for a, b in zip(days, days[1:]):
            if 1 < b - a <= 62:
                for d in range(a + 1, b): pts[d] = ends[a] + (ends[b] - ends[a]) * (d - a) / (b - a)
        if pts: out[st["stationTriplet"]] = pts
    return out

# ---------------------------------------------------------------- California (Department of Water Resources, CDEC)

SNOW_CA = {"swe": (82, 3), "depth": (18,), "precip": (2,)}      # 82 is snow water after the state's corrections, 3 is as measured
SENSIBLE = {"swe": 200, "depth": 600, "precip": 300, "storage": 1e8}
CA_HOURS = 8                # its clock is Pacific standard time

def cdec(ids, sensors, length, first, last):
    """{station: {sensor: [(day, hour, value)]}}. -9999 means no reading."""
    q = urllib.parse.urlencode({"Stations": ",".join(ids), "SensorNums": ",".join(map(str, sensors)), "dur_code": length,
                                "Start": ymd(first), "End": ymd(last)}, safe=",")
    out = {}
    for x in get_json(f"{CDEC}?{q}", tries=3):
        m, v = re.match(r"(\d{4})-(\d\d?)-(\d\d?) (\d\d?):", x.get("date") or ""), number(x.get("value"))
        if not m or v is None or v <= -9990: continue
        y, mo, d, h = map(int, m.groups())
        out.setdefault(x["stationId"], {}).setdefault(x["SENSOR_NUM"], []).append((day_index(dt.date(y, mo, d)), h, v))
    return out

def sensible(metric, points):
    """Leaves out impossible readings and one-day spikes. These sensors get less checking than SNOTEL's."""
    p = {d: max(v, 0) for d, v in points.items() if -2 <= v <= SENSIBLE[metric] and (metric != "storage" or v > 0)}
    jump = {"swe": 8, "depth": 40, "precip": 15, "storage": 0}[metric]
    bad = []
    for d, v in p.items():
        a, b = p.get(d - 1), p.get(d + 1)
        if a is None or b is None: continue
        limit = max(jump, .25 * max(a, b)) if metric == "storage" else jump
        if min(abs(v - a), abs(v - b)) > limit and abs(a - b) < limit / 2 and (v - a) * (v - b) > 0: bad.append(d)
    return {d: v for d, v in p.items() if d not in bad}

def middle(l):
    l = sorted(l); n = len(l)
    return None if not n else l[n // 2] if n % 2 else (l[n // 2 - 1] + l[n // 2]) / 2

def cdec_snow_daily(ids, first, last):
    """{station: {measure: {day: value as the day ends}}}, to match SNOTEL.
    Its snow numbers are read as the day begins, so they belong to the day before. Precipitation is read as the day ends."""
    got, out = cdec(ids, [82, 3, 18, 2], "D", first, last + 1), {}
    for id, sensors in got.items():
        days = {n: {d: v for d, _, v in l} for n, l in sensors.items()}
        fixed, raw = days.get(82, {}), days.get(3, {})
        both = sorted(set(fixed) & set(raw))[-60:]
        off = middle([fixed[d] - raw[d] for d in both]) or 0
        swe = {**{d: v + off for d, v in raw.items()}, **fixed}
        out[id] = {m: sensible(m, {d - back: v for d, v in p.items() if first <= d - back <= last})
                   for m, p, back in (("swe", swe, 1), ("depth", days.get(18, {}), 1), ("precip", days.get(2, {}), 0))}
    return out

def cdec_storage(ids, first, last):
    """{station: {day: acre-feet as the day ends}}"""
    return {id: sensible("storage", {d: v for d, _, v in s.get(15, [])}) for id, s in cdec(ids, [15], "D", first, last).items()}

def cdec_snow_hourly(ids, first, last):
    """{station: {measure: {seconds since 1970: value}}}, as measured."""
    out = {}
    for id, sensors in cdec(ids, [3, 18, 2], "H", day_of(first) - 1, day_of(last) + 1).items():
        for n, m in ((3, "swe"), (18, "depth"), (2, "precip")):
            p = {d * 86400 + (h + CA_HOURS) * 3600: v for d, h, v in sensors.get(n, []) if -2 <= v <= SENSIBLE[m]}
            out.setdefault(id, {})[m] = {t: max(v, 0) for t, v in p.items() if first <= t <= last}
    return out

def line_up(hourly, daily, before):
    """The state corrects its daily numbers but not the hourly ones, so move the hourly ones to match.
    Uses midnights both have; failing that, hours already published."""
    ends = [daily[d] - v for t, v in hourly.items() if (t - CA_HOURS * 3600) % 86400 == 0
            for d in [(t - CA_HOURS * 3600) // 86400 - 1] if d in daily]
    off = middle(ends)
    if off is None: off = middle([before[t] - v for t, v in hourly.items() if t in before])
    if off is None: return {}           # nothing to go by, and a mismatch would look like a huge storm
    return {t: max(v + off, 0) for t, v in hourly.items()}

STEP = {"swe": (2, .4), "depth": (12, 3), "precip": (2, .4)}        # inches, and inches an hour

def steady(metric, hourly, daily):
    """Leaves out hourly readings no storm could explain: too big a jump from the last good one, for the hours between."""
    if not hourly: return hourly
    near, rate = STEP[metric]
    d = max(daily, default=0)
    at, start = (d + 1) * 86400 + CA_HOURS * 3600, daily.get(d)
    if start is None or at < min(hourly) - 4 * 86400: at, start = min(hourly), middle(hourly.values())
    out = {}
    def walk(times):
        when, last = at, start
        for t in times:
            if abs(hourly[t] - last) <= near + rate * min(abs(t - when) / 3600, 10): out[t] = last = hourly[t]; when = t
    walk(sorted(t for t in hourly if t >= at))
    walk(sorted((t for t in hourly if t < at), reverse=True))
    return out

# ---------------------------------------------------------------- Colorado (Division of Water Resources)

DWR_ROWS_A_DAY = 480000     # the state allows 600,000 without an account
DWR_SPARE = 100000          # of those, how many history leaves alone, so the newest readings keep coming all day

class Allowance:
    """Counts what's been asked of Colorado today, so we stay well inside its limit."""
    path = OUT / "colorado.json"
    @classmethod
    def used(cls, today):
        r = read(cls.path) or {}
        return r["rows"] if r.get("day") == today else 0
    @classmethod
    def add(cls, today, rows): write(cls.path, encode({"day": today, "rows": cls.used(today) + rows}))

def dwr(path, today, spare=0, **q):
    if Allowance.used(today) >= DWR_ROWS_A_DAY - spare: raise Slow(429, "Colorado")
    rows, page = [], 1
    while page <= 20:
        got = get_json(f"{DWR}{path}/?" + urllib.parse.urlencode({"format": "json", "pageSize": 50000, "pageIndex": page, **q}, safe=",/"), tries=3)
        rows += got.get("ResultList") or []
        if page >= (got.get("PageCount") or 1): break
        page += 1
    Allowance.add(today, len(rows))
    return rows

def us_date(day): return to_date(day).strftime("%m/%d/%Y")

def local_time(s):
    """These times come with Colorado's offset from UTC, or without one, meaning Mountain time."""
    try: at = dt.datetime.fromisoformat(re.sub(r"\.\d+", "", s or ""))
    except ValueError: return None
    return (at if at.tzinfo else at.replace(tzinfo=ZoneInfo("America/Denver"))).timestamp()

def cfs(x):
    """A flow, unless the state itself doubts it. Straight off the gauge ("O"), a second flag means ice (which can make
    a river look ten times too high) or a seasonal shutdown. USGS hides those too. Reviewed ones are fine."""
    v = number(x.get("measValue", x.get("value")))
    if v is None or v < 0 or (x.get("flagA") == "O" and x.get("flagB")): return None
    return v

def dwr_daily(ids, first, last, today, spare=0):
    """The state's published record: reviewed where that's been done, straight off the gauge since then."""
    out = {i: {} for i in ids}
    for x in dwr("surfacewater/surfacewatertsday", today, spare, **{"abbrev": ",".join(ids), "min-measDate": us_date(first), "max-measDate": us_date(last)}):
        if x.get("measType") != "Streamflow": continue
        d, v = parse_day(x.get("measDate")), cfs(x)
        if d is not None and v is not None and x.get("abbrev") in out: out[x["abbrev"]][d] = v
    return out

def dwr_hours(ids, first, last, today):
    """Hourly averages, to fill in after a gap."""
    out = {i: {} for i in ids}
    for x in dwr("telemetrystations/telemetrytimeserieshour", today, parameter="DISCHRG", abbrev=",".join(ids), startDate=us_date(day_of(first)), endDate=us_date(day_of(last) + 1)):
        t, v = local_time(x.get("measDateTime") or x.get("measDate")), cfs(x)
        if t is not None and v is not None and first <= t <= last and x.get("abbrev") in out: out[x["abbrev"]][round(t / 900) * 900] = v
    return out

# ---------------------------------------------------------------- normals

def normals(points, current_wy, window=3, min_samples=5):
    """Median for each day of the water year (give or take 3 days) over past water years.
    Must match Normals.compute in the app."""
    buckets = [[] for _ in range(366)]
    for d, v in points.items():
        wy = water_year(d)
        if wy >= current_wy: continue
        k0 = d - wy_start(wy)
        for k in range(max(k0 - window, 0), min(k0 + window, 365) + 1): buckets[k].append(v)
    out = []
    for b in buckets:
        b.sort(); n = len(b)
        out.append(None if n < min_samples else b[n // 2] if n % 2 else (b[n // 2 - 1] + b[n // 2]) / 2)
    return out

# ---------------------------------------------------------------- files

def tidy(name):
    n = (name or "").strip()
    return " ".join(w.capitalize() for w in n.split(" ")) if n == n.upper() else n

def compact(v):
    if v is None: return None
    v = round(v, 2)
    return int(v) if v == int(v) else v

def pack(points):
    """{day: value} → {"d": first day, "v": [value or null, …]}"""
    if not points: return {"d": 0, "v": []}
    lo, hi = min(points), max(points)
    return {"d": lo, "v": [compact(points.get(d)) for d in range(lo, hi + 1)]}

def unpack(s): return {s["d"] + i: v for i, v in enumerate(s["v"]) if v is not None}

def pack_ticks(points, step):
    """{seconds: value} → {"t": first time, "s": seconds between, "v": [value or null, …]}"""
    lo, hi = min(points), max(points)
    return {"t": lo, "s": step, "v": [compact(points.get(t)) for t in range(lo, hi + 1, step)]}

def unpack_ticks(s): return {s["t"] + i * s["s"]: v for i, v in enumerate(s["v"]) if v is not None}

def encode(obj): return json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode()

def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(data)
    tmp.replace(path)

def restore():
    """Bring back the published files if the saved copy is gone, so nothing has to start over."""
    base = os.environ.get("PREVIOUS_URL", "").strip().rstrip("/")
    if (OUT / "v1" / "index.json").exists() or not base: return
    def fetch(name):
        req = urllib.request.Request(f"{base}/v1/{name}", headers={"User-Agent": AGENT, "Accept-Encoding": "gzip"})
        with urllib.request.urlopen(req, timeout=60) as r:
            data = r.read()
            if r.headers.get("Content-Encoding") == "gzip": data = gzip.decompress(data)
        write(OUT / "v1" / name, data)
    try: areas = get_json(f"{base}/v1/index.json", tries=2)["areas"]
    except Exception as e: return print(f"No earlier build at the published address ({e}).")
    names = ["stations.json"] + [f"{a['id']}/{f}.json" for a in areas for f in ("recent", "history", "now", "rivers", "paths")] + ["basins.json"]
    lost = 0
    with cf.ThreadPoolExecutor(8) as pool:
        for j in [pool.submit(fetch, n) for n in names]:
            try: j.result()
            except Exception: lost += 1
    print(f"Brought back {len(names) - lost} of {len(names)} published files.")

def read(path):
    try: return json.loads(path.read_text())
    except (OSError, ValueError): return None

# ---------------------------------------------------------------- finding stations

WORDS = {"R": "River", "RV": "River", "C": "Creek", "CR": "Creek", "CK": "Creek", "CRK": "Creek", "FK": "Fork", "F": "Fork",
         "N": "North", "S": "South", "E": "East", "W": "West", "M": "Middle", "NF": "North Fork", "SF": "South Fork", "EF": "East Fork",
         "WF": "West Fork", "MF": "Middle Fork", "NR": "near", "NEAR": "near", "BL": "below", "BLW": "below", "BELOW": "below",
         "AB": "above", "ABV": "above", "ABOVE": "above", "AT": "at", "A": "at", "OF": "of", "THE": "the", "AND": "and", "TO": "to",
         "RES": "Reservoir", "LK": "Lake", "MT": "Mount", "MTN": "Mountain", "CONF": "confluence", "DIV": "Diversion", "HWY": "Highway", "XING": "Crossing",
         "DIVS": "Diversions", "INL": "INL", "NRA": "NRA", "HQ": "Headquarters", "USFS": "USFS", "BLM": "BLM", "PH": "Powerhouse", "PP": "Powerplant"}
PLACE = {"near", "below", "above", "at"}
STATES = "AK AZ CA CO ID KS MT ND NE NM NV OK OR SD TX UT WA WY".split()
STATE_WORDS = {"IDAHO", "UTAH", "NEVADA", "OREGON", "WASH", "WYO", "COLO", "CALIF", "ARIZ", "MONT", "NEV", "OREG", "WYOMING", "MONTANA"}

MADE = re.compile(r"\b(bypass|diversions?|spillback|spillway|floodway|canals?|ditch|drains?|lateral|tunnel|wasteway|flume|"
                  r"power ?plant|powerhouse|penstock|pipeline|aqueduct|conduit|return flow|total flow of)\b", re.I)
LIST_VERSION = 4            # raise this to have station lists looked up again right away

def gauge_name(raw):
    """"SNAKE R NR HEISE, ID" → ("Snake River near Heise", "Snake River")"""
    text = re.sub(r"[,.]?\s*\(?\b(?:%s)\)?\.?$" % "|".join(STATES), "", raw.strip())
    text = re.sub(r"\s+\d{1,2}[NS]\s+\d{1,2}[EW]\s+\d+\w*", "", text, flags=re.I)       # survey coordinates
    text = re.sub(r"\bID FALLS\b", "IDAHO FALLS", text)
    # A state in the middle of a name ("NR MINIDOKA ID AT HOWELLS FERRY").
    text = re.sub(r"(?<=\w) (?:ID|UT|NV|AZ|CA|NM|WY|WA)(?= )", lambda m: m[0] if re.search(r"\b(NR|NEAR|AT|AB|ABV|ABOVE|BL|BLW|BELOW)$", text[:m.start()], re.I) else "", text)
    parts = text.replace(",", " ").replace("@", " AT ").split()
    if len(parts) > 2 and parts[-1].upper().strip(".") in STATE_WORDS: parts.pop()
    words = []
    for i, w in enumerate(parts):
        bare = w.upper().strip(".")
        new = WORDS.get(bare)
        # Single letters at the start of a place name ("at C Street") aren't creeks.
        if bare in ("C", "R", "F", "A", "M") and (i == 0 or (words and words[-1] in PLACE)): new = {"M": "Middle"}.get(bare, bare)
        if new is None:
            new = w if any(c.islower() for c in w) else "-".join(x.capitalize() for x in w.split("-"))
            new = re.sub(r"^(Mc|O')([a-z])", lambda m: m[1] + m[2].upper(), new)
        words.append(new)
    name = " ".join(words)
    river = re.split(r" (?:near|below|above|at) ", name)[0]
    return name[:1].upper() + name[1:], river[:1].upper() + river[1:]

def usgs_list(prefix, parameter):
    """{site: record} for every gauge in a basin that has ever had daily means of this."""
    q = {"hydrologic_unit_code": prefix, "parameter_code": parameter, "statistic_id": "00003", "f": "json", "limit": "50000",
         "properties": "monitoring_location_id,monitoring_location_name,hydrologic_unit_code,site_type_code,begin,end"}
    url, out = f"{USGS}combined-metadata/items?{urllib.parse.urlencode(q)}", {}
    for _ in range(60):
        page = get_json(url, usgs_headers())
        rows = page.get("features") or []
        for f in rows:
            p, xy = f.get("properties") or {}, (f.get("geometry") or {}).get("coordinates") or []
            who, first, last = p.get("monitoring_location_id") or "", parse_day(p.get("begin")), parse_day(p.get("end"))
            if not who.startswith("USGS-") or len(xy) < 2 or first is None or last is None: continue
            r = out.setdefault(who[5:], {"name": p.get("monitoring_location_name") or who, "huc": p.get("hydrologic_unit_code") or "",
                                         "type": p.get("site_type_code") or "", "lat": xy[1], "lon": xy[0], "first": first, "last": last})
            r["first"], r["last"] = min(r["first"], first), max(r["last"], last)
        url = next((l.get("href") for l in page.get("links") or [] if l.get("rel") == "next"), None)
        if not rows or not url: break
    return out

def snow_site(s):
    return {"id": "sntl:" + s["stationTriplet"], "kind": "snotel", "name": tidy(s.get("name") or s["stationTriplet"]),
            "location": {"lat": s["latitude"], "lon": s["longitude"]}, "sourceID": s["stationTriplet"],
            **{k: v for k, v in (("elevationFt", s.get("elevation")), ("dataTimeZone", s.get("dataTimeZone"))) if v is not None}}

def lake_site(s, hints={}):
    meta, low = s.get("reservoirMetadata") or {}, (s.get("name") or "").lower()
    cap = meta.get("capacity") or meta.get("usableCapacity") or next((v for k, v in hints.items() if k in low), None)
    return {"id": "res:" + s["stationTriplet"], "kind": "reservoir", "name": tidy(s.get("name") or s["stationTriplet"]),
            "location": {"lat": s["latitude"], "lon": s["longitude"]}, "sourceID": s["stationTriplet"], "provider": "awdb",
            **({"capacityAF": cap} if cap else {})}

# Full storage for California's bigger lakes (acre-feet) and the names people know them by.
CA_LAKES = {"SHA": ("Shasta Lake", 4552000), "ORO": ("Lake Oroville", 3424753), "CLE": ("Trinity Lake", 2448000), "FOL": ("Folsom Lake", 977000),
            "NML": ("New Melones Lake", 2420000), "SNL": ("San Luis Reservoir", 2041000), "DNP": ("Don Pedro Reservoir", 2030000),
            "BER": ("Lake Berryessa", 1602000), "EXC": ("Lake McClure", 1024600), "PNF": ("Pine Flat Lake", 1000000),
            "BUL": ("New Bullards Bar Reservoir", 966103), "DMV": ("Diamond Valley Lake", 810000), "ISB": ("Lake Isabella", 568000),
            "MIL": ("Millerton Lake", 520500), "CMN": ("Camanche Reservoir", 417120), "WRS": ("Lake Sonoma", 381000), "NAC": ("Lake Nacimiento", 377900),
            "HTH": ("Hetch Hetchy Reservoir", 360360), "CAS": ("Castaic Lake", 325000), "NHG": ("New Hogan Lake", 317100), "INV": ("Indian Valley Reservoir", 300600),
            "ALM": ("Lake Almanor", None), "WHI": ("Whiskeytown Lake", 241100), "PAR": ("Pardee Reservoir", None), "TRM": ("Lake Kaweah", 185600),
            "SCC": ("Lake Success", None), "COY": ("Lake Mendocino", None), "BLB": ("Black Butte Lake", None), "CCH": ("Cachuma Lake", None),
            "PYM": ("Pyramid Lake", 171200), "PRR": ("Lake Perris", 131500),
            "CFW": ("Camp Far West Reservoir", None), "CLA": ("Clear Lake", None), "BCL": ("Bucks Lake", None), "MCO": ("Lake McCloud", None),
            "MCS": ("Lake McSwain", None), "HHL": ("Hell Hole Reservoir", None), "ICH": ("Ice House Reservoir", None), "UNV": ("Union Valley Reservoir", None),
            "FMD": ("French Meadows Reservoir", None), "ONF": ("O'Neill Forebay", None), "TAE": ("Lake Thomas A. Edison", None), "ENG": ("Englebright Lake", None),
            "SPG": ("Lake Spaulding", None), "LKF": ("Lake Fordyce", None), "RLL": ("Rollins Reservoir", None), "ENR": ("Lake Eleanor", None)}
NOT_LAKES = {"SWV", "TMT", "BWS", "LUS", "SLF"}     # statewide and combined totals, and shares of a lake that's already there

def california_list():
    """Every California station with a snow or storage sensor. Kept in states/california.json once it's been downloaded."""
    have = read(CALIFORNIA)
    if have: return have["stations"]
    rows, start = [], 0
    while start < 20000:
        q = {"where": "1=1", "outFields": "STA,Station_Name,Latitude,Longitude,Elevation,Sensors", "returnGeometry": "false",
             "orderByFields": "OBJECTID", "resultOffset": start, "resultRecordCount": 1000, "f": "json"}
        got = get_json(f"{CDEC_LIST}?{urllib.parse.urlencode(q)}", tries=3)
        if got.get("error"): raise ValueError(f"California's station list answered {got['error'].get('message')}")
        page = [f["attributes"] for f in got.get("features") or []]
        rows += page; start += len(page)
        if not page or (len(page) < 1000 and not got.get("exceededTransferLimit")): break
    out = []
    for a in rows:
        has = {int(x) for x in re.findall(r"\d+", a.get("Sensors") or "")}
        lat, lon = number(a.get("Latitude")), number(a.get("Longitude"))
        if not has & {3, 82, 18, 15} or lat is None or lon is None: continue
        out.append({"id": a["STA"].strip(), "name": a["Station_Name"].strip(), "lat": round(lat, 5), "lon": round(-abs(lon), 5),
                    "ft": number(a.get("Elevation")), "sensors": sorted(has & {2, 3, 15, 18, 82})})
    if len(out) < 100: raise ValueError(f"California listed only {len(out)} stations")
    write(CALIFORNIA, json.dumps({"from": "California Department of Water Resources, California Data Exchange Center", "stations": out}, indent=0).encode())
    return out

def ca_name(raw):
    n = re.sub(r"\s*\(.*?\)?$", "", raw).strip()
    n = re.sub(r"\s+(DAM|DAM AND LAKE)$", " RESERVOIR" if not re.search(r"\b(LAKE|RESERVOIR|RES)\b", n.upper()) else "", n.upper())
    return " ".join(WORDS.get(w, w.capitalize()) if w in ("RES", "LK", "CK", "CR", "MTN", "MT", "R") else w.capitalize() for w in n.split())

def find_california(place, today, near):
    """{basin: stations}. `near(lat, lon, kind, km)` says whether another agency already covers that spot."""
    listed, out = california_list(), {}
    snow = [s for s in listed if {3, 82} & set(s["sensors"])]
    lakes = [s for s in listed if 15 in s["sensors"] and s["id"] not in NOT_LAKES]
    # Only ones that are still reporting. Snow sensors go quiet for repairs, so give them a couple of months.
    alive, full = {}, {}
    for i in range(0, len(snow), 40):
        got = cdec([s["id"] for s in snow[i:i + 40]], [82, 3], "D", today - 60, today)
        for id, x in got.items(): alive[id] = sum(len(l) for l in x.values())
    for i in range(0, len(lakes), 60):
        for id, p in cdec_storage([s["id"] for s in lakes[i:i + 60]], today - 60, today).items():
            if p: full[id] = max(p.values())
    def add(s, site):
        b = place(s["lat"], s["lon"])
        if b: out.setdefault(b, []).append(site)
    for s in snow:
        if alive.get(s["id"], 0) < 5 or near(s["lat"], s["lon"], "snotel", 1.5): continue
        add(s, {"id": "cdec:" + s["id"], "kind": "snotel", "name": ca_name(s["name"]), "location": {"lat": s["lat"], "lon": s["lon"]},
                "sourceID": s["id"], "provider": "cdec", "dataTimeZone": -CA_HOURS, **({"elevationFt": s["ft"]} if s["ft"] else {})})
    kept, names = [], set()
    for s in sorted((s for s in lakes if full.get(s["id"], 0) >= 1000), key=lambda s: -full[s["id"]]):
        name, cap = CA_LAKES.get(s["id"], (ca_name(s["name"]), None))
        if name in names or any(km_between((s["lat"], s["lon"]), k) < 1 for k in kept) or near(s["lat"], s["lon"], "reservoir", 3, name): continue
        kept.append((s["lat"], s["lon"])); names.add(name)
        add(s, {"id": "cdec-lake:" + s["id"], "kind": "reservoir", "name": name, "location": {"lat": s["lat"], "lon": s["lon"]},
                "sourceID": s["id"], "provider": "cdec", **({"capacityAF": cap} if cap else {})})
    return out

NOT_STREAMS = re.compile(r"\b(outflow|inflow|outlet|flume|weir|inlet|station|reservoir|arroyo channel|lsp|water)\b", re.I)

def find_colorado(place, today, near):
    """{basin: gauges} the state runs itself."""
    rows, out = dwr("telemetrystations/telemetrystation", today, parameter="DISCHRG", pageSize=5000), {}
    if len(rows) < 100: raise ValueError(f"Colorado listed only {len(rows)} stations")
    for x in rows:
        began, last = parse_day(x.get("stationPorStart")), local_time(x.get("measDateTime"))
        if x.get("structureType") != "Stream Gage" or x.get("stationStatus") != "Active" or began is None or last is None: continue
        if began > today - MIN_YEARS * 365 or last < (today - 200) * 86400: continue
        lat, lon = number(x.get("latitude")), number(x.get("longitude"))
        if lat is None or lon is None or near(lat, lon, "gauge", .3, x.get("usgsStationId")): continue
        name, river = gauge_name(re.sub(r"\s*\((?!.*\) \w).*$", "", x["stationName"]).strip().rstrip(","))
        if MADE.search(river) or NOT_STREAMS.search(river): continue
        b = place(lat, lon)
        if b: out.setdefault(b, []).append({"id": "co:" + x["abbrev"], "kind": "gauge", "name": name, "river": river, "sourceID": x["abbrev"],
                                            "provider": "dwr", "location": {"lat": round(lat, 5), "lon": round(lon, 5)}, "temp": False})
    return out

def by_name(l): return sorted(l, key=lambda s: s["name"])

def find_fixed(cfg):
    """An area with its own border and a hand-picked list of gauges (areas/*.json)."""
    b = cfg["bounds"]
    inside = lambda s: b["minLat"] <= s["latitude"] <= b["maxLat"] and b["minLon"] <= s["longitude"] <= b["maxLon"]
    snow = [snow_site(s) for s in awdb_stations([f"*:{st}:SNTL" for st in cfg["states"]], "WTEQ") if inside(s)]
    lakes = [lake_site(s, cfg["capacityHints"]) for s in awdb_stations([f"*:{st}:BOR" for st in cfg["states"]], "RESC")
             if inside(s) and not any(s["stationTriplet"].startswith(g) for g in cfg["gone"])]
    if not snow or not lakes: raise ValueError("NRCS listed no snow sites or no reservoirs")
    gauges = [{"id": "usgs:" + g["id"], "kind": "gauge", "name": g["name"], "location": {"lat": g["lat"], "lon": g["lon"]},
               "sourceID": g["id"], "river": g["river"]} for g in cfg["gauges"]]
    return gauges + by_name(snow + lakes)

def find_basins(basins, today, shapes, saved, problems):
    """{basin: stations} for a list of 4-digit basins, everything found automatically."""
    out = {b: [] for b in basins}
    snow, lakes = awdb_stations(["*:*:SNTL"], "WTEQ"), awdb_stations(["*:*:BOR"], "RESC")
    if not snow or not lakes: raise ValueError("NRCS listed no snow sites or no reservoirs")
    for l, make in ((snow, snow_site), (lakes, lake_site)):
        for s in l:
            if (s.get("huc") or "")[:4] in out: out[s["huc"][:4]].append(make(s))
    # A whole region goes faster asked for by its first two digits.
    regions = {}
    for b in basins: regions.setdefault(b[:2], []).append(b)
    for r, l in regions.items():
        for prefix in ([r] if len(l) > 3 else l):
            flow, temp = usgs_list(prefix, "00060"), usgs_list(prefix, "00010")
            for site, g in flow.items():
                # Natural channels (not canals or ditches), long enough for a normal, and still going.
                # Ice can hide a gauge for months, so "still going" has to be generous.
                if g["huc"][:4] not in out or g["type"] not in ("ST", ""): continue
                if g["last"] < today - 200 or g["last"] - g["first"] < MIN_YEARS * 365: continue
                name, river = gauge_name(g["name"])
                if MADE.search(river): continue             # canals and the like that are filed as streams
                out[g["huc"][:4]].append({"id": "usgs:" + site, "kind": "gauge", "name": name, "river": river, "sourceID": site,
                                          "location": {"lat": round(g["lat"], 5), "lon": round(g["lon"], 5)},
                                          "temp": site in temp and temp[site]["last"] >= today - 200})
    # What the states run themselves. If one doesn't answer, keep the stations we had from it.
    every = [s for l in out.values() for s in l]
    def near(lat, lon, kind, km, hint=None):
        first = (hint or "").lower().replace("lake", "").replace("reservoir", "").split()[:1]
        for s in every:
            if s["kind"] != kind: continue
            if kind == "gauge" and hint and s["sourceID"] == hint: return True
            away = km_between((lat, lon), (s["location"]["lat"], s["location"]["lon"]))
            if away < km or (kind == "reservoir" and first and away < 30 and first[0] in s["name"].lower()): return True
        return False
    place = lambda lat, lon: next((b for b in out if inside(shapes.get(b) or [], lat, lon)), None)
    for who, find, touches in (("cdec", find_california, CALIFORNIA_BASINS), ("dwr", find_colorado, COLORADO_BASINS)):
        if not touches & set(out): continue
        try:
            if not any(shapes.get(b) for b in touches & set(out)): raise ValueError("no basin outlines yet to place them with")
            got = find(place, today, near)
        except Exception as e:
            problems.append(f"{'California' if who == 'cdec' else 'Colorado'} station list ({e})")
            got = {b: [s for s in (saved.get(b) or {}).get("stations", []) if s.get("provider") == who] for b in out}
        for b, l in got.items(): out[b] += l
    order = {"gauge": 0, "snotel": 1, "reservoir": 2}
    return {b: sorted(l, key=lambda s: (order[s["kind"]], s["name"])) for b, l in out.items()}

CALIFORNIA_BASINS = {"1503", "1605", "1606", "1710", "1801", "1802", "1803", "1804", "1805", "1806", "1807", "1808", "1809", "1810"}
COLORADO_BASINS = {"1018", "1019", "1102", "1104", "1301", "1401", "1402", "1403", "1404", "1405", "1408"}

def inside(rings, lat, lon):
    """Whether a point is in a basin (each outline is [lat, lon, lat, lon, …])."""
    odd = False
    for r in rings:
        n = len(r) // 2
        for i in range(n):
            a, b, c, d = r[2 * i], r[2 * i + 1], r[2 * i - 2], r[2 * i - 1]
            if (a > lat) != (c > lat) and lon < (d - b) * (lat - a) / (c - a) + b: odd = not odd
    return odd

# ---------------------------------------------------------------- areas

METRICS = {"gauge": ["flow", "temp"], "snotel": ["depth", "swe", "precip"], "reservoir": ["storage"]}

def keys_of(station):
    return [f"{station['id']}|{m}" for m in METRICS[station["kind"]] if m != "temp" or station.get("temp", True)]

class Area:
    """What's saved for one area. `series` holds recent readings; history is only opened when needed."""
    def __init__(self, id, name, stations):
        self.id, self.name, self.stations, self.folder = id, name, stations, OUT / "v1" / id
        r = read(self.folder / "recent.json") or {}
        if r.get("schema") != SCHEMA: r = {}
        n = read(self.folder / "now.json") or {}
        self.wy, self.start, self.stamp = r.get("waterYear"), r.get("historyStart"), r.get("history")
        self.checked, self.complete = r.get("checked", {}), r.get("complete", {})
        self.monthly, self.first, self.normals = set(r.get("monthly", [])), r.get("first", {}), r.get("normals", {})
        self.series = {k: unpack(s) for k, s in r.get("series", {}).items()}
        self.ticks = {k: unpack_ticks(s) for k, s in n.get("series", {}).items()} if n.get("schema") == SCHEMA else {}
        # Files from before `complete` existed always had full history for whatever they'd checked.
        if r and "complete" not in r: self.complete = dict(self.checked)
        self.keys = [k for s in stations for k in keys_of(s)]

    def save(self, now, today):
        keys = [k for k in self.keys if k in self.complete]
        cut = wy_start(self.wy - 1)
        write(self.folder / "recent.json", encode({
            "schema": SCHEMA, "area": self.id, "name": self.name, "built": now, "today": today, "waterYear": self.wy,
            "historyStart": self.start, "recentStart": cut, "history": self.stamp, "stations": self.stations,
            "monthly": sorted(self.monthly & set(keys)), "checked": {k: self.checked[k] for k in keys},
            "complete": {k: self.complete[k] for k in keys}, "first": {k: self.first[k] for k in keys if k in self.first},
            "normals": {k: self.normals[k] for k in keys if k in self.normals},
            "series": {k: pack({d: v for d, v in self.series.get(k, {}).items() if d >= cut}) for k in keys}}))
        write(self.folder / "now.json", encode({"schema": SCHEMA, "area": self.id, "built": now, "series": {
            k: pack_ticks(self.ticks[k], 900 if k.startswith(("usgs:", "co:")) else 3600) for k in keys if self.ticks.get(k)}}))

class Run:
    def __init__(self):
        self.now, self.today = int(time.time()), today_index()
        self.wy = water_year(self.today)
        self.start = wy_start(self.wy - HISTORY_YEARS)
        self.problems, self.put_off, self.fetched = [], set(), 0

    def missed(self, failed, what):
        for site, e in failed.items():
            if isinstance(e, Slow): self.put_off.add(site)
            else: self.problems.append(f"{what} at {site} ({e})")

    # ------------------------------------------------ fifteen years, one area at a time

    def wants_history(self, a):
        """0: nothing to do. 1: a routine refresh. 2: something's missing or a new water year began."""
        if a.wy != self.wy or a.start != self.start or any(k not in a.complete for k in a.keys): return 2
        return 1 if min(a.complete.values(), default=0) < self.now - REFRESH_DAYS * 86400 else 0

    def history(self, a):
        """Downloads what's missing, then works out the normals and splits it into the two files."""
        now, today, start = self.now, self.today, self.start
        h = read(a.folder / "history.json") or {}
        full = {k: unpack(s) for k, s in h.get("series", {}).items()} if h.get("schema") == SCHEMA else {}
        for k, p in a.series.items(): full.setdefault(k, {}).update(p)
        old = now - REFRESH_DAYS * 86400
        need = lambda k: a.complete.get(k, 0) < old
        def keep(k, points):
            full.setdefault(k, {}).update(points)
            a.checked[k] = a.complete[k] = now
            self.fetched += 1
        def rivers():
            for metric, code in (("flow", "00060"), ("temp", "00010")):
                l = [s["sourceID"] for s in a.stations if s["kind"] == "gauge" and not s.get("provider") and f"{s['id']}|{metric}" in a.keys and need(f"{s['id']}|{metric}")]
                size = max(1, 25000 // (today - start + 1))
                for i in range(0, len(l), size):
                    got, failed = usgs_each("daily", l[i:i + size], code, f"{ymd(start)}/{ymd(today)}", statistic_id="00003")
                    for site, rows in got.items(): keep(f"usgs:{site}|{metric}", daily_points(rows))
                    self.missed(failed, f"{metric} history")
        def snowpack(l):
            got = awdb_daily([s["sourceID"] for s in l], ["WTEQ", "PREC", "SNWD"], start, today)
            for s in l:
                for code, m in SNOW: keep(f"{s['id']}|{m}", got.get(s["sourceID"], {}).get(code, {}))
        def storage(l):
            got = awdb_daily([s["sourceID"] for s in l], ["RESC"], start, today)
            quiet = [s for s in l if max(got.get(s["sourceID"], {}).get("RESC", {}), default=0) < today - 40]
            # Lakes that sent nothing lately may only report at the end of each month.
            month = awdb_monthly_storage([s["sourceID"] for s in quiet], start, today) if quiet else {}
            for s in l:
                k, p, m = f"{s['id']}|storage", got.get(s["sourceID"], {}).get("RESC", {}), month.get(s["sourceID"], {})
                if m and max(m) > max(p, default=0): a.monthly.add(k); p = {**p, **m}
                else: a.monthly.discard(k)
                keep(k, p)
        # The states' stations. After the first time, a refresh only goes back a year or so.
        def back(l): return start if any(k not in a.complete for s in l for k in keys_of(s)) else max(start, today - 400)
        def state_snow(l):
            got = cdec_snow_daily([s["sourceID"] for s in l], back(l), today)
            for s in l:
                for m in METRICS["snotel"]: keep(f"{s['id']}|{m}", got.get(s["sourceID"], {}).get(m, {}))
        def state_lakes(l):
            got = cdec_storage([s["sourceID"] for s in l], back(l), today)
            for s in l: keep(f"{s['id']}|storage", got.get(s["sourceID"], {}))
        def state_rivers(l):
            for i in range(0, len(l), 8):
                part = l[i:i + 8]
                try: got = dwr_daily([s["sourceID"] for s in part], back(part), today, today, DWR_SPARE)
                except Exception as e: self.missed({s["sourceID"]: e for s in part}, "flow history"); continue
                for s in part: keep(f"{s['id']}|flow", got[s["sourceID"]])
        wanting = lambda kind, who: [s for s in a.stations if s["kind"] == kind and s.get("provider") == who and any(need(k) for k in keys_of(s))]
        snow, lakes = wanting("snotel", None), wanting("reservoir", "awdb")
        ca_snow, ca_lakes, co = wanting("snotel", "cdec"), wanting("reservoir", "cdec"), wanting("gauge", "dwr")
        jobs = {}
        with cf.ThreadPoolExecutor(4) as pool:
            jobs[pool.submit(rivers)] = "river history"
            for i in range(0, len(snow), 6): jobs[pool.submit(snowpack, snow[i:i + 6])] = "snow history"
            for i in range(0, len(lakes), 8): jobs[pool.submit(storage, lakes[i:i + 8])] = "reservoir history"
            for i in range(0, len(ca_snow), 5): jobs[pool.submit(state_snow, ca_snow[i:i + 5])] = "California snow history"
            for i in range(0, len(ca_lakes), 10): jobs[pool.submit(state_lakes, ca_lakes[i:i + 10])] = "California reservoir history"
            if co: jobs[pool.submit(state_rivers, co)] = "Colorado river history"
            for j in cf.as_completed(jobs):
                if j.exception(): self.problems.append(f"{jobs[j]} in {a.name} ({j.exception()})")

        a.wy, a.start = self.wy, start
        cut = wy_start(a.wy - 1)
        full = {k: {d: v for d, v in full.get(k, {}).items() if start <= d <= today} for k in a.keys if k in a.complete}
        data = encode({"schema": SCHEMA, "area": a.id, "from": start, "to": cut - 1,
                       "series": {k: pack({d: v for d, v in p.items() if d < cut}) for k, p in full.items() if p and min(p) < cut}})
        a.stamp = hashlib.sha256(data).hexdigest()[:16]
        a.first = {k: min(p) for k, p in full.items() if p}
        a.normals = {k: [compact(x) for x in normals(p, a.wy)] for k, p in full.items() if p}
        a.series = {k: {d: v for d, v in p.items() if d >= cut} for k, p in full.items()}
        write(a.folder / "history.json", data)          # first, so recent.json never points at one that isn't there

    # ------------------------------------------------ the newest readings, every area at once

    def latest(self, areas):
        now, today = self.now, self.today
        oldest = now - now % 3600 - NOW_DAYS * 86400
        homes, sites = {}, {}                           # a station can be in more than one area
        for a in areas:
            for s in a.stations:
                sites[s["id"]] = s
                for k in keys_of(s):
                    if k in a.complete: homes.setdefault(k, []).append(a)
        def tick_end(k): return max((max(a.ticks[k]) for a in homes[k] if a.ticks.get(k)), default=oldest)
        def add_ticks(k, points):
            for a in homes.get(k, []):
                a.ticks[k] = {t: v for t, v in {**a.ticks.get(k, {}), **points}.items() if oldest <= t <= now}
            self.fetched += 1
        def add_days(k, points):
            for a in homes.get(k, []):
                a.series.setdefault(k, {}).update({d: v for d, v in points.items() if d <= today})
                a.checked[k] = now
            self.fetched += 1
        def due(k): return any(now - a.checked.get(k, 0) > DAILY_HOURS * 3600 for a in homes[k])
        def since(keys): return max(self.start, day_of(min(a.checked[k] for k in keys for a in homes[k])) - 30)
        def usgs_keys(metric): return [k for k in homes if k.startswith("usgs:") and k.endswith("|" + metric)]
        site = lambda k: k[5:].split("|")[0]

        def rivers_now(metric, code):
            keys = usgs_keys(metric)
            if metric == "temp":        # some gauges measured temperature once but don't now
                keys = [k for k in keys if any(max(a.series.get(k) or [0]) >= today - 30 for a in homes[k])]
            start = {k: max(oldest, tick_end(k) - 3600) for k in keys}
            # Gauges that have gone quiet (iced over, say) go separately so they don't make the rest slower.
            for l in ([k for k in keys if start[k] > now - 6 * 3600], [k for k in keys if start[k] <= now - 6 * 3600]):
                if not l: continue
                first = min(start[k] for k in l)
                size = max(1, min(100, 45000 // int((now - first) / 900 + 1)))
                for i in range(0, len(l), size):
                    got, failed = usgs_each("continuous", [site(k) for k in l[i:i + size]], code, f"{iso(first)}/{iso(now)}")
                    for s, rows in got.items(): add_ticks(f"usgs:{s}|{metric}", quarter_hours(rows))
                    self.missed(failed, f"latest {metric}")
        def rivers_daily(metric, code):
            l = [k for k in usgs_keys(metric) if due(k)]
            for i in range(0, len(l), 100):
                part = l[i:i + 100]
                got, failed = usgs_each("daily", [site(k) for k in part], code, f"{ymd(since(part))}/{ymd(today)}", statistic_id="00003")
                for s, rows in got.items(): add_days(f"usgs:{s}|{metric}", daily_points(rows))
                self.missed(failed, f"daily {metric}")
        def rivers():                   # most useful first, in case USGS cuts us off partway
            rivers_now("flow", "00060"); rivers_daily("flow", "00060"); rivers_daily("temp", "00010"); rivers_now("temp", "00010")
        def snow_now(l):
            zones = {s["sourceID"]: s.get("dataTimeZone") if s.get("dataTimeZone") is not None else -8 for s in l}
            first = max(oldest, min(tick_end(f"{s['id']}|swe") for s in l) - 3600)
            got = awdb_hourly(zones, [c for c, _ in SNOW], first, now)
            for s in l:
                for code, m in SNOW: add_ticks(f"{s['id']}|{m}", got.get(s["sourceID"], {}).get(code, {}))
        def snow_daily(l):
            got = awdb_daily([s["sourceID"] for s in l], [c for c, _ in SNOW], since([f"{s['id']}|swe" for s in l]), today)
            for s in l:
                for code, m in SNOW: add_days(f"{s['id']}|{m}", got.get(s["sourceID"], {}).get(code, {}))
        def lakes_daily(l):
            monthly = [s for s in l if any(f"{s['id']}|storage" in a.monthly for a in homes[f"{s['id']}|storage"])]
            first = since([f"{s['id']}|storage" for s in l])
            got = awdb_daily([s["sourceID"] for s in l], ["RESC"], first, today)
            month = awdb_monthly_storage([s["sourceID"] for s in monthly], first - 62, today) if monthly else {}
            for s in l:
                add_days(f"{s['id']}|storage", {**month.get(s["sourceID"], {}), **got.get(s["sourceID"], {}).get("RESC", {})})

        def ca_snow_now(l):
            first = max(oldest, min(now - 2 * 86400, min(tick_end(f"{s['id']}|swe") for s in l) - 7200))
            got = cdec_snow_hourly([s["sourceID"] for s in l], first, now)
            for s in l:
                for m, p in got.get(s["sourceID"], {}).items():
                    k = f"{s['id']}|{m}"
                    if k not in homes or not p: continue
                    daily = homes[k][0].series.get(k, {})
                    if m != "depth": p = line_up(p, daily, homes[k][0].ticks.get(k, {}))
                    # Go by the daily ones again each time, so a sensor that's fixed comes back.
                    add_ticks(k, steady(m, p, daily))
        def ca_snow_daily(l):
            got = cdec_snow_daily([s["sourceID"] for s in l], since([f"{s['id']}|swe" for s in l]), today)
            for s in l:
                for m in METRICS["snotel"]: add_days(f"{s['id']}|{m}", got.get(s["sourceID"], {}).get(m, {}))
        def ca_lakes_daily(l):
            got = cdec_storage([s["sourceID"] for s in l], since([f"{s['id']}|storage" for s in l]), today)
            for s in l: add_days(f"{s['id']}|storage", got.get(s["sourceID"], {}))
        def ca_snow(l):                 # daily first, so the hourly ones have something to match
            for i in range(0, len(l), 40):
                due_now = [s for s in l[i:i + 40] if due(f"{s['id']}|swe")]
                if due_now: ca_snow_daily(due_now)
                ca_snow_now(l[i:i + 40])
        def co_rivers(l):
            keys = {s["sourceID"]: f"{s['id']}|flow" for s in l}
            gap = [i for i, k in keys.items() if tick_end(k) < now - 3 * 3600 and max(homes[k][0].series.get(k) or [0]) >= today - 3]
            for i in range(0, len(gap), 40):
                for id, p in dwr_hours(gap[i:i + 40], max(oldest, min(tick_end(keys[x]) for x in gap[i:i + 40]) - 3600), now, today).items(): add_ticks(keys[id], p)
            for x in dwr("telemetrystations/telemetrystation", today, parameter="DISCHRG", pageSize=5000, fields="abbrev,measDateTime,measValue,flagA,flagB"):
                t, v = local_time(x.get("measDateTime")), cfs(x)
                if x.get("abbrev") in keys and t is not None and v is not None: add_ticks(keys[x["abbrev"]], {round(t / 900) * 900: v})
            late = [i for i, k in keys.items() if due(k)]
            for i in range(0, len(late), 40):
                part = late[i:i + 40]
                for id, p in dwr_daily(part, since([keys[x] for x in part]), today, today).items(): add_days(keys[id], p)

        every = [s for s in sites.values() if keys_of(s)[0] in homes]
        have = [s for s in every if s.get("provider") not in ("cdec", "dwr") and keys_of(s)[-1] in homes]
        state = lambda kind, who: [s for s in every if s["kind"] == kind and s.get("provider") == who and all(k in homes for k in keys_of(s))]
        snow = sorted((s for s in have if s["kind"] == "snotel"), key=lambda s: tick_end(f"{s['id']}|swe"))
        snow_due = [s for s in snow if due(f"{s['id']}|swe")]
        lakes = [s for s in have if s["kind"] == "reservoir" and due(f"{s['id']}|storage")]
        jobs = {}
        with cf.ThreadPoolExecutor(4) as pool:
            jobs[pool.submit(rivers)] = "latest river readings"
            for i in range(0, len(snow), 20): jobs[pool.submit(snow_now, snow[i:i + 20])] = "latest snow readings"
            for i in range(0, len(snow_due), 40): jobs[pool.submit(snow_daily, snow_due[i:i + 40])] = "daily snow readings"
            for i in range(0, len(lakes), 40): jobs[pool.submit(lakes_daily, lakes[i:i + 40])] = "reservoirs"
            if l := state("snotel", "cdec"): jobs[pool.submit(ca_snow, l)] = "California snow"
            if l := [s for s in state("reservoir", "cdec") if due(f"{s['id']}|storage")]: jobs[pool.submit(ca_lakes_daily, l)] = "California reservoirs"
            if l := state("gauge", "dwr"): jobs[pool.submit(co_rivers, l)] = "Colorado rivers"
            for j in cf.as_completed(jobs):
                if j.exception(): self.problems.append(f"{jobs[j]} ({j.exception()})")

SNOW = (("WTEQ", "swe"), ("PREC", "precip"), ("SNWD", "depth"))

def overview(areas, now):
    """One row a station: id, kind, name, lat, lon, area, day, value, percent of normal."""
    rows, seen = [], set()
    for a in areas:
        for s in a.stations:
            k = f"{s['id']}|{METRICS[s['kind']][0]}"
            if s["kind"] == "snotel" and not a.series.get(k): k = f"{s['id']}|swe"      # many California sites have no depth sensor
            if s["id"] in seen or k not in a.complete: continue
            seen.add(s["id"])
            p, day, value, pct = a.series.get(k) or {}, None, None, None
            if p:
                day = max(p); value = compact(p[day])
                n = (a.normals.get(k) or [None] * 366)[day - wy_start(water_year(day))]
                if n: pct = round(p[day] / n * 100)
            if pct is None and s["kind"] == "snotel":       # no depth normal yet: judge by snow water, as the app does
                w, water = f"{s['id']}|swe", a.series.get(f"{s['id']}|swe")
                n = (a.normals.get(w) or [None] * 366)[max(water) - wy_start(water_year(max(water)))] if water else None
                if n: pct = round(water[max(water)] / n * 100)
            if day is None: continue        # closed, or never reported
            rows.append([s["id"], s["kind"][0], s["name"], round(s["location"]["lat"], 4), round(s["location"]["lon"], 4), a.id, day, value, pct])
    write(OUT / "v1" / "overview.json", encode({"schema": SCHEMA, "built": now, "stations": rows}))
    return rows

# ---------------------------------------------------------------- rivers

DOWN_KM, UP_KM = 150, 80        # how far to follow a river below a gauge, and above the highest one

def km_between(a, b): return math.hypot((b[0] - a[0]) * 111, (b[1] - a[1]) * 111 * math.cos(math.radians(a[0])))

def nearest_on(p, line):
    """(km away, piece number, point) for the spot on a line closest to p."""
    best, squash = (1e9, 0, line[0]), math.cos(math.radians(p[0]))
    for i, (a, b) in enumerate(zip(line, line[1:])):
        dx, dy = (b[1] - a[1]) * squash, b[0] - a[0]
        l2 = dx * dx + dy * dy
        f = max(0, min(1, ((p[1] - a[1]) * squash * dx + (p[0] - a[0]) * dy) / l2)) if l2 else 0
        q = [a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f]
        d = km_between(p, q)
        if d < best[0]: best = (d, i, q)
    return best

def simplify(pts, tolerance=0.0006):
    """Drops points that don't change the shape by more than about 60 metres."""
    if len(pts) < 3: return pts
    keep, stack = {0, len(pts) - 1}, [(0, len(pts) - 1)]
    while stack:
        a, b = stack.pop()
        dx, dy = pts[b][1] - pts[a][1], pts[b][0] - pts[a][0]
        l2, far, at = max(dx * dx + dy * dy, 1e-12), -1, a
        for i in range(a + 1, b):
            t = max(0, min(1, ((pts[i][1] - pts[a][1]) * dx + (pts[i][0] - pts[a][0]) * dy) / l2))
            d = (pts[a][1] + t * dx - pts[i][1]) ** 2 + (pts[a][0] + t * dy - pts[i][0]) ** 2
            if d > far: far, at = d, i
        if far > tolerance ** 2: keep.add(at); stack += [(a, at), (at, b)]
    return [pts[i] for i in sorted(keep)]

def channel(site, mode, km, at=None):
    """The river below (DM) or above (UM) a gauge, as [[channel id, points]] running downstream."""
    where = f"nwissite/USGS-{site}"
    if ":" in site:                     # a state gauge: find the channel at its location
        near = get_json(f"{NLDI}comid/position?" + urllib.parse.urlencode({"coords": f"POINT({at[1]} {at[0]})", "f": "json"}), tries=3)
        f = (near.get("features") or [None])[0]
        line = [[c[1], c[0]] for c in ((f or {}).get("geometry") or {}).get("coordinates") or []]
        if len(line) < 2 or nearest_on(at, line)[0] > .6: return []
        where = f"comid/{f['properties']['comid']}"
    data = get_json(f"{NLDI}{where}/navigation/{mode}/flowlines?distance={km}&f=json", tries=3)
    pieces = []
    for f in data.get("features") or []:
        g, props = f.get("geometry") or {}, f.get("properties") or {}
        lines = {"LineString": [g.get("coordinates")], "MultiLineString": g.get("coordinates")}.get(g.get("type")) or []
        pts = [[c[1], c[0]] for l in lines for c in l or []]
        if len(pts) > 1: pieces.append([str(props.get("nhdplus_comid") or props.get("comid") or ""), pts])
    key = lambda p: (round(p[0], 4), round(p[1], 4))
    starts, ends = {key(p[1][0]): i for i, p in enumerate(pieces)}, {key(p[1][-1]): i for i, p in enumerate(pieces)}
    best = []
    for last in [i for i, p in enumerate(pieces) if key(p[1][-1]) not in starts] or range(len(pieces)):
        order, used = [last], {last}
        while (up := ends.get(key(pieces[order[-1]][1][0]))) is not None and up not in used: order.append(up); used.add(up)
        if len(order) > len(best): best = order
    return [[pieces[i][0], [[round(c, 5) for c in q] for q in simplify(pieces[i][1])]] for i in reversed(best)]

class Rivers:
    """Traces the channel at every gauge, once, and keeps what the river service sent in paths.json."""
    def __init__(self, areas):
        self.areas = areas
        self.paths = {a.id: read(a.folder / "paths.json") or {} for a in areas}
        self.gauges = {}                # number → (area, position)
        for a in areas:
            for s in a.stations:
                if s["kind"] == "gauge": self.gauges.setdefault(s["id"] if s.get("provider") else s["sourceID"], (a, [s["location"]["lat"], s["location"]["lon"]]))
        self.flow = {}
        for g, (a, _) in self.gauges.items():
            n = [x for x in a.normals.get(f"{g if ':' in g else 'usgs:' + g}|flow") or [] if x is not None]
            self.flow[g] = sum(n) / len(n) if n else 0

    def path(self, g, mode): return self.paths[self.gauges[g][0].id].get(f"{g}|{mode}")

    def fetch(self, jobs, until):
        """Downloads channels until done or out of time. Returns how many are left."""
        left, fails, changed = len(jobs), 0, set()
        with cf.ThreadPoolExecutor(4) as pool:
            for i in range(0, len(jobs), 40):
                if time.time() > until or fails >= 8: break
                part = {pool.submit(channel, g, m, DOWN_KM if m == "DM" else UP_KM, self.gauges[g][1]): (g, m) for g, m in jobs[i:i + 40]}
                for j in cf.as_completed(part):
                    g, m = part[j]
                    a = self.gauges[g][0].id
                    try: self.paths[a][f"{g}|{m}"] = j.result(); fails = 0
                    except Refused as e:
                        if e.code >= 500 or e.code == 429: fails += 1; continue
                        self.paths[a][f"{g}|{m}"] = []          # the river service doesn't know this gauge
                    except Exception: fails += 1; continue
                    left -= 1; changed.add(a)
        for a in changed: write(OUT / "v1" / a / "paths.json", encode(self.paths[a]))
        if fails >= 8: print("The river channel service isn't answering well, so the rest of the rivers wait for the next run.")
        return left

    def follow(self):
        """For each gauge: the next gauge downstream, and the channel pieces on the way."""
        home = {}                       # channel piece → gauges on it
        for g in self.gauges:
            p = self.path(g, "DM")
            if p: home.setdefault(p[0][0], []).append(g)
        self.next, self.way = {}, {}
        for g, (_, at) in self.gauges.items():
            p = self.path(g, "DM")
            if not p: continue
            here = nearest_on(at, p[0][1])
            same = sorted((nearest_on(self.gauges[o][1], p[0][1])[1:], o) for o in home[p[0][0]] if o != g)
            same = [o for spot, o in same if (spot[0], km_between(p[0][1][spot[0]], spot[1])) > (here[1], km_between(p[0][1][here[1]], here[2]))]
            first = [here[2]] + p[0][1][here[1] + 1:]
            if same:
                end = nearest_on(self.gauges[same[0]][1], first)
                self.next[g], self.way[g] = same[0], [[p[0][0], first[:end[1] + 1] + [end[2]]]]
                continue
            way = [[p[0][0], first]]
            for id, pts in p[1:]:
                if id in home:
                    o = min(home[id], key=lambda x: nearest_on(self.gauges[x][1], pts)[1])
                    end = nearest_on(self.gauges[o][1], pts)
                    way.append([id, pts[:end[1] + 1] + [end[2]]])
                    self.next[g] = o
                    break
                way.append([id, pts])
            self.way[g] = way
        # Of the gauges that flow to the same one, the biggest is the main river; the rest are side streams.
        above = {}
        for g, o in self.next.items(): above.setdefault(o, []).append(g)
        self.main = {}
        for o, l in above.items():
            big = max(l, key=lambda g: self.flow[g])
            if self.flow[big] >= 0.35 * self.flow[o]: self.main[o] = big

    def heads(self): return [g for g in self.gauges if self.path(g, "DM") and g not in self.main]

    def lines(self):
        """{area: [{"id": gauge, "river": label, "p": [lat, lon, …]}]}, upstream to downstream along each river."""
        def flat(way):
            pts = []
            for _, l in way: pts += l if not pts else l[1:]
            return pts
        body, own = {}, {}              # gauge → the river above it
        for g in self.gauges:
            if g in self.main: way = self.way[self.main[g]]
            else:
                up = self.path(g, "UM")
                if not up: continue
                end = nearest_on(self.gauges[g][1], up[-1][1])
                way = up[:-1] + [[up[-1][0], up[-1][1][:end[1] + 1] + [end[2]]]]
            body[g], own[g] = flat(way), {id for id, _ in way}
        taken = {}
        for g, ids in own.items():
            for id in ids: taken.setdefault(id, set()).add(g)
        mains, tails = set(self.main.values()), {}
        for g in self.gauges:           # what's left below the last gauge on a river, down to where it joins another
            if g in mains or g not in self.way: continue
            way = []
            for k, (id, pts) in enumerate(self.way[g]):
                if k and taken.get(id, set()) - {g}: way.append([id, pts[:1]]); break
                way.append([id, pts])
            tails[g] = flat(way)
        out = {a.id: [] for a in self.areas}
        for h in self.gauges:           # start at the top of each river and walk down
            if h in self.main: continue
            g, seen = h, set()
            while g and g not in seen:
                seen.add(g)
                pts = body.get(g, [])
                if g in tails: pts = pts + (tails[g][1:] if pts else tails[g])
                if len(pts) > 1:
                    out[self.gauges[g][0].id].append({"id": g, "river": f"river-{h}", "p": [round(c, 4) for q in simplify(pts) for c in q]})
                n = self.next.get(g)
                g = n if n and self.main.get(n) == g else None
        return out

def rivers(areas, until):
    """Fills in river channels as time allows. Returns how many are still to do."""
    areas = [a for a in areas if a.id.isdigit()]
    if not areas: return 0
    r = Rivers(areas)
    todo = [(g, "DM") for g in r.gauges if r.path(g, "DM") is None]
    if todo: print(f"Tracing rivers: {len(todo)} gauges to go…", flush=True)
    before = sum(len(p) for p in r.paths.values())
    left = r.fetch(todo, until) if todo else 0
    r.follow()
    ups = [(g, "UM") for g in r.heads() if r.path(g, "UM") is None]
    if ups and not left: left = r.fetch(ups, until)
    if sum(len(p) for p in r.paths.values()) == before and all((a.folder / "rivers.json").exists() for a in areas): return left
    for id, l in r.lines().items(): write(OUT / "v1" / id / "rivers.json", encode({"schema": SCHEMA, "area": id, "lines": l}))
    return left

def outlines(names):
    """Basin shapes from the USGS Watershed Boundary Dataset. They don't change, so they're fetched once.
    `names` is {basin: name}. Returns {basin: outlines}."""
    have = {b["id"]: b for b in (read(OUT / "v1" / "basins.json") or {}).get("basins", [])}
    want = [b for b in names if b not in have]
    for i in range(0, len(want), 8):
        q = {"where": "huc4 IN (%s)" % ",".join(f"'{b}'" for b in want[i:i + 8]), "outFields": "huc4", "returnGeometry": "true",
             "maxAllowableOffset": "0.02", "geometryPrecision": "3", "outSR": "4326", "f": "geojson"}
        try: got = get_json(f"{WBD}?{urllib.parse.urlencode(q)}", tries=3)
        except Exception as e: print(f"  problem: basin outlines ({e})"); break
        for f in got.get("features") or []:
            g = f.get("geometry") or {}
            polys = [g["coordinates"]] if g.get("type") == "Polygon" else g.get("coordinates") or []
            rings = [[c for x, y in p[0] for c in (y, x)] for p in polys if p and len(p[0]) > 8]
            if rings: have[f["properties"]["huc4"]] = {"id": f["properties"]["huc4"], "rings": rings}
    write(OUT / "v1" / "basins.json", encode({"schema": SCHEMA, "basins": [{**b, "name": names[k]} for k, b in sorted(have.items()) if k in names]}))
    return {k: b["rings"] for k, b in have.items()}

# ---------------------------------------------------------------- everything

def plan(only, today, now, problems):
    """[(area id, name, stations)]. The station lists are looked up about once a week."""
    saved = read(OUT / "v1" / "stations.json") or {}
    fixed = {c["id"]: c for f in sorted((ROOT / "areas").glob("*.json")) for c in [json.loads(f.read_text())]}
    basins = {b: n for f in sorted((ROOT / "regions").glob("*.json")) for b, n in json.loads(f.read_text())["basins"].items()}
    unknown = [x for x in only if x not in fixed and x not in basins]
    if unknown: raise SystemExit(f"I don't know the area {', '.join(unknown)}. Basin numbers are in regions/west.json.")
    # Areas built before this list existed have their stations in recent.json.
    for id in fixed:
        if id not in saved and (r := read(OUT / "v1" / id / "recent.json")): saved[id] = {"found": 0, "stations": r["stations"]}
    before = {id: {"count": len(x["stations"]), "stations": x["stations"]} for id, x in saved.items()}
    want = lambda id: not only or id in only
    shapes = outlines(basins)
    stale = lambda id: now - (saved.get(id) or {}).get("found", 0) > LIST_DAYS * 86400 or (id in basins and saved[id].get("version") != LIST_VERSION)
    for id, c in fixed.items():
        if want(id) and stale(id):
            try: saved[id] = {"found": now, "stations": find_fixed(c)}
            except Exception as e: problems.append(f"station list for {c['name']} ({e})")
    look = [b for b in basins if want(b) and stale(b)]
    if look:
        print(f"Looking up stations in {len(look)} river basin{'s' if len(look) > 1 else ''}…")
        try:
            n = len(problems)
            lists = find_basins(look, today, shapes, saved, problems)
            found = now if len(problems) == n else now - (LIST_DAYS - .25) * 86400      # try again in a few hours
            for b, l in lists.items(): saved[b] = {"found": found, "version": LIST_VERSION, "stations": l}
        except Exception as e: problems.append(f"station lists ({e})")
    # A list that suddenly loses most of its stations is an agency having trouble, not real closures.
    for id, was in before.items():
        if len(saved[id]["stations"]) < was["count"] * 0.6:
            problems.append(f"the station list for {id} came back with {len(saved[id]['stations'])} instead of {was['count']}; kept the old one")
            saved[id] = {**saved[id], "stations": was["stations"]}
    write(OUT / "v1" / "stations.json", encode(saved))
    return [(id, n, saved[id]["stations"]) for id, n in [(i, c["name"]) for i, c in fixed.items()] + list(basins.items())
            if (want(id) or (OUT / "v1" / id / "recent.json").exists()) and (saved.get(id) or {}).get("stations")]

def check():
    for a in read(OUT / "v1" / "index.json")["areas"]:
        folder = OUT / "v1" / a["id"]
        r, ticks = read(folder / "recent.json"), read(folder / "now.json")["series"]
        assert hashlib.sha256((folder / "history.json").read_bytes()).hexdigest()[:16] == r["history"], "history.json doesn't match recent.json"
        print(f"\n{r['name']}: built {dt.datetime.fromtimestamp(r['built']):%b %d %I:%M %p}")
        def clock(key):
            if key not in ticks: return ""
            t = unpack_ticks(ticks[key]); t0 = max(t)
            return f"latest {t[t0]:,.0f} at {dt.datetime.fromtimestamp(t0):%b %d %I:%M %p}"
        unit = {"gauge": ("flow", "cfs"), "snotel": ("depth", "in deep"), "reservoir": ("storage", "acre-feet")}
        for s in r["stations"]:
            metric, u = unit[s["kind"]]
            key, name = f"{s['id']}|{metric}", s["name"][:44]
            if key not in r["series"]: print(f"  {name:<45} not downloaded yet"); continue
            pts = unpack(r["series"][key])
            if not pts: print(f"  {name:<45} no readings since {ymd(r['recentStart'])}"); continue
            d = max(pts)
            n = (r["normals"].get(key) or [None] * 366)[d - wy_start(water_year(d))]
            pct = f"{pts[d] / n * 100:.0f}% of normal" if n else ""
            print(f"  {name:<45} {ymd(d)}  {pts[d]:>12,.0f} {u:<10} {pct:<16} {clock(key)}".rstrip())

def main():
    global usgs_full, usgs_down, usgs_failures
    p = argparse.ArgumentParser(description="Builds the data files for Snow to Flow.")
    p.add_argument("--check", action="store_true", help="look over what's already in out/")
    p.add_argument("--only", default="", help="just these areas, separated by commas (for example 1704,1601)")
    p.add_argument("--minutes", type=float, default=25, help="how long to spend on history in one run (default 25)")
    p.add_argument("--finish", action="store_true", help="keep going until everything has its history")
    args = p.parse_args()
    if args.check: return check()
    restore()
    if not args.finish: return once(args)
    args.minutes = 600
    for _ in range(24):
        try: left = once(args)
        except SystemExit as e: print(e); left = 1
        if not left: return print("Everything is finished.")
        wait = float(os.environ.get("FINISH_WAIT", "3660")) if usgs_full or usgs_down else 60
        print(f"Carrying on at {dt.datetime.fromtimestamp(time.time() + wait):%I:%M %p}. Leave this window open.\n", flush=True)
        time.sleep(wait)
        usgs_full = usgs_down = False; usgs_failures = 0

def once(args):
    """One run. Returns how many areas still need history."""
    t0 = time.time()
    run = Run()
    only = [x.strip() for x in args.only.split(",") if x.strip()]
    areas = [Area(*x) for x in plan(only, run.today, run.now, run.problems)]

    # New areas first, then ones due for a refresh. Stop when time or the USGS allowance runs out.
    todo = [a for level in (2, 1) for a in areas if run.wants_history(a) == level and (not only or a.id in only)]
    todo.sort(key=lambda a: a.id != "1301")     # all its rivers come from Colorado, so it gets first go at Colorado's daily allowance
    # The newest readings come first, so building up history never holds them back.
    ready = [a for a in areas if a.wy == run.wy and a.complete]
    if ready: run.latest(ready)
    added, before = [], {a.id: set(a.complete) for a in ready}
    for a in todo:
        if usgs_full or usgs_down or time.time() - t0 > args.minutes * 60: break
        print(f"{a.name}: getting {HISTORY_YEARS} years for {len(a.stations)} stations…", flush=True)
        run.history(a)
        a.save(run.now, run.today)      # so an interrupted run keeps what it has
        if set(a.complete) - before.get(a.id, set()): added.append(a)       # new here, or has new stations
    if added: run.latest(added)
    ready += [a for a in added if a not in ready]

    if usgs_down: print(f"USGS wasn't answering, so {len(run.put_off)} gauges were left for the next run.")
    elif run.put_off and not usgs_full:
        print(f"Colorado has a daily limit and we're close to it, so {len(run.put_off)} of its gauges were left for tomorrow.")
    elif run.put_off:
        print(f"USGS has a limit on requests per hour and we reached it. {len(run.put_off)} gauges were left for the next run."
              + ("" if usgs_headers() else "\nA free key raises the limit: https://api.waterdata.usgs.gov/signup"))
    for x in sorted(set(run.problems))[:40]: print("  problem:", x)
    if not run.fetched: raise SystemExit("Nothing could be downloaded, so the last build was left alone.")

    for a in ready: a.save(run.now, run.today)
    rows = overview(ready, run.now)
    left_rivers = rivers(ready, max(t0 + args.minutes * 60, time.time() + 240))
    write(OUT / "v1" / "index.json", encode({"schema": SCHEMA, "areas": [
        {"id": a.id, "name": a.name, "built": run.now, "stations": len(a.stations),
         "bounds": {"minLat": min(s["location"]["lat"] for s in a.stations), "maxLat": max(s["location"]["lat"] for s in a.stations),
                    "minLon": min(s["location"]["lon"] for s in a.stations), "maxLon": max(s["location"]["lon"] for s in a.stations)}}
        for a in ready]}))
    left = sum(1 for a in areas if run.wants_history(a) == 2 and (not only or a.id in only))
    kinds = [sum(1 for r in rows if r[1] == k) for k in "gsr"]
    size = sum(f.stat().st_size for f in OUT.rglob("*.json"))
    print(f"{len(ready)} area{'s' if len(ready) != 1 else ''} ready: {kinds[0]} gauges, {kinds[1]} snow sites, {kinds[2]} reservoirs. {size / 1e6:.0f} MB in all.")
    if left_rivers: print(f"{left_rivers} river channels still to trace. The next run carries on from here.")
    if left: print(f"{left} still need some history. The next run carries on from here.")
    print(f"Done in {time.time() - t0:.0f} seconds.")
    return left + left_rivers

if __name__ == "__main__": main()
