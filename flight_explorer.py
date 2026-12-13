"""EUROCONTROL flight explorer for Python 3.10+.

    python -m pip install plotly polars
    python flight_explorer.py             # reuses a matching SQLite database
    python flight_explorer.py --rebuild   # rebuild flight_explorer.sqlite from CSVs
    python flight_explorer.py --input FOLDER
    python flight_explorer.py --database path/to/existing.sqlite

All files and calculations stay on this machine. Polars accelerates CSV imports.
A standard-library importer is available for machines without Polars.
"""

import argparse
import base64
import csv
import io
import json
import math
import os
import re
import sqlite3
import sys
import tempfile
import time
import webbrowser
import zlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

START = time.monotonic()
ROOT = Path(__file__).resolve().parent
PROFILES = ("actual", "filed")
POINT_KEYS = ("seq", "lat", "lon", "fl", "t")
pl = None


def duration(seconds):
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


class Progress:
    """One updating line on a terminal, periodic lines when output is redirected."""

    def __init__(self):
        self.tty = sys.stdout.isatty()
        self.stage = "Starting flight explorer"
        self.file = ""
        self.transfer = None
        self.width = 0
        self.last = 0

    def show(self, text, *, final=False, force=False):
        now = time.monotonic()
        if not text.startswith(("CSV ", "File ")):
            self.stage = text
        if not (force or final) and now - self.last < (0.4 if self.tty else 2):
            return
        self.last = now
        line = f"[{duration(now-START)}] {text}"
        if self.tty:
            print("\r" + line.ljust(self.width), end="\n" if final else "", flush=True)
            self.width = 0 if final else len(line)
        else:
            print(line, flush=True)

    def log(self, text):
        self.show(text, final=True)

    @contextmanager
    def step(self, db, label):
        # SQLite does not expose a reliable percentage for a sort or index build.
        start = time.monotonic()
        self.show(label, force=True)

        def tick():
            self.show(f"{label}  ({duration(time.monotonic()-start)} on this step)")
            return 0

        db.set_progress_handler(tick, 150000)
        try:
            yield
        except BaseException:
            self.log(label + " interrupted")
            raise
        else:
            self.log(f"{label}  done in {time.monotonic()-start:.2f}s")
        finally:
            db.set_progress_handler(None, 0)


progress = Progress()


class ImportProgress:
    def __init__(self, inputs):
        self.total = sum(path.stat().st_size for _, path in inputs)
        self.count = len(inputs)
        self.start = time.monotonic()
        self.completed = 0
        self.rows = 0

    def update(self, offset, rows, final=False):
        done = self.completed + offset
        elapsed = max(time.monotonic() - self.start, 0.001)
        speed = done / elapsed
        fraction = min(done / max(self.total, 1), 1)
        eta = (
            duration(math.ceil((self.total - done) / speed))
            if speed and done <= self.total
            else "--:--:--"
        )
        progress.transfer = [done, self.total, self.rows + rows, round(speed / 1e6, 1), eta]
        progress.show(
            f"CSV {fraction:6.2%} | {done/1e6:,.1f}/{self.total/1e6:,.1f} MB | "
            f"{self.rows+rows:,} rows | {speed/1e6:.1f} MB/s | CSV ETA {eta}",
            final=final,
        )
        if final:
            self.completed = done
            self.rows += rows


FIELDS = {
    "id": "ectrlid ectlid eurocontrolid flightid fltuid flightuid samid",
    "seq": "sequencenumber seqnumber seqno seqid sequence",
    "lat": "latitude lat pointlatitude",
    "lon": "longitude lon long lng pointlongitude",
    "fl": "flightlevel fl",
    "time": "timeover timestamp utctime",
    "dep": "adep departureairport",
    "dest": "ades destinationairport",
    "fo": "filedoffblocktime eobt",
    "ao": "actualoffblocktime aobt",
    "fa": "filedarrivaltime",
    "aa": "actualarrivaltime",
}


def norm(value):
    return re.sub("[^a-z0-9]", "", value.lower())


def columns(headers, keys, required):
    names = {norm(h): h for h in headers}
    result = []
    for key in keys.split():
        name = next((names[a] for a in FIELDS[key].split() if a in names), None)
        if name is None and key in required.split():
            raise ValueError(f"Missing {key} among {headers}")
        result.append(name)
    return result


def timestamp(value):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        for fmt in (
            "%d-%m-%Y %H:%M:%S",
            "%d/%m/%Y %H:%M:%S",
            "%d.%m.%Y %H:%M:%S",
            "%d-%m-%Y %H:%M",
            "%d/%m/%Y %H:%M",
        ):
            try:
                dt = datetime.strptime(value, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp()


def minutes(end, start):
    a, b = timestamp(end), timestamp(start)
    if a is not None and b is not None:
        return (a - b) / 60


def number(x):
    if isinstance(x, (int, float)):
        return x if math.isfinite(x) else None
    try:
        n = float(str(x).replace(",", "."))
        return n if math.isfinite(n) else None
    except ValueError:
        return None


def km(a, b):
    lat, lon = map(math.radians, a)
    y, x = map(math.radians, b)
    h = math.sin((y - lat) / 2) ** 2 + math.cos(lat) * math.cos(y) * math.sin((x - lon) / 2) ** 2
    return 12742.0176 * math.asin(math.sqrt(min(1, h)))


def files(root):
    for p in sorted(root.rglob("*")):
        if p.suffix.lower() != ".csv" or not p.is_file():
            continue
        original = re.sub(r"\s*\(\d+\)$", "", p.stem)
        if original != p.stem and p.with_name(original + p.suffix).exists():
            continue
        name = norm(p.stem)
        if name.startswith("flights"):
            yield "flights", p
        for profile in PROFILES:
            if name.startswith("flightpoints" + profile):
                yield profile, p


def pack_python(fid, points):
    """Also used to reunite flight fragments across file or batch boundaries."""
    points.sort(key=lambda p: p[0])
    count = 0
    total = 0.0
    last = prev = None
    good = True
    for seq, lat, lon, _, _ in points:
        if prev is not None:
            if seq == prev:
                raise ValueError(
                    f"Duplicate sequence {seq} for ID {fid}. Check overlapping exports."
                )
            if seq != prev + 1:
                good = False
        prev = seq
        if lat is None or lon is None or abs(lat) > 90 or abs(lon) > 180:
            good = False
            continue
        if last is not None:
            total += km(last, (lat, lon))
        last = lat, lon
        count += 1
    data = dict(zip(POINT_KEYS, zip(*points)))
    return (
        fid,
        count,
        total if good and count >= 2 else None,
        json.dumps(data, separators=(",", ":")),
    )


def python_batch(raw, sep, indexes, points):
    reader = csv.reader(
        io.StringIO(raw.decode("utf-8"), newline=""), delimiter=sep, skipinitialspace=True
    )
    records = []
    grouped = {}
    count = 0
    for row in reader:
        if not row:
            continue
        cells = [row[i].strip() if i is not None else None for i in indexes]
        if not cells[0]:
            raise ValueError("Missing flight ID")
        count += 1
        if points:
            fid, seq, lat, lon, fl, t = cells
            grouped.setdefault(fid, []).append((int(seq), number(lat), number(lon), number(fl), t))
        else:
            fid, dep, dest, fo, ao, fa, aa = cells
            records.append((fid, dep.upper(), dest.upper(), minutes(ao, fo), minutes(aa, fa)))
    if points:
        records = [pack_python(fid, pts) for fid, pts in grouped.items()]
    return count, records


def pack_vector(frame, ordered=False):
    """Compute adjacent great-circle legs in native code with explicit ID boundaries."""
    c = pl.col
    lat, lon = c("lat").radians(), c("lon").radians()
    same = (c("id") == c("id").shift()).fill_null(False)
    h = (lat.diff() / 2).sin().pow(2) + lat.cos() * lat.cos().shift() * (lon.diff() / 2).sin().pow(
        2
    )
    valid = (c("lat").abs() <= 90) & (c("lon").abs() <= 180)
    legs = frame.with_columns(
        valid.fill_null(False).alias("valid"),
        pl.when(same).then(h.clip(0, 1).sqrt().arcsin() * 12742.0176).otherwise(0.0).alias("km"),
        pl.when(same).then(c("seq").diff()).otherwise(1).alias("step"),
        (~same).alias("start"),
    )
    grouped = legs.group_by("id", maintain_order=True).agg(
        c(*POINT_KEYS),
        c("valid").sum().alias("n"),
        pl.when((pl.len() >= 2) & c("valid").all() & (c("step") == 1).all())
        .then(c("km").sum())
        .otherwise(None)
        .alias("d"),
        ((c("start").sum() > 1) | (c("step").min() <= 0)).alias("reorder"),
    )
    if grouped["reorder"].any():
        if ordered:
            fid = grouped.filter(c("reorder"))["id"][0]
            raise ValueError(f"Duplicate point sequence for ID {fid}. Check overlapping exports.")
        return pack_vector(frame.sort("id", "seq"), ordered=True)
    # One row per flight avoids millions of Python/SQLite calls. Each JSON array
    # retains the original point order, timestamps and double precision coordinates.
    return grouped.select("id", "n", "d", pl.struct(*POINT_KEYS).struct.json_encode()).rows()


def parse_batch(raw, sep, indexes, points, width):
    if pl is None:
        return python_batch(raw, sep, indexes, points)
    keys = ("id", *POINT_KEYS) if points else ("id", "dep", "dest", "fo", "ao", "fa", "aa")
    numeric = {"seq": pl.Int64, "lat": pl.Float64, "lon": pl.Float64, "fl": pl.Float64}
    names = [f"field_{i}" for i in range(width)]
    missing = []
    for key, index in zip(keys, indexes):
        if index is None:
            missing.append(pl.lit(None, dtype=numeric.get(key, pl.String)).alias(key))
        else:
            names[index] = key
    schema = {name: numeric.get(name, pl.String) for name in names}
    try:
        table = pl.read_csv(raw, has_header=False, separator=sep, schema=schema)
        if missing:
            table = table.with_columns(missing)
        table = table.with_columns(pl.col("id").str.strip_chars())
        if (
            table["id"].null_count()
            or (table["id"] == "").any()
            or (points and table["seq"].null_count())
        ):
            return python_batch(raw, sep, indexes, points)
        if points:
            return table.height, pack_vector(table)
        # Parse the usual ADRR UTC format in bulk. Less common date formats
        # use the same tolerant parser as the legacy database reader.
        times = ("fo", "ao", "fa", "aa")
        table = table.with_columns(
            pl.col("dep", "dest").str.strip_chars().str.to_uppercase(),
            pl.col(*times).str.strip_chars(),
        )
        stamps = table.select(
            pl.col(*times).str.strptime(pl.Datetime, format="%d-%m-%Y %H:%M:%S", strict=False)
        )
        if any(stamps[k].null_count() != table[k].null_count() for k in times):
            return table.height, [
                (fid, dep, dest, minutes(ao, fo), minutes(aa, fa))
                for fid, dep, dest, fo, ao, fa, aa in table.select(*keys).iter_rows()
            ]
        delays = stamps.select(
            ((pl.col("ao") - pl.col("fo")).dt.total_seconds() / 60).alias("off"),
            ((pl.col("aa") - pl.col("fa")).dt.total_seconds() / 60).alias("arr"),
        )
        return table.height, table.select("id", "dep", "dest").hstack(delays).rows()
    except pl.exceptions.PolarsError:
        # Some spreadsheets use decimal commas or inconsistent trailing delimiters.
        return python_batch(raw, sep, indexes, points)


def batches(stream, size, encoding):
    # Finish each record before handing it to a worker. Doubled CSV quotes
    # contribute an even number, including inside a quoted multiline field.
    while True:
        raw = stream.read(size)
        if not raw:
            return
        if encoding == "utf-16":
            raw += stream.readline()
            while raw.count('"') % 2:
                line = stream.readline()
                if not line:
                    raise ValueError("Unterminated quoted CSV field")
                raw += line
            yield stream.tell(), raw.encode("utf-8")
        else:
            raw += stream.readline()
            while raw.count(b'"') % 2:
                line = stream.readline()
                if not line:
                    raise ValueError("Unterminated quoted CSV field")
                raw += line
            if encoding == "cp1252":
                raw = raw.decode("cp1252").encode("utf-8")
            yield stream.tell(), raw


def read_batches(path, points, size, pool):
    with path.open("rb") as f:
        sample = f.read(4096)
    encoding = "utf-16" if sample.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
    if encoding != "utf-16":
        try:
            sample.decode(encoding)
        except UnicodeDecodeError:
            encoding = "cp1252"
    stream = (
        path.open("r", encoding="utf-16", newline="") if encoding == "utf-16" else path.open("rb")
    )
    with stream:

        def line():
            s = stream.readline()
            return s.strip() if isinstance(s, str) else s.decode(encoding).strip()

        first = line()
        if first.lower().startswith("sep="):
            sep = first[-1]
            first = line()
        else:
            sep = max(",;\t|", key=first.count)
        headers = next(csv.reader([first], delimiter=sep, skipinitialspace=True))
        keys = "id seq lat lon fl time" if points else "id dep dest fo ao fa aa"
        fields = columns(headers, keys, "id seq lat lon" if points else "id dep dest")
        indexes = [headers.index(h) if h else None for h in fields]
        pending = None
        for offset, raw in batches(stream, size, encoding):
            # One pending batch bounds memory and overlaps parsing with writes.
            job = pool.submit(parse_batch, raw, sep, indexes, points, len(headers))
            if pending is not None:
                yield last_offset, pending.result()
            pending = job
            last_offset = offset
        if pending is not None:
            yield last_offset, pending.result()


def unpack(payload):
    data = json.loads(payload)
    return zip(*(data[key] for key in POINT_KEYS))


def merge_fragments(db, profile):
    table = profile + "_tracks"
    # The common case is a complete profile in one chunk. Revisit only IDs
    # found in more than one batch (including files split across several days).
    db.execute(f"""CREATE TEMP TABLE split AS SELECT id FROM {table}
                   GROUP BY id HAVING count(*)>1""")
    total = db.execute("SELECT count(*) FROM split").fetchone()[0]
    for i, (fid,) in enumerate(db.execute("SELECT id FROM split"), 1):
        parts = db.execute(f"SELECT data FROM {table} WHERE id=?", (fid,))
        row = pack_python(fid, [p for payload, in parts for p in unpack(payload)])
        db.execute(f"DELETE FROM {table} WHERE id=?", (fid,))
        db.execute(f"INSERT INTO {table} VALUES (?,?,?,?)", row)
        if i % 500 == 0:
            progress.show(f"Rejoining {profile} tracks {i:,}/{total:,} ({i/total:.1%})")
    db.execute("DROP TABLE split")
    # Preserve the original point-table interface for SQL users. The dashboard
    # reads one complete trajectory by indexed ID instead of expanding this view.
    db.execute(f"""CREATE VIEW {profile} AS SELECT p.id, j.value seq,
      json_extract(p.data,'$.lat['||j.key||']') lat,
      json_extract(p.data,'$.lon['||j.key||']') lon,
      json_extract(p.data,'$.fl['||j.key||']') fl,
      json_extract(p.data,'$.t['||j.key||']') t
      FROM {table} p, json_each(p.data,'$.seq') j""")


PAIR = """CASE WHEN coalesce(departure,'')='' OR coalesce(destination,'')=''
          THEN 'Unmatched' ELSE departure || ' → ' || destination END"""
SUMMARY = f"""SELECT flight_id id, {PAIR} pair, actual_distance_km a,
          filed_distance_km f, extra_distance_km d,arrival_delay_minutes delay,
          offblock_delay_minutes offdelay,coalesce(actual_points,0) na,
          coalesce(filed_points,0) nf FROM flight_analysis"""
ROUTES = """SELECT pair,count(*) n,count(d) paired,sum(na>=2) actual,
            sum(nf>=2) filed FROM summary GROUP BY pair"""
TOTALS = """SELECT sum(n),sum(pair!='Unmatched'),sum(actual),sum(filed),sum(paired),
            coalesce(sum(CASE WHEN pair='Unmatched' THEN n END),0) FROM routes"""


def read_only(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, check_same_thread=False)


@contextmanager
def new_database(target):
    # The previous file is replaced only after a complete, closed, committed build.
    fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=".flight-build-", suffix=".sqlite")
    os.close(fd)
    try:
        with closing(sqlite3.connect(tmp)) as db:
            db.executescript("""
                PRAGMA page_size=32768;
                PRAGMA cache_size=-65536;
                PRAGMA temp_store=FILE;
                PRAGMA journal_mode=OFF;
                PRAGMA synchronous=OFF;
            """)
            yield db
            db.commit()
        with open(tmp, "rb+") as f:
            os.fsync(f.fileno())
        os.replace(tmp, target)
    finally:
        Path(tmp).unlink(missing_ok=True)


def fingerprint(inputs):
    return json.dumps([(str(p), p.stat().st_size, p.stat().st_mtime_ns) for _, p in inputs])


def build(root, target, inputs, signature, batch_mb=8):
    global pl
    if not any(k in PROFILES for k, p in inputs):
        raise ValueError(f"No Flight_Points_Actual or Flight_Points_Filed CSV under {root}")
    try:
        import polars as pl

        progress.log(f"Polars {pl.__version__}, {pl.thread_pool_size()} worker threads")
    except ImportError:
        progress.log(
            "Using Python CSV reader. For faster imports run: python -m pip install polars"
        )
    meter = ImportProgress(inputs)
    progress.log(
        f"[1/5] Importing {meter.count} files ({meter.total/1e6:,.1f} MB) and measuring paths"
    )
    # Temporary build only. Disabling the rollback journal bounds memory for
    # large fragment merges. An incomplete staging file is always discarded.
    with new_database(target) as db:
        db.execute("CREATE TABLE source(signature TEXT)")
        db.execute("INSERT INTO source VALUES (?)", (signature,))
        db.execute(
            "CREATE TABLE flights(id TEXT PRIMARY KEY,dep,dest,offdelay,arrdelay) WITHOUT ROWID"
        )
        for k in PROFILES:
            db.execute(f"CREATE TABLE {k}_tracks(id TEXT,n INTEGER,d REAL,data TEXT)")
            db.execute(f"CREATE INDEX {k}_lookup ON {k}_tracks(id,n,d)")
        with ThreadPoolExecutor(max_workers=1) as pool:
            for i, (k, p) in enumerate(inputs, 1):
                progress.file = (
                    f"File {i}/{meter.count}  {p.name}  ({p.stat().st_size/1e6:,.1f} MB)"
                )
                progress.log(progress.file)
                points = k != "flights"
                sql = (
                    f"INSERT INTO {k}_tracks VALUES (?,?,?,?)"
                    if points
                    else "INSERT INTO flights VALUES (?,?,?,?,?)"
                )
                rows = 0
                try:
                    for offset, (count, records) in read_batches(
                        p, points, batch_mb * 1024**2, pool
                    ):
                        db.executemany(sql, records)
                        rows += count
                        meter.update(offset, rows)
                    db.commit()
                    meter.update(p.stat().st_size, rows, final=True)
                except sqlite3.IntegrityError as e:
                    raise ValueError(
                        f"{p}: duplicate flight IDs. Check for overlapping exports."
                    ) from e
                except (ValueError, IndexError, csv.Error) as e:
                    raise ValueError(f"{p} after {rows:,} input rows: {e}") from e
        progress.file = ""
        for k in PROFILES:
            with progress.step(db, f"[2/5] Checking and joining split {k} paths"):
                merge_fragments(db, k)
                db.commit()

        with progress.step(db, "[3/5] Joining actual paths, flight metadata and filed paths"):
            # Keep each airport pair together on disk. A route histogram can
            # then read adjacent pages even when flight IDs are interleaved.
            db.execute("""
            CREATE TABLE flight_analysis AS
            WITH ids AS (SELECT id FROM flights UNION SELECT id FROM actual_tracks
                         UNION SELECT id FROM filed_tracks)
            SELECT ids.id flight_id, dep departure,dest destination,a.n actual_points,f.n filed_points,
            a.d actual_distance_km,f.d filed_distance_km,a.d-f.d extra_distance_km,
            offdelay offblock_delay_minutes,arrdelay arrival_delay_minutes
            FROM ids LEFT JOIN flights USING(id)
            LEFT JOIN actual_tracks a INDEXED BY actual_lookup USING(id)
            LEFT JOIN filed_tracks f INDEXED BY filed_lookup USING(id)
            ORDER BY dep,dest,a.d DESC,ids.id
            """)
            db.commit()
        with progress.step(db, "[4/5] Indexing flight IDs and airport pairs"):
            db.execute("CREATE UNIQUE INDEX analysis_id ON flight_analysis(flight_id)")
            db.execute("CREATE INDEX route ON flight_analysis(departure,destination)")
            db.execute("CREATE VIEW summary AS " + SUMMARY)
            db.execute(
                f"CREATE INDEX by_pair ON flight_analysis({PAIR},actual_distance_km DESC,flight_id)"
            )
            db.commit()
        with progress.step(db, "[5/5] Saving route counts and dashboard indexes"):
            db.execute("CREATE TABLE routes AS " + ROUTES)
            db.execute("CREATE UNIQUE INDEX route_key ON routes(pair)")
            db.execute("CREATE INDEX busiest ON routes(pair='Unmatched',n DESC,pair)")
            db.execute("CREATE TABLE totals AS " + TOTALS)
            if not db.execute("SELECT * FROM totals").fetchone()[0]:
                raise ValueError("No flight IDs in the CSVs.")
            if fingerprint(list(files(root))) != signature:
                raise ValueError(
                    "CSV files changed during the import. Re-run after copying finishes."
                )
            db.commit()
    progress.log(f"Saved {target.name} ({target.stat().st_size/1e6:,.1f} MB)")


def choose(args):
    root = args.input.resolve()
    old = root / "eurocontrol_flights.sqlite"
    target = root / "flight_explorer.sqlite"
    if args.database:
        return args.database.resolve()
    if old.exists() and not args.rebuild and not target.exists():
        return old
    progress.log("Scanning for EUROCONTROL CSV files and checking the local cache")
    inputs = list(files(root))
    signature = fingerprint(inputs)
    if target.exists() and not args.rebuild:
        with closing(read_only(target)) as check:
            if (
                not inputs
                or check.execute("SELECT signature FROM source").fetchone()[0] == signature
            ):
                return target
    build(root, target, inputs, signature, getattr(args, "batch_mb", 8))
    return target


def quoted(h):
    return '"' + h.replace('"', '""') + '"' if h else "NULL"


def tracks(db):
    result = {}
    for k in PROFILES:
        table = "flight_points_" + k
        headers = [r[1] for r in db.execute(f"PRAGMA table_info({table})")]
        if headers:
            i, s, y, x, h, t = map(
                quoted, columns(headers, "id seq lat lon fl time", "id seq lat lon")
            )
            result[k] = (
                f"SELECT {s},{y},{x},{h},{t} FROM {table} WHERE {i}=? ORDER BY CAST({s} AS INTEGER)"
            )
        elif db.execute(f"PRAGMA table_info({k}_tracks)").fetchone():
            result[k] = f"SELECT data FROM {k}_tracks WHERE id=?"
        elif db.execute(f"PRAGMA table_info({k})").fetchone():
            result[k] = f"SELECT seq,lat,lon,fl,t FROM {k} WHERE id=? ORDER BY seq"
    return result


def prepare(db):
    db.execute("PRAGMA cache_size=-65536")
    db.execute("PRAGMA temp_store=FILE")
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='totals'").fetchone():
        progress.log("Using saved route summaries and indexes")
        return db.execute("SELECT * FROM totals").fetchone()
    # Existing versions of test.py and flight_explorer.py have point indexes
    # already. Only index their one-row-per-flight analysis, in temporary storage.
    with progress.step(db, "[1/3] Reading the previous flight summary"):
        db.execute("CREATE TEMP TABLE summary AS " + SUMMARY)
    with progress.step(db, "[2/3] Indexing airport pairs and IDs"):
        db.execute("CREATE INDEX by_pair ON summary(pair,a DESC,id)")
        db.execute("CREATE UNIQUE INDEX by_id ON summary(id)")
    with progress.step(db, "[3/3] Counting flights on each airport pair"):
        db.execute("CREATE TEMP TABLE routes AS " + ROUTES)
        db.execute("CREATE UNIQUE INDEX route_key ON routes(pair)")
        return db.execute(TOTALS).fetchone()


@lru_cache(maxsize=192)
def hist(db, pair, col):
    where = " FROM summary WHERE pair=? AND " + col + " IS NOT NULL"
    n, lo, hi, avg = db.execute(
        f"SELECT count(*),min({col}),max({col}),avg({col})" + where, (pair,)
    ).fetchone()
    if not n:
        return None
    bins = min(32, max(1, int(math.sqrt(n)))) if hi != lo else 1
    width = (hi - lo) / bins if hi != lo else 1
    counts = [0] * bins
    for i, c in db.execute(
        f"SELECT min(?,cast(({col}-?)/? AS INTEGER)),count(*)" + where + " GROUP BY 1",
        (bins - 1, lo, width, pair),
    ):
        counts[i] = c
    return [n, lo, hi, avg, counts]


def api(db, queries, path, q):
    pair = q.get("pair", "")
    term = q.get("q", "").upper()
    if path == "/routes":
        if not term:
            return db.execute(
                "SELECT * FROM routes ORDER BY pair='Unmatched',n DESC,pair LIMIT 100"
            ).fetchall()
        return db.execute(
            """SELECT * FROM routes WHERE instr(replace(upper(pair),' → ',''),?)>0
            ORDER BY pair='Unmatched',n DESC,pair LIMIT 100""",
            (norm(term).upper(),),
        ).fetchall()
    if path == "/batch":
        ids = json.loads(q.get("ids", "[]"))
        if not isinstance(ids, list) or len(ids) > 8 or any(not isinstance(i, str) for i in ids):
            raise ValueError("Select up to 8 flight IDs")
        return [api(db, queries, "/track", {"id": i}) for i in ids]
    if path == "/stats":
        return [hist(db, pair, c) for c in ("a", "d", "delay")]
    if path == "/examples":
        # Cover the full pair even when the table page contains only long flights.
        sql = """SELECT id,a,f,d,delay,na,nf,offdelay FROM summary WHERE pair=? """
        mean = db.execute("SELECT avg(a) FROM summary WHERE pair=?", (pair,)).fetchone()[0]
        if mean is None:
            return db.execute(sql + "AND (nf>0 OR na>0) ORDER BY id LIMIT 3", (pair,)).fetchall()
        picks = []
        for order in ("a,id", "abs(a-?),id", "a DESC,id DESC"):
            args = (pair, mean) if "?" in order else (pair,)
            row = db.execute(
                sql + "AND a IS NOT NULL ORDER BY " + order + " LIMIT 1", args
            ).fetchone()
            if row not in picks:
                picks.append(row)
        if len(picks) < 3:
            for row in db.execute(sql + "AND (na>0 OR nf>0) ORDER BY id LIMIT 3", (pair,)):
                if row not in picks and len(picks) < 3:
                    picks.append(row)
        return picks
    if path == "/list":
        order = {
            "long": "a DESC",
            "short": "a IS NULL,a",
            "extra": "d DESC",
            "late": "delay DESC",
            "id": "id",
        }.get(q.get("sort"), "a DESC")
        start = max(0, int(q.get("start", "0")))
        condition = "AND instr(upper(id),?)>0" if term else ""
        params = (pair, term, start) if term else (pair, start)
        if q.get("exact"):
            condition = "AND id=?"
            params = (pair, q["exact"], start)
        return db.execute(
            f"""SELECT id,a,f,d,delay,na,nf,offdelay FROM summary
          WHERE pair=? {condition} ORDER BY {order},id LIMIT 51 OFFSET ?""",
            params,
        ).fetchall()
    if path == "/locate":
        return db.execute(
            "SELECT * FROM routes WHERE pair=(SELECT pair FROM summary WHERE id=?)", (q.get("id"),)
        ).fetchone()
    if path == "/track":
        result = {}
        for k, query in queries.items():
            pts = []
            rows = db.execute(query, (q.get("id"),))
            if query.startswith("SELECT data FROM"):
                row = rows.fetchone()
                if not row:
                    continue
                rows = unpack(row[0])
            for seq, y, x, h, t in rows:
                y, x = number(y), number(x)
                if y is None or x is None or abs(y) > 90 or abs(x) > 180:
                    continue
                pts.append([y, x, number(h), t, timestamp(t), number(seq)])
            if pts:
                result[k] = pts
        return result
    raise ValueError("Unknown request")


PAGE = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Flight explorer</title><script src="/plotly.js"></script>
<style>
*{box-sizing:border-box}body{margin:0;background:#f1f5f7;color:#152e43;font:15px system-ui}
main{max-width:1450px;margin:auto;padding:20px}header{background:#102e44;color:white;padding:22px;border-radius:12px}
h1,h2,p{margin:0 0 9px}h1{font-size:26px}h2{font-size:18px}p,small{color:#51697b;line-height:1.55}header small{color:#b6dadd}
#busy{position:fixed;bottom:15px;left:50%;transform:translateX(-50%);background:#102e44;color:white;padding:10px 18px;border-radius:20px;z-index:10;box-shadow:0 2px 6px #1224}
#busy:empty{display:none}
.grid,.stats,.row{display:flex;gap:12px;flex-wrap:wrap}.row{align-items:center;margin:10px 0}
.grid>*,.stats>*{flex:1;min-width:0}.stats b{display:block;font-size:23px;margin-top:8px}
section{background:white;border:1px solid #dce5eb;border-radius:12px;padding:16px;margin-top:14px}
input,select,button{padding:9px;border-radius:6px;border:1px solid #bacbd5;background:white;color:#16344b;font:inherit;max-width:100%}
button{cursor:pointer;background:#115575;color:white}button:disabled{opacity:.4}input[type=checkbox]{accent-color:#057b76}
table{width:100%;border-collapse:collapse;font:13px system-ui;font-variant-numeric:tabular-nums;white-space:nowrap}
td,th{text-align:right;padding:8px;border-bottom:1px solid #e3eaee}th{position:sticky;top:0;background:#f0f5f8}
tr:has(:checked){background:#e2f4f3}tbody tr{cursor:pointer}tbody tr:hover{background:#ecf5fb}
.scroll{overflow:auto;max-height:392px}.chart{height:225px}#map{height:465px}#error{color:#a72413;white-space:pre-wrap}
#legend button{font-weight:bold;border:0}#note{color:#854400;background:#fff2db;padding:8px}#note:empty{display:none}
@media(max-width:950px){.grid{display:block}.stats>*{min-width:110px}main{padding:9px}}
</style><main><header><h1>Flight explorer</h1><small id="source"></small><div class="stats" id="totals"></div></header>
<div id="busy" role="status"></div><p id="error" role="alert"></p><section><h2>Find a flight or airport pair</h2>
<div class="row"><input id="search" placeholder="Airport code, e.g. LFPG" aria-label="Airport code"><select id="routes" aria-label="Airport pair"></select>
<input id="exact" placeholder="Exact ECTRL ID" aria-label="Exact ID"><button id="find">Locate ID</button></div>
<p>Airport pairs are directional. Each ECTRL ID counts once, even when two aircraft follow the same path. Search narrows the list of the 100 busiest matching pairs.</p>
<div id="note"></div></section>
<section><h2 id="heading"></h2><p id="coverage"></p>
<div class="grid"><div><b>Actual distance · km</b><div class="chart" id="length"></div><p>Each bar counts flights in a distance range. A wide spread can indicate several corridors or incomplete tracks.</p></div>
<div><b>Actual minus filed · km</b><div class="chart" id="delta"></div><p>Positive values mean the recorded path was longer. A near-zero difference can also occur on two geographically different paths.</p></div>
<div><b>Arrival versus filed · minutes</b><div class="chart" id="delay"></div><p>Negative means early relative to the last flight plan. Late departure can explain a late arrival even on a shorter path.</p></div></div></section>
<div class="grid"><section><h2>Compare up to 8 flights</h2>
<div class="row"><input id="filter" size="13" placeholder="Filter IDs" aria-label="Filter IDs"><select id="sort" aria-label="Sort flights">
<option value="long">Longest actual</option><option value="short">Shortest actual</option><option value="extra">Most extra km</option><option value="late">Latest arrival vs plan</option><option value="id">Flight ID</option></select>
<button id="clear">Clear</button></div><div class="scroll"><table><thead><tr><th>ECTRL ID</th><th>Actual km</th><th>Filed km</th><th>Δ km</th><th>Arr. min</th><th>Pts A/F</th></tr></thead><tbody id="rows"></tbody></table></div>
<div class="row"><button id="prev">Previous</button><span id="range"></span><button id="next">Next</button></div>
<p>Initial picks target the shortest, nearest-to-mean and longest actual distances across this pair. Selections persist across pages. A/F counts actual and filed points. A dash means unavailable. Charts above include every qualifying ID on this pair.</p></section>
<section><h2>Flight paths</h2><div class="row"><label><input id="actual" type="checkbox" checked> Solid · actual</label><label><input id="filed" type="checkbox" checked> Dashed · filed</label>
<select id="view" aria-label="Map projection"><option>Route map</option><option>Globe</option></select></div>
<div id="map"></div><p>Hover for ID and UTC time. Zoom to inspect deviations. Identical tracks overlap. Click a colored ID below to isolate it, then click again to restore all.</p></section></div>
<div id="legend" class="row"></div>
<div class="grid"><section><h2>Distance by selected flight · km</h2><div id="compare" style="height:310px"></div><p>Compare the two path lengths for each ID. Distances sum great-circle segments between consecutive supplied positions. Truncated extracts can bias the difference.</p></section>
<section><h2>Vertical profile · flight level</h2><div id="alt" style="height:310px"></div><p>Minutes since each profile’s first timestamp, including any initial taxi time. FL 350 represents 35,000 feet of pressure altitude. Plateaus show time at similar flight levels.</p></section></div>
<section><h2>Selected flights · timing and coverage</h2><div class="scroll"><table><thead><tr><th>ID</th><th>Actual first UTC</th><th>Actual last UTC</th><th>Off-block Δ min</th><th>Arrival Δ min</th><th>Distance Δ %</th></tr></thead><tbody id="detail"></tbody></table></div>
<p>Compare first and last positions and times before interpreting a detour. The profiles alone cannot establish weather or closure as the cause. Map outlines from Natural Earth. Flight data from EUROCONTROL ADRR.</p></section></main>
<script>
const $=id=>document.getElementById(id), colors=['#007672','#d14816','#6352bf','#b22165','#2670be','#8a6200','#58812a','#394356'];
const fmt=x=>x==null?'—':x.toLocaleString('en',{maximumFractionDigits:2}), sel=new Map();
let pair='',start=0,focus=null,version=0,listing=0,searching=0,world=[],current=[];
window.onunhandledrejection=e=>$('error').textContent=String(e.reason);
let pending=0;
function debounce(fn){
 let timer;
 return ()=>{clearTimeout(timer); timer=setTimeout(fn,220)}
}
async function get(path,args={}){
 const label={routes:'Finding airport pairs',stats:'Computing distributions',track:'Loading flight path',batch:'Loading selected paths',list:'Reading flights',examples:'Selecting representative flights'};
 pending++; $('busy').textContent=label[path]||'Loading flight data';
 try {
 const r=await fetch('/'+path+'?'+new URLSearchParams(args));if(!r.ok)throw Error(await r.text());return await r.json()
 }finally{if(--pending===0)$('busy').textContent=''}
}
function plot(id,data,layout={}){
 if(!$(id).data)$(id).replaceChildren();
 Plotly.react($(id),data,{margin:{l:50,r:15,b:45,t:30},font:{family:'system-ui',size:11,color:'#355267'},showlegend:false,...layout},
 {responsive:true,displaylogo:false,scrollZoom:id=='map',displayModeBar:id=='map'?'hover':false})
}
function empty(id,msg){Plotly.purge($(id));$(id).textContent=msg}
function histogram(id,row,color){
 if(!row)return empty(id,'No eligible records');
 const [n,lo,hi,avg,counts]=row,w=(hi-lo)/counts.length;
 let labels=counts.map((_,i)=>w?fmt(lo+i*w)+' – '+fmt(lo+(i+1)*w):fmt(lo));
 plot(id,[{type:'bar',x:counts.map((_,i)=>lo+(i+.5)*w),y:counts,width:w?w*.94:.5,
 marker:{color},text:labels,hovertemplate:'%{text}<br>%{y} flights<extra></extra>'}],
 {title:{text:fmt(n)+(n===1?' flight · mean ':' flights · mean ')+fmt(avg),font:{size:13}},yaxis:{title:{text:'Flights'},rangemode:'tozero'},xaxis:{zerolinecolor:'#374457'}})
}
async function routes(id){
 const token=++searching;
 const list=id?[await get('locate',{id})]:await get('routes',{q:$('search').value.trim()});
 if(token!=searching)return;
 if(!list[0]){$('error').textContent='No matching flight or airport pair. The previous selection is still shown.';return}
 $('error').textContent='';$('routes').replaceChildren();
 for(const r of list){let o=new Option(r[0]+' · '+fmt(r[1]),r[0]);o.info=r;$('routes').add(o)}
 await selectPair(id)
}
async function selectPair(id){
 let token=++version;sel.clear();focus=null;start=0;$('filter').value=id||'';
 const r=$('routes').selectedOptions[0].info;pair=r[0];$('heading').textContent=pair+' · '+fmt(r[1])+(r[1]===1?' flight':' flights');
 $('coverage').textContent=fmt(r[3])+' actual paths · '+fmt(r[4])+' filed paths · '+fmt(r[2])+' distance comparisons';
 const statsJob=get('stats',{pair});
 const listJob=page(true,id);
 const stats=await statsJob;if(token!=version)return;
 ['length','delta','delay'].forEach((v,i)=>histogram(v,stats[i],['#197a81','#445d9c','#be592e'][i]));
 await listJob
}
async function page(init=false,id=null){
 const token=++listing,ver=version;
 const rows=await get('list',{pair,start,q:$('filter').value.trim(),sort:$('sort').value,exact:id||''});
 if(token!=listing||ver!=version)return;
 current=rows.slice(0,50);$('rows').replaceChildren();
 $('prev').disabled=!start;$('next').disabled=rows.length<=50;
 $('range').textContent=current.length?(start+1)+'–'+(start+current.length):'No matches';
 for(const r of current){
   let tr=$('rows').insertRow(),cell=tr.insertCell(),box=document.createElement('input');box.type='checkbox';box.value=r[0];
   cell.append(box,document.createTextNode(r[0]));
   for(const v of [...r.slice(1,5).map(fmt),r[5]+'/'+r[6]])tr.insertCell().textContent=v;
   tr.onclick=()=>toggle(r);
 }
 if(init){
   const picks=id?current.filter(r=>r[0]===id):await get('examples',{pair});
   if(ver!==version||token!==listing)return;
   const pendingPicks=picks.map(r=>({r,tracks:{}}));
   for(const item of pendingPicks)sel.set(item.r[0],item);
   highlight();
   const data=await get('batch',{ids:JSON.stringify(picks.map(r=>r[0]))});
   if(ver!==version)return;
   pendingPicks.forEach((v,i)=>v.tracks=data[i]);
   draw()
 }else highlight()
}
function highlight(){
 document.querySelectorAll('#rows input').forEach(b=>b.checked=sel.has(b.value))
}
async function toggle(r,paint=true){
 const key=r[0];focus=null;$('error').textContent='';
 if(sel.has(key))sel.delete(key);
 else if(sel.size<8){
   const item={r,tracks:{}};sel.set(key,item);item.tracks=await get('track',{id:key})
 }else $('error').textContent='Remove a selection to compare a different flight.';
 if(paint)draw()
}
function draw(){
 highlight();
 $('legend').replaceChildren();$('detail').replaceChildren();
 let paths=[],alt=[],rows=[],i=0;
 for(const [id,{r,tracks}] of sel){
   const color=colors[i++],btn=document.createElement('button');btn.style.background=color;
   btn.textContent=id+(focus===id?' · isolated':'');btn.onclick=()=>{focus=focus===id?null:id;draw()};$('legend').append(btn);
   if(focus&&id!==focus)continue;
   rows.push(r);const a=tracks.actual||[],tr=$('detail').insertRow();
   for(const v of [id,a[0]?.[3]||'—',a.at(-1)?.[3]||'—',fmt(r[7]),fmt(r[4]),r[2]&&r[3]!=null?fmt(r[3]*100/r[2])+'%':'—'])tr.insertCell().textContent=v;
   for(const k of ['filed','actual']){
    const p=tracks[k];if(!p||!$(k).checked)continue;
    const line={color,width:k=='actual'?2.4:2,dash:k=='actual'?'solid':'dash'};
    const base={name:id+' '+k,line,mode:'lines+markers',marker:{size:3},text:p.map(t=>t[3]||''),hovertemplate:id+' '+k+'<br>%{text}<extra></extra>'};
    paths.push({...base,lat:p.map(t=>t[0]),lon:p.map(t=>t[1])});
    if(p[0][4]!=null&&p.some(t=>t[2]!=null))alt.push({...base,x:p.map(t=>t[4]==null?null:(t[4]-p[0][4])/60),y:p.map(t=>t[2]),hovertemplate:id+' '+k+' · FL %{y}<br>%{x:.1f} min<extra></extra>'})
   }
 }
 if(!rows.length){for(const id of ['map','compare','alt'])empty(id,'Select a flight to compare.');return}
 plot('compare',['Filed','Actual'].map((k,j)=>({type:'bar',name:k,x:rows.map(r=>r[0]),y:rows.map(r=>r[2-j]),marker:{color:j?'#007672':'#9eb6cd'}})),
 {barmode:'group',showlegend:true,legend:{orientation:'h',y:1.16},xaxis:{type:'category',tickangle:-25},margin:{l:55,r:10,t:42,b:75}});
 if(alt.length)plot('alt',alt,{xaxis:{title:{text:'Elapsed minutes'}},yaxis:{rangemode:'tozero'}});
 else empty('alt','No visible profile has both flight levels and times.');
 if(!paths.length)return empty('map','No visible points. Check profile visibility and the matching point files.');
 drawMap(paths)
}
let basemap=null;
function drawMap(paths){
 const globe=$('view').selectedIndex===1;
 const lat=paths.flatMap(p=>p.lat),lon=paths.flatMap(p=>p.lon),mid=Math.floor(paths[0].lat.length/2);
 const cy=paths[0].lat[mid],cx=paths[0].lon[mid],cos=Math.max(.08,Math.cos(cy*Math.PI/180));
 const wrap=x=>((x-cx+540)%360)-180;
 const xs=lon.map(wrap),minX=Math.min(...xs),maxX=Math.max(...xs),minY=Math.min(...lat),maxY=Math.max(...lat);
 const pad=Math.max(.3,(maxX-minX)*cos*.1,(maxY-minY)*.1);
 const project=(x,y)=>{
   let a=wrap(x),b=y;
   if(!globe)return [a*cos,b];
   const rad=Math.PI/180,l=a*rad,t=b*rad,c=cy*rad;
   if(Math.sin(c)*Math.sin(t)+Math.cos(c)*Math.cos(t)*Math.cos(l)<0)return [null,null];
   return [Math.cos(t)*Math.sin(l),Math.cos(c)*Math.sin(t)-Math.sin(c)*Math.cos(t)*Math.cos(l)]
 };
 const key=[globe,cy,cx].join(',');
 if(basemap?.key!==key){
 let X=[],Y=[];
 for(const ring of world){
   let prev=null;
   for(const [x,y] of ring){
     const u=wrap(x);
     if(!globe&&prev!=null&&Math.abs(u-prev)>180){X.push(null);Y.push(null)}
     prev=u;const [a,b]=project(x,y);X.push(a);Y.push(b)
   }
   X.push(null);Y.push(null)
 }
 basemap={key,X,Y}
 }
 const data=[{x:basemap.X,y:basemap.Y,mode:'lines',line:{color:'#95acb8',width:1},hoverinfo:'skip'}];
 for(const p of paths){
    const pts=p.lat.map((y,i)=>project(p.lon[i],y));
    const {lat,lon,...trace}=p;
    data.push({...trace,x:pts.map(t=>t[0]),y:pts.map(t=>t[1])})
 }
 plot('map',data,{margin:{l:4,r:4,t:4,b:4},plot_bgcolor:'#eff6fa',dragmode:'pan',
 xaxis:{visible:false,range:globe?[-1.05,1.05]:[minX*cos-pad,maxX*cos+pad]},
 yaxis:{visible:false,scaleanchor:'x',scaleratio:1,range:globe?[-1.05,1.05]:[minY-pad,maxY+pad]},
 shapes:globe?[{type:'circle',x0:-1,y0:-1,x1:1,y1:1,line:{color:'#89aabd',width:1}}]:[]})
}
async function main(){
 const [[source,tot],outlines]=await Promise.all([get('info'),get('world')]);$('source').textContent=source;
 ['Flight IDs','Airport pairs','Actual paths','Filed paths','Paired distances','Unmatched IDs'].forEach((label,i)=>{
   let block=document.createElement('div'),b=document.createElement('b');b.textContent=fmt(tot[i]);block.append(b,label);$('totals').append(block)
 });
 if(tot[5])$('note').textContent=fmt(tot[5])+' IDs lack airport metadata. “Unmatched” combines unknown routes. Add the corresponding Flights CSV and rebuild before comparing these as a route.';
 world=outlines;
 $('search').oninput=debounce(()=>routes());$('routes').onchange=()=>selectPair();
 $('find').onclick=()=>routes($('exact').value.trim());
 $('exact').onkeydown=e=>{if(e.key=='Enter')$('find').click()};
 $('filter').oninput=debounce(()=>{start=0;page()});$('sort').onchange=()=>{start=0;page()};
 $('prev').onclick=()=>{start-=50;page()};$('next').onclick=()=>{start+=50;page()};
 $('clear').onclick=()=>{sel.clear();focus=null;draw()};
 for(const id of ['actual','filed','view'])$(id).onchange=draw;
 await routes()
}
main()
</script></html>"""


LOADING = """<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Preparing flights</title>
<style>
body{font:16px system-ui;background:#f1f5f7;color:#152e43;margin:0}
main{max-width:680px;margin:12vh auto;padding:24px}
section{padding:25px;background:white;border-radius:14px;border:1px solid #dce5eb}
h1{font-size:26px;margin:0 0 16px}h2{font-size:19px;margin:0 0 8px}
p{color:#51697b;overflow-wrap:anywhere;line-height:1.55}
progress{width:100%;height:14px;accent-color:#007672;margin:8px 0}
#pct{font-size:28px;color:#007672}#elapsed{float:right}b{font-variant-numeric:tabular-nums}
</style><main><h1>Flight explorer</h1><section role="status">
<h2 id="stage">Opening local flight data…</h2><p id="file"></p>
<div id="csv" hidden><b id="pct"></b><progress id="bar" max="1"></progress>
<div id="amount"></div><p id="rate"></p></div>
<p id="footer"><b id="elapsed"></b>Dashboard opens automatically when ready.</p>
</section></main>
<script>
const $=id=>document.getElementById(id);
async function update(){
 try{
  const response=await fetch('/progress',{cache:'no-store'});
  const s=await response.json();
  if(s.ready){location.replace('/');return}
  $('stage').textContent=s.stage;$('file').textContent=s.file;
  $('elapsed').textContent=s.elapsed+' elapsed';
  if(s.transfer){
   const [done,total,rows,rate,eta]=s.transfer;
   $('csv').hidden=false;
   $('bar').value=done/total;
   $('pct').textContent=(done/total*100).toFixed(2)+'% of CSV data';
   $('amount').textContent=(done/1e6).toFixed(1)+' of '+(total/1e6).toFixed(1)+' MB · '+rows.toLocaleString('en')+' rows';
   $('rate').textContent=done===total?'CSV reading complete. Finishing the database.':rate+' MB/s · '+eta+' estimated CSV time left';
  }
  setTimeout(update,450)
 }catch(e){$('stage').textContent='Connection interrupted. Check the Python terminal for details.';setTimeout(update,2000)}
}
update()
</script></html>"""


def serve(args, plotly_js):
    # The lightweight status page is available during the build. No HTTP
    # handler can query the database until its read-only connection is ready.
    assets = {}
    sql_lock = Lock()
    ready = False

    @lru_cache(maxsize=128)
    def answer(endpoint, params):
        result = api(db, queries, endpoint, dict(params))
        return json.dumps(result, allow_nan=False).encode()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            url = urlsplit(self.path)
            kind = "application/json"
            if url.path == "/progress":
                data = json.dumps(
                    dict(
                        stage=progress.stage,
                        file=progress.file,
                        transfer=progress.transfer,
                        elapsed=duration(time.monotonic() - START),
                        ready=ready,
                    )
                ).encode()
            elif not ready and url.path == "/":
                kind, data = "text/html", LOADING.encode()
            elif not ready:
                self.send_error(503)
                return
            elif url.path in assets:
                kind, data = assets[url.path]
            elif url.path in (
                "/routes",
                "/stats",
                "/track",
                "/locate",
                "/list",
                "/examples",
                "/batch",
            ):
                try:
                    params = tuple(sorted((k, v[0]) for k, v in parse_qs(url.query).items()))
                    with sql_lock:
                        if not ready:
                            return
                        data = answer(url.path, params)
                except (ValueError, sqlite3.Error) as e:
                    self.send_error(400, str(e))
                    return
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", kind + "; charset=utf-8")
            self.send_header(
                "Cache-Control",
                "private, max-age=3600" if url.path in ("/world", "/plotly.js") else "no-store",
            )
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            try:
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        url = f"http://127.0.0.1:{server.server_port}/"
        worker = Thread(target=server.serve_forever, args=(0.1,), daemon=True)
        worker.start()
        db = None
        try:
            if not args.no_open:
                print("Progress and dashboard:", url, flush=True)
                Thread(target=webbrowser.open, args=(url,), daemon=True).start()
            path = choose(args)
            progress.log(f"Opening {path}")
            db = read_only(path)
            totals = prepare(db)
            if not totals[0]:
                raise ValueError("No flight IDs in this database.")
            queries = tracks(db)
            assets.update(
                {
                    "/": ("text/html", PAGE.encode()),
                    "/plotly.js": ("application/javascript", plotly_js().encode()),
                    "/world": ("application/json", zlib.decompress(base64.b64decode(WORLD))),
                    "/info": ("application/json", json.dumps([path.name, totals]).encode()),
                }
            )
            ready = True
            progress.log(
                f"Ready | {totals[0]:,} IDs, {totals[1]:,} airport pairs, {totals[5]:,} unmatched"
            )
            print(url, "   Ctrl+C to stop", flush=True)
            while worker.is_alive():
                worker.join(0.5)
        finally:
            ready = False
            server.shutdown()
            if db is not None:
                with sql_lock:
                    db.close()


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--input", type=Path, default=ROOT / "data", help="CSV folder, defaults to the data subfolder beside this script"
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--database", type=Path, help="Open an existing SQLite file read-only")
    source.add_argument(
        "--rebuild", action="store_true", help="Rebuild the explorer cache from CSVs"
    )
    parser.add_argument(
        "--batch-mb", type=int, default=8, help="Approximate MiB of CSV data per batch (default 8)"
    )
    parser.add_argument(
        "--no-open",
        action="store_true",
        help="Print the dashboard link without launching the browser",
    )
    args = parser.parse_args()
    if args.batch_mb < 1:
        parser.error("--batch-mb must be positive")
    if args.database and not args.database.is_file():
        parser.error(f"Database not found: {args.database}")
    if not args.database and not args.input.is_dir():
        parser.error(f"Folder not found: {args.input}")
    try:
        from plotly.offline import get_plotlyjs
    except ImportError:
        parser.error("Install plotting support with: python -m pip install plotly polars")
    try:
        serve(args, get_plotlyjs)
    except KeyboardInterrupt:
        progress.log("Stopped")
    except (OSError, ValueError, sqlite3.Error) as e:
        parser.error(str(e))


# Natural Earth, public domain, 1:110m country outlines, rounded to 0.01 degree.
WORLD = (
    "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"
    "ZR29jKXDlDoMrcMMO4y0xyb93//7/wDJagMV"
)

if __name__ == "__main__":
    main()
