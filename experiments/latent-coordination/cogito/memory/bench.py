"""Local SQLite diagnostic. Run with Python 3, no model or live swarm."""
import json
import platform
import random
import sqlite3
import statistics
import tempfile
from pathlib import Path
from time import perf_counter_ns as now

HERE = Path(__file__).resolve().parent
FIELDS = "id INTEGER PRIMARY KEY, seq INTEGER, author INTEGER, evidence TEXT, a INTEGER, b INTEGER, c INTEGER, d INTEGER"
LOOKUP = """SELECT e.seq,e.author,e.evidence,e.a,e.b,e.c,e.d
            FROM heads h JOIN events e USING(seq) WHERE h.id=?"""
SNAPSHOT = """SELECT h.id,e.seq,e.author,e.evidence,e.a,e.b,e.c,e.d
              FROM src.heads h JOIN src.events e USING(seq)"""


def connect(path):
    con = sqlite3.connect(path, isolation_level=None, uri=True)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=FULL")
    con.execute("PRAGMA cache_size=-32768")
    return con


def writers(root):
    path = root / "source.db"
    first = connect(path)
    first.executescript("""
        CREATE TABLE events(seq INTEGER PRIMARY KEY, id INTEGER, author INTEGER,
                            evidence TEXT, a INTEGER, b INTEGER, c INTEGER, d INTEGER);
        CREATE TABLE heads(id INTEGER PRIMARY KEY,seq INTEGER NOT NULL);
    """)
    return first, connect(path)


def publish(db, author, n, start, count, stride=1, generation=0):
    # One commit assigns the ordered event IDs and publishes their new heads.
    assert start >= 0 and count > 0 and start + (count-1)*stride < n
    db.execute("BEGIN IMMEDIATE")
    try:
        before = db.execute("SELECT coalesce(max(seq),0) FROM events").fetchone()[0]
        db.execute("""
            WITH RECURSIVE ids(k) AS (
                SELECT :start UNION ALL SELECT k+:stride FROM ids WHERE k<:last)
            INSERT INTO events(id,author,evidence,a,b,c,d)
            SELECT k,:author,printf('rule-%08d generation-%03d by writer-%d',k,:g,:author),
                   (4*k+1+:g)%:n, (4*k+2+:g)%:n, (4*k+3+:g)%:n, (4*k+4+:g)%:n
            FROM ids
        """, dict(start=start,stride=stride,last=start+(count-1)*stride,
                  author=author,g=generation,n=n))
        db.execute("INSERT OR REPLACE INTO heads SELECT id,seq FROM events WHERE seq>?", (before,))
        db.commit()
    except BaseException:
        db.rollback()
        raise


def reader(root, name):
    db = connect(root / (name+".db"))
    db.execute("ATTACH DATABASE ? AS src", ((root/"source.db").as_uri()+"?mode=ro",))
    db.execute("PRAGMA src.cache_size=-32768")
    db.execute(f"CREATE TABLE IF NOT EXISTS cache({FIELDS})")
    db.execute("CREATE TABLE IF NOT EXISTS cursor(singleton INTEGER PRIMARY KEY CHECK(singleton=1),seq INTEGER)")
    db.execute("INSERT OR IGNORE INTO cursor VALUES(1,0)")
    return db


def seq(db):
    return db.execute("SELECT seq FROM cursor WHERE singleton=1").fetchone()[0]


def sync(db, after_copy=None):
    """Copy a consistent source snapshot and commit local cache + watermark atomically."""
    start = now()
    db.execute("BEGIN")
    try:
        low = seq(db)
        high = db.execute("SELECT coalesce(max(seq),0) FROM src.events").fetchone()[0]
        if low > high:
            raise ValueError("source history regressed")
        if low == 0:
            db.execute("INSERT INTO cache " + SNAPSHOT + " ORDER BY h.id")
        else:
            db.execute("""INSERT OR REPLACE INTO cache
                SELECT id,seq,author,evidence,a,b,c,d FROM src.events
                WHERE seq>? AND seq<=? ORDER BY seq""", (low, high))
        changed = db.execute("SELECT changes()").fetchone()[0]
        if after_copy:
            after_copy()
        if high != low:
            db.execute("UPDATE cursor SET seq=? WHERE singleton=1", (high,))
        db.commit()
    except BaseException:
        db.rollback()
        raise
    return dict(rows=changed, watermark=high, ms=round((now()-start)/1e6,4))


def verify(db, n):
    # Explicitly compare all values, versions and edges. Keys in each table are unique.
    assert db.execute("SELECT count(*) FROM cache").fetchone()[0] == n
    assert db.execute("SELECT count(*) FROM src.heads").fetchone()[0] == n
    assert db.execute("SELECT 1 FROM ("+SNAPSHOT+" EXCEPT SELECT * FROM cache) LIMIT 1").fetchone() is None
    assert seq(db) == db.execute("SELECT max(seq) FROM src.events").fetchone()[0]


def walk(db, key, hops):
    # One consistent read transaction per request, one indexed lookup per visited fact.
    db.execute("BEGIN")
    seen = set()
    frontier = {key}
    for level in range(hops+1):
        next_keys = set()
        for k in frontier:
            row = db.execute(LOOKUP, (k,)).fetchone()
            if row is None:
                raise AssertionError("broken edge")
            seen.add(k)
            if level < hops:
                next_keys.update(row[3:])
        frontier = next_keys - seen
    db.commit()
    return len(seen)


def lookup_times(db,n,hops,count):
    rng = random.Random(4300+hops)
    times, counts = [], []
    for i in range(-64,count):
        key = rng.randrange(n)
        start = now()
        visited = walk(db,key,hops)
        duration = now()-start
        if i >= 0:
            times.append(duration)
            counts.append(visited)
    return dict(samples=count,mean_rows=round(statistics.mean(counts),2),
                p50_us=round(statistics.median(times)/1000,3),
                p95_us=round(sorted(times)[count*95//100-1]/1000,3))


def trial(root,n):
    a,b = writers(root)
    # Half the keys per writer. The other writer later revises every tenth key.
    publish(a,0,n,0,n//2)
    publish(b,1,n,n//2,n//2)
    returning = reader(root,"returning")
    initial = sync(returning)
    assert initial["rows"] == n
    returning.close()
    publish(b,1,n,0,n//20,10,1)
    publish(a,0,n,n//2,n//20,10,1)
    a.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    fresh, returning = reader(root,"fresh"), reader(root,"returning")
    assert returning.execute("""SELECT count(*) FROM cache c JOIN src.heads h USING(id)
                               WHERE c.seq=h.seq""").fetchone()[0] == 9*n//10
    result = dict(records=n, source_bytes=(root/"source.db").stat().st_size,
                  fresh=sync(fresh), resume=sync(returning))
    assert result["fresh"]["rows"] == n and result["resume"]["rows"] == n//10
    for db in [returning,fresh]:
        verify(db,n)
        again = sync(db)
        assert again["rows"] == 0
        db.close()
    result["cache_bytes"] = (root/"fresh.db").stat().st_size
    result["verified_records_per_reader"] = n
    result["lookup"] = {str(h):lookup_times(a,n,h,c) for h,c in [(0,2000),(1,500),(3,500)]}
    a.close()
    b.close()
    return result


if __name__ == "__main__":
    result = dict(platform=platform.system()+" "+platform.machine(),
                  sqlite=sqlite3.sqlite_version,python=platform.python_version(),cases=[])
    for size in (1000,100000,1000000):
        with tempfile.TemporaryDirectory(dir=HERE) as tmp:
            result["cases"].append(trial(Path(tmp),size))
    print(json.dumps(result,indent=2))
