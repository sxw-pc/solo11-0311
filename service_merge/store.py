import hashlib
import json
import re
import sqlite3
from contextlib import contextmanager


class LedgerError(ValueError):
    """A command violates the input schema or references an undefined object."""


LABEL = re.compile(r"[a-z][a-z0-9-]{0,63}\Z")


def label(value):
    if not isinstance(value, str) or not LABEL.fullmatch(value):
        raise LedgerError(f"invalid identifier {value!r}")
    return value


def labels(value, limit=32):
    if not isinstance(value, list) or len(value) > limit:
        raise LedgerError(f"expected a list of up to {limit} identifiers")
    result = [label(item) for item in value]
    if len(result) != len(set(result)):
        raise LedgerError("identifiers must be unique")
    return result


def tick(value, lower=0, upper=10**12):
    if type(value) is not int or not lower <= value <= upper:
        raise LedgerError(f"integer must be within [{lower}, {upper}]")
    return value


def packed(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def digest(value):
    return hashlib.sha256(packed(value).encode()).hexdigest()


SCHEMA = """
CREATE TABLE IF NOT EXISTS windows (
    id TEXT PRIMARY KEY, regions TEXT NOT NULL, quorum INTEGER NOT NULL, moment INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS facts (
    id TEXT PRIMARY KEY, realm TEXT NOT NULL REFERENCES windows(id), origin TEXT NOT NULL,
    ordinal INTEGER NOT NULL, kind TEXT NOT NULL, service TEXT NOT NULL, body TEXT NOT NULL,
    UNIQUE(realm,origin,ordinal)
);
CREATE INDEX IF NOT EXISTS fact_lookup ON facts(realm,service,kind);
CREATE TABLE IF NOT EXISTS knowledge (
    realm TEXT NOT NULL REFERENCES windows(id), region TEXT NOT NULL,
    fact TEXT NOT NULL REFERENCES facts(id), PRIMARY KEY(realm,region,fact)
);
CREATE TABLE IF NOT EXISTS exchange_receipts (
    event TEXT PRIMARY KEY, realm TEXT NOT NULL REFERENCES windows(id), from_region TEXT NOT NULL,
    to_region TEXT NOT NULL, imported TEXT NOT NULL, missing TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS charters (
    id TEXT PRIMARY KEY, realm TEXT NOT NULL REFERENCES windows(id), publisher TEXT NOT NULL,
    consumer TEXT NOT NULL, mode TEXT NOT NULL, regions TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS editions (
    realm TEXT NOT NULL REFERENCES windows(id), observer TEXT NOT NULL,
    charter TEXT NOT NULL REFERENCES charters(id), revision INTEGER NOT NULL,
    basis TEXT NOT NULL, document TEXT NOT NULL, PRIMARY KEY(realm,observer,charter,revision)
);
CREATE TABLE IF NOT EXISTS alias_index (
    realm TEXT NOT NULL, observer TEXT NOT NULL, charter TEXT NOT NULL, revision INTEGER NOT NULL,
    alias TEXT NOT NULL, candidates TEXT NOT NULL, PRIMARY KEY(realm,observer,charter,revision,alias),
    FOREIGN KEY(realm,observer,charter,revision) REFERENCES editions(realm,observer,charter,revision)
);
CREATE TABLE IF NOT EXISTS configs (
    realm TEXT NOT NULL REFERENCES windows(id), generation INTEGER NOT NULL,
    regions TEXT NOT NULL, quorum INTEGER NOT NULL, mode TEXT NOT NULL, status TEXT NOT NULL,
    fence TEXT NOT NULL, carry TEXT NOT NULL, tombs TEXT NOT NULL, proposal TEXT,
    PRIMARY KEY(realm,generation)
);
CREATE TABLE IF NOT EXISTS commands (
    position INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, raw TEXT NOT NULL, result TEXT NOT NULL
);
"""

MIGRATION_2 = """
CREATE TABLE IF NOT EXISTS configs (
    realm TEXT NOT NULL REFERENCES windows(id), generation INTEGER NOT NULL,
    regions TEXT NOT NULL, quorum INTEGER NOT NULL, mode TEXT NOT NULL, status TEXT NOT NULL,
    fence TEXT NOT NULL, carry TEXT NOT NULL, tombs TEXT NOT NULL, proposal TEXT,
    PRIMARY KEY(realm,generation)
);
INSERT INTO configs (realm,generation,regions,quorum,mode,status,fence,carry,tombs,proposal)
    SELECT id,0,regions,quorum,'base','active','{}','{}','{}',NULL FROM windows;
"""


def open_ledger(path):
    db = sqlite3.connect(path, isolation_level=None, timeout=12)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if version not in (0, 1, 2):
        db.close()
        raise LedgerError(f"unsupported ledger schema {version}")
    if version == 0:
        db.executescript("BEGIN IMMEDIATE;\n" + SCHEMA + "\nPRAGMA user_version=2; COMMIT;")
    elif version == 1:
        db.executescript("BEGIN IMMEDIATE;\n" + MIGRATION_2 + "\nPRAGMA user_version=2; COMMIT;")
    return db


@contextmanager
def atomic(db, read=False):
    db.execute("BEGIN" if read else "BEGIN IMMEDIATE")
    try:
        yield
        db.commit()
    except BaseException:
        db.rollback()
        raise


def first(db, sql, *args):
    return db.execute(sql, args).fetchone()


def pending_regions(db, realm):
    """Regions named by the next-generation config contract that is still pending takeover."""
    active = first(db, "SELECT generation FROM configs WHERE realm=? AND status='active'", realm)
    if active is None:
        return set()
    found = set()
    for row in db.execute("SELECT body FROM facts WHERE realm=? AND kind='config'", (realm,)):
        body = json.loads(row["body"])
        if body.get("generation") == active["generation"] + 1:
            found.update(body.get("regions", ()))
    return found


def window(db, realm, *regions):
    record = first(db, "SELECT * FROM windows WHERE id=?", label(realm))
    if record is None:
        raise LedgerError("unknown directory realm")
    allowed = json.loads(record["regions"])
    if regions:
        incoming = pending_regions(db, realm)
        for region in regions:
            if label(region) not in allowed and region not in incoming:
                raise LedgerError(f"unknown region {region}")
    return record


def state(db):
    tables = db.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name!='commands' ORDER BY name")
    return {name: sorted([dict(row) for row in db.execute(f'SELECT * FROM "{name}"')], key=packed)
            for (name,) in tables}
