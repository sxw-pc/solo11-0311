import inspect
import json
import tempfile
from contextlib import closing
from pathlib import Path

from . import advertisements, catalog, leases, replicas
from .store import LedgerError, atomic, first, label, open_ledger, packed, state


LANES = {
    "leases": {"realm": leases.create_realm, "advance": leases.advance, "propose": leases.propose,
               "vote": leases.vote, "check": leases.check},
    "regional": {"announce": advertisements.advertisement, "withdraw": advertisements.withdraw,
                 "witness": advertisements.witness, "inspect": advertisements.inspect,
                 "exchange": replicas.replicate, "frontier": replicas.frontier},
    "catalog": {"charter": catalog.charter, "reconcile": catalog.reconcile, "lookup": catalog.lookup,
                "route": catalog.route, "adopt": catalog.adopt},
    "coalesce": {"plan": leases.merge_plan, "owner": leases.owner_approval,
                 "consumer": leases.consumer_approval, "grant": leases.grant,
                 "attest": advertisements.attest, "publish": advertisements.merge_advertisement},
}


def decode(raw):
    def parse(pairs):
        obj = {}
        for key, value in pairs:
            if key in obj:
                raise LedgerError(f"duplicate JSON member {key}")
            obj[key] = value
        return obj

    def constant(value):
        raise LedgerError(f"invalid JSON constant {value}")

    return json.loads(raw, object_pairs_hook=parse, parse_constant=constant)


def ingest(db, raw):
    line = decode(raw)
    if not isinstance(line, dict) or set(line) != {"receipt", "lane", "verb", "data"}:
        raise LedgerError("expected receipt, lane, verb and data")
    event = label(line["receipt"])
    handler = LANES.get(label(line["lane"]), {}).get(label(line["verb"]))
    if handler is None or not isinstance(line["data"], dict):
        raise LedgerError("unknown verb or invalid data")
    try:
        call = inspect.signature(handler).bind(db, event, **line["data"])
    except TypeError as error:
        raise LedgerError(str(error)) from error
    with atomic(db):
        prior = first(db, "SELECT raw,result FROM commands WHERE id=?", event)
        if prior:
            if packed(decode(prior["raw"])) != packed(line):
                raise LedgerError("receipt ID already belongs to a different command")
            return json.loads(prior["result"])
        result = handler(*call.args, **call.kwargs)
        db.execute("INSERT INTO commands(id,raw,result) VALUES (?,?,?)", (event, raw, packed(result)))
    return result


def load(db, path):
    with Path(path).open(encoding="utf-8") as handle:
        return [ingest(db, row.rstrip("\n")) for row in handle if row.strip()]


def audit(db):
    with atomic(db, read=True):
        commands = db.execute("SELECT position,raw,result FROM commands ORDER BY position").fetchall()
        expected = state(db)
    with tempfile.TemporaryDirectory(prefix="merge-proof-") as directory:
        with closing(open_ledger(Path(directory) / "blank.sqlite")) as rebuilt:
            for position, raw, result in commands:
                if packed(ingest(rebuilt, raw)) != result:
                    return {"verified": False, "first_divergent_command": position}
            actual = state(rebuilt)
    mismatches = sorted(k for k in actual.keys() | expected.keys() if actual.get(k) != expected.get(k))
    return {"verified": not mismatches, "events": len(commands), "mismatches": mismatches,
            "editions": len(actual["editions"]), "facts": len(actual["facts"])}
