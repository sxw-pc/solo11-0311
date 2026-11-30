import json

from .store import LedgerError, first, label, labels, packed, tick, window


def add_fact(db, event, realm, origin, kind, service, body):
    ordinal = first(db, "SELECT COALESCE(MAX(ordinal),0)+1 FROM facts WHERE realm=? AND origin=?",
                    realm, origin)[0]
    db.execute("INSERT INTO facts VALUES (?,?,?,?,?,?,?)",
               (event, realm, origin, ordinal, kind, service, packed(body)))
    db.execute("INSERT INTO knowledge VALUES (?,?,?)", (realm, origin, event))
    return {"fact": event, "dot": [origin, ordinal]}


def materialize(row):
    fact = dict(row)
    fact["body"] = json.loads(fact["body"])
    return fact


def visible(db, realm, region, service=None):
    statement = "SELECT f.* FROM knowledge k JOIN facts f ON f.id=k.fact WHERE k.realm=? AND k.region=?"
    args = (realm, region)
    if service is not None:
        statement += " AND f.service=?"
        args += (service,)
    return {row["id"]: materialize(row) for row in db.execute(statement + " ORDER BY f.id", args)}


def dependencies(fact):
    kind, body = fact["kind"], fact["body"]
    match kind:
        case "vote":
            return [body["lease"]]
        case "ad":
            return [body["lease"], *body["parents"], *body["proofs"]]
        case "tomb":
            return [body["lease"], *body["targets"]]
        case "witness":
            return [body["tomb"]]
        case _:
            return []


def missing_ancestor(view, roots):
    pending, visited, missing = list(roots), set(), set()
    while pending:
        key = pending.pop()
        if key in visited:
            continue
        visited.add(key)
        if key not in view:
            missing.add(key)
        else:
            pending.extend(dependencies(view[key]))
    return sorted(missing)


def replicate(db, event, realm, source, destination, facts=None, limit=128):
    window(db, realm, source, destination)
    if source == destination:
        raise LedgerError("exchange requires distinct replicas")
    tick(limit, 1, 128)
    origin_view = visible(db, realm, source)
    replica_view = visible(db, realm, destination)
    if facts is None:
        absent = [f for f in origin_view.values() if f["id"] not in replica_view]
        selected = [f["id"] for f in sorted(absent, key=lambda f: (f["origin"], f["ordinal"]))[:limit]]
    else:
        selected = labels(facts, limit)
    missing = sorted(set(selected) - origin_view.keys())
    if missing:
        return {"status": "source_does_not_know", "missing": missing}
    imported = [f for f in selected if f not in replica_view]
    db.executemany("INSERT INTO knowledge VALUES (?,?,?)", ((realm, destination, f) for f in imported))
    replica_view.update((f, origin_view[f]) for f in imported)
    gaps = missing_ancestor(replica_view, replica_view)
    shared = share_foreign_credentials(db, realm, source, destination)
    db.execute("INSERT INTO exchange_receipts VALUES (?,?,?,?,?,?)",
               (event, realm, source, destination, packed(imported), packed(gaps)))
    return {"status": "exchanged", "imported": imported, "causal_gaps": gaps, "shared": shared}


def share_foreign_credentials(db, realm, source, destination):
    """Propagate cross-realm credential evidence between same-realm replicas."""
    shared = {"delegations": [], "indorsements": [], "guarantees": []}
    for table, column in (("delegations", "delegation"), ("indorsements", "indorsement"),
                          ("guarantees", "guarantee")):
        knowledge = f"{table.removesuffix('s')}_knowledge"
        rows = db.execute(f"""SELECT c.id FROM {table} c
                           JOIN {knowledge} k ON k.{column}=c.id
                           WHERE k.realm=? AND k.region=?""", (realm, source)).fetchall()
        for (row_id,) in rows:
            cursor = db.execute(f"INSERT OR IGNORE INTO {knowledge} VALUES (?,?,?,?)",
                                (realm, destination, row_id, f"share:{source}"))
            if cursor.rowcount:
                shared[table].append(row_id)
    return shared


def frontier(db, event, realm, observer):
    window(db, realm, observer)
    view = visible(db, realm, observer)
    channels = {}
    for fact in view.values():
        channels.setdefault(fact["origin"], set()).add(fact["ordinal"])
    brief = {}
    for region, received in sorted(channels.items()):
        high = 0
        while (high + 1) in received:
            high += 1
        brief[region] = {"prefix": high, "beyond": sorted(value for value in received if value > high)}
    return {"status": "frontier", "region": observer, "channels": brief,
            "causal_gaps": missing_ancestor(view, view)}
