import json
from collections import defaultdict

from . import advertisements, clocks, leases, replicas
from .store import LedgerError, digest, first, label, labels, packed, tick, window


def charter(db, event, realm, contract, publisher, consumer, agreed_consumer,
            mode, regions=None, regional_approvals=None, evidence="independent"):
    scope = window(db, realm)
    for person in (contract, publisher, consumer, agreed_consumer):
        label(person)
    if publisher == consumer or consumer != agreed_consumer:
        return {"status": "consumer_approval_missing"}
    if mode not in ("unified", "regional"):
        raise LedgerError("unknown publication contract")
    if evidence not in clocks.CONTRACTS:
        raise LedgerError("unknown evidence contract")
    spans = sorted(labels([] if regions is None else regions, 9))
    approvals = sorted(labels([] if regional_approvals is None else regional_approvals, 9))
    if mode == "regional":
        window(db, realm, *spans)
        if not spans or approvals != spans:
            return {"status": "regional_approval_missing"}
    elif spans or approvals:
        raise LedgerError("unified contract has full realm scope")
    if first(db, "SELECT 1 FROM charters WHERE id=?", contract):
        return {"status": "contract_immutable"}
    normalized = packed(spans) if mode == "regional" else scope["regions"]
    db.execute("INSERT INTO charters VALUES (?,?,?,?,?,?,?)",
               (contract, realm, publisher, consumer, mode, normalized, evidence))
    return {"status": "contract_approved", "contract": contract, "mode": mode, "evidence": evidence}


def edition_contract(db, realm, contract, consumer):
    row = first(db, "SELECT * FROM charters WHERE realm=? AND id=?", realm, label(contract))
    if row is None:
        raise LedgerError("unknown directory publication contract")
    return row if row["consumer"] == label(consumer) else None


def merge_slot(realm, service, slot, resolution, mode, allowed):
    if resolution["status"] != "live":
        return ([], {k: v for k, v in resolution.items() if k != "candidates"})
    groups = defaultdict(list)
    for candidate in resolution["candidates"]:
        region = candidate["region"]
        if mode == "unified" or region in allowed:
            groups[None if mode == "unified" else region].append(candidate)
    records, collisions = [], {}
    for region, candidates in sorted(groups.items(), key=lambda item: item[0] or ""):
        key = f"{realm}/{service}/{slot}" + (f"@{region}" if region else "")
        signatures = {packed(c["payload"]) for c in candidates}
        if len(signatures) != 1:
            collisions[key] = sorted(c["id"] for c in candidates)
            continue
        payload = candidates[0]["payload"]
        records.append({"canonical": key, "service": service, "slot": slot, "region": region,
                        "source_regions": sorted({c["region"] for c in candidates}),
                        "sources": sorted(c["id"] for c in candidates), **payload})
    reason = ({"status": "split", "conflicts": collisions} if collisions else
              {"status": "published" if records else "outside_contract"})
    return (records, reason)


def _proof_scope(authority):
    """Extract the durable proof scope carried by an owned/expired verdict.

    The saved edition keeps the intervals that were legal at publication time,
    so a later clock advance or calibration expiry cannot rewrite history into
    looking currently valid — nor can an old edition pretend to be current.
    """
    proof = authority.get("proof")
    if not proof:
        return None
    return {
        "policy": proof.get("policy"),
        "observer": proof.get("observer"),
        "issuer": proof.get("issuer"),
        "state": proof.get("state"),
        "observer_true_interval": proof.get("observer_true_interval"),
        "validity_true_window": proof.get("validity_true_window"),
        "issuer_reading_interval": proof.get("issuer_reading_interval"),
        "lease_window": proof.get("lease_window"),
        "offset_bounds": proof.get("offset_bounds"),
        "evidence": proof.get("evidence"),
    }


def materialize(db, realm, observer, membership, contract):
    known = replicas.visible(db, realm, observer)
    services = defaultdict(dict)
    for key, fact in known.items():
        services[fact["service"]][key] = fact
    # Pre-clock-domain contracts ("legacy") take the conservative independent
    # route once a domain exists; without a domain there is no prover anyway.
    policy = "independent" if contract["evidence"] == "legacy" else contract["evidence"]
    prover = leases.clock_prover(db, realm, observer, contract["evidence"])
    directory, records, indexed = {}, [], defaultdict(set)
    allowed = set(json.loads(contract["regions"]))
    for service in sorted(services):
        view = services[service]
        authority = leases.verdict(view, service, membership["moment"], membership["quorum"], prover)
        if prover is not None and authority.get("proof") is not None:
            authority = {**authority, "proof_scope": _proof_scope(authority)}
        slots = sorted({f["body"]["slot"] for f in view.values() if f["kind"] in ("ad", "tomb")})
        decisions = {}
        for slot in slots:
            result = advertisements.resolve_slot(view, slot, authority, membership["quorum"])
            published, decisions[slot] = merge_slot(realm, service, slot, result, contract["mode"],
                                                     allowed)
            for item in published:
                records.append(item)
                for alias in item["aliases"]:
                    qualified = f"{alias}@{item['region']}" if item["region"] else alias
                    indexed[qualified].add(item["canonical"])
        directory[service] = {"authority": authority, "slots": decisions}
    aliases = {key: sorted(values) for key, values in sorted(indexed.items())}
    return {"realm": realm, "observer": observer, "contract": contract["id"], "mode": contract["mode"],
            "evidence_contract": policy, "services": directory, "records": records,
            "alias_conflicts": sorted(k for k, v in aliases.items() if len(v) > 1)}, aliases


def reconcile(db, event, realm, observer, contract, consumer):
    membership = window(db, realm, observer)
    agreement = edition_contract(db, realm, contract, consumer)
    if agreement is None:
        return {"status": "consumer_mismatch"}
    document, aliases = materialize(db, realm, observer, membership, agreement)
    basis = digest(document)
    last = first(db, "SELECT revision,basis FROM editions WHERE realm=? AND observer=? AND charter=? ORDER BY revision DESC LIMIT 1",
                 realm, observer, contract)
    if last and last["basis"] == basis:
        return {"status": "unchanged", "revision": last["revision"], "view": document}
    revision = last["revision"] + 1 if last else 1
    db.execute("INSERT INTO editions VALUES (?,?,?,?,?,?)", (realm, observer, contract, revision, basis, packed(document)))
    db.executemany("INSERT INTO alias_index VALUES (?,?,?,?,?,?)",
                   ((realm, observer, contract, revision, alias, packed(candidates)) for alias, candidates in aliases.items()))
    return {"status": "reconciled", "revision": revision, "view": document}


def lookup(db, event, realm, observer, contract, consumer, alias, revision=None):
    window(db, realm, observer)
    agreement = edition_contract(db, realm, contract, consumer)
    if agreement is None:
        return {"status": "consumer_mismatch"}
    if not isinstance(alias, str):
        raise LedgerError("expected alias")
    if "@" in alias:
        alias, zone = alias.split("@", 1)
        label(zone)
        label(alias)
        alias = f"{alias}@{zone}"
    else:
        label(alias)
    arguments = (realm, observer, contract)
    query = "SELECT revision FROM editions WHERE realm=? AND observer=? AND charter=?"
    if revision is not None:
        arguments += (tick(revision, 1),)
        query += " AND revision=?"
    edition = first(db, query + " ORDER BY revision DESC LIMIT 1", *arguments)
    if edition is None:
        return {"status": "edition_missing"}
    version = edition["revision"]
    found = first(db, """SELECT candidates FROM alias_index
                     WHERE realm=? AND observer=? AND charter=? AND revision=? AND alias=?""",
                  realm, observer, contract, version, alias)
    if found is None:
        return {"status": "alias_missing", "revision": version}
    keys = json.loads(found["candidates"])
    if len(keys) > 1:
        return {"status": "alias_contested", "candidates": keys, "revision": version}
    return {"status": "alias_resolved", "canonical": keys[0], "revision": version}
