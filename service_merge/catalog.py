import json
from collections import defaultdict

from . import advertisements, leases, replicas
from .store import LedgerError, credential_id, digest, first, label, labels, packed, tick, window

MAX_FOREIGN_HOPS = 3


def charter(db, event, realm, contract, publisher, consumer, agreed_consumer,
            mode, regions=None, regional_approvals=None):
    scope = window(db, realm)
    for person in (contract, publisher, consumer, agreed_consumer):
        label(person)
    if publisher == consumer or consumer != agreed_consumer:
        return {"status": "consumer_approval_missing"}
    if mode not in ("unified", "regional"):
        raise LedgerError("unknown publication contract")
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
    db.execute("INSERT INTO charters VALUES (?,?,?,?,?,?)", (contract, realm, publisher, consumer, mode, normalized))
    return {"status": "contract_approved", "contract": contract, "mode": mode}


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


def foreign_credentials(db, realm, observer):
    """Credential rows this observer's evidence set actually contains.

    Rows present elsewhere in the shared ledger are deliberately invisible:
    an observer cannot treat a global database fact as evidence it never got.
    """
    sets = {}
    for table, column in (("delegations", "delegation"), ("indorsements", "indorsement"),
                          ("guarantees", "guarantee")):
        knowledge = f"{table.removesuffix('s')}_knowledge"
        # Knowledge rows are keyed by the observer's realm; credential rows carry their own
        # issuer realm, so the join is on credential id and the observer filter alone.
        rows = db.execute(f"""SELECT c.* FROM {table} c
                           JOIN {knowledge} k ON k.{column}=c.id
                           WHERE k.realm=? AND k.region=?""", (realm, observer)).fetchall()
        sets[table] = {row["id"]: dict(row) for row in rows}
    return sets


def foreign_descriptors(db, realm, observer, credentials):
    descriptors = {}
    for delegation_id, delegation in credentials["delegations"].items():
        if delegation["revoked"] or delegation["realm"] != realm or delegation["relayed"]:
            continue
        descriptors[delegation["alias"]] = {
            "delegation": delegation_id,
            "target_realm": delegation["target_realm"],
            "target_alias": delegation["target_alias"],
            "scope": json.loads(delegation["scope"]),
            "not_before": delegation["not_before"],
            "not_after": delegation["not_after"],
        }
    return descriptors


def materialize(db, realm, observer, membership, contract):
    known = replicas.visible(db, realm, observer)
    services = defaultdict(dict)
    for key, fact in known.items():
        services[fact["service"]][key] = fact
    directory, records, indexed = {}, [], defaultdict(set)
    allowed = set(json.loads(contract["regions"]))
    for service in sorted(services):
        view = services[service]
        authority = leases.verdict(view, service, membership["moment"], membership["quorum"])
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
    credentials = foreign_credentials(db, realm, observer)
    foreign = foreign_descriptors(db, realm, observer, credentials)
    document = {"realm": realm, "observer": observer, "contract": contract["id"], "mode": contract["mode"],
                "services": directory, "records": records,
                "alias_conflicts": sorted(k for k, v in aliases.items() if len(v) > 1),
                "foreign_aliases": sorted(foreign)}
    return document, aliases, foreign


def reconcile(db, event, realm, observer, contract, consumer):
    membership = window(db, realm, observer)
    agreement = edition_contract(db, realm, contract, consumer)
    if agreement is None:
        return {"status": "consumer_mismatch"}
    document, aliases, foreign = materialize(db, realm, observer, membership, agreement)
    basis = digest(document)
    last = first(db, "SELECT revision,basis FROM editions WHERE realm=? AND observer=? AND charter=? ORDER BY revision DESC LIMIT 1",
                 realm, observer, contract)
    if last and last["basis"] == basis:
        return {"status": "unchanged", "revision": last["revision"], "view": document}
    revision = last["revision"] + 1 if last else 1
    db.execute("INSERT INTO editions VALUES (?,?,?,?,?,?)", (realm, observer, contract, revision, basis, packed(document)))
    db.executemany("INSERT INTO alias_index VALUES (?,?,?,?,?,?)",
                   ((realm, observer, contract, revision, alias, packed(candidates)) for alias, candidates in aliases.items()))
    db.executemany("INSERT INTO foreign_alias_index VALUES (?,?,?,?,?,?)",
                   ((realm, observer, contract, revision, alias, packed(descriptor))
                    for alias, descriptor in sorted(foreign.items())))
    return {"status": "reconciled", "revision": revision, "view": document}


def lookup(db, event, realm, observer, contract, consumer, alias, revision=None, follow="local",
           binding_mode="live"):
    window(db, realm, observer)
    agreement = edition_contract(db, realm, contract, consumer)
    if agreement is None:
        return {"status": "consumer_mismatch"}
    if not isinstance(alias, str):
        raise LedgerError("expected alias")
    if follow not in ("local", "foreign"):
        raise LedgerError("follow must be 'local' or 'foreign'")
    if binding_mode not in ("live", "fixed"):
        raise LedgerError("binding_mode must be 'live' or 'fixed'")
    if "@" in alias:
        alias, zone = alias.split("@", 1)
        label(zone)
        label(alias)
        qualified = f"{alias}@{zone}"
    else:
        label(alias)
        qualified = alias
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
                  realm, observer, contract, version, qualified)
    if found is not None and follow == "local":
        keys = json.loads(found["candidates"])
        if len(keys) > 1:
            return {"status": "alias_contested", "candidates": keys, "revision": version}
        return {"status": "alias_resolved", "canonical": keys[0], "revision": version}
    foreign = first(db, """SELECT descriptor FROM foreign_alias_index
                        WHERE realm=? AND observer=? AND charter=? AND revision=? AND alias=?""",
                    realm, observer, contract, version, alias)
    if foreign is None:
        # A delegation may have been revoked after the edition was published, or never existed.
        return {"status": "alias_missing", "revision": version}
    # The edition only preserves the delegation descriptor that was visible at publication time.
    # Every call re-walks the current evidence set; a past success is never present authorization.
    descriptor = json.loads(foreign["descriptor"])
    result = resolve_foreign(db, realm, observer, consumer, alias, descriptor, binding_mode)
    result["revision"] = version
    return result


def approve_binding(db, event, realm, observer, consumer, alias, mode, guarantee=None):
    """A consumer approves one of the two legitimate cross-realm contracts.

    live  = follow the currently provable target on every lookup;
    fixed = pin the target under the target owner's bounded guarantee.
    """
    window(db, realm, observer)
    label(consumer)
    label(alias)
    if mode not in ("live", "fixed"):
        raise LedgerError("unknown foreign binding mode")
    delegation = first(db, "SELECT id FROM delegations WHERE realm=? AND alias=? AND revoked=0", realm, alias)
    if delegation is None:
        return {"status": "delegation_unknown"}
    delegation_id = delegation["id"]
    guarantee_id = None
    if mode == "fixed":
        if guarantee is None:
            return {"status": "fixed_binding_requires_guarantee"}
        try:
            credential_id(guarantee)
        except LedgerError:
            return {"status": "guarantee_evidence_missing"}
        row = first(db, """SELECT g.* FROM guarantees g
                        JOIN guarantee_knowledge k ON k.guarantee=g.id
                        WHERE g.id=? AND k.realm=? AND k.region=? AND g.relayed=1""",
                     guarantee, realm, observer)
        if row is None:
            return {"status": "guarantee_evidence_missing"}
        if row["source_realm"] != realm or row["source_alias"] != alias or row["revoked"]:
            return {"status": "guarantee_not_acceptable"}
        guarantee_id = guarantee
    db.execute("INSERT OR REPLACE INTO foreign_bindings VALUES (?,?,?,?,?)",
               (realm, consumer, delegation_id, mode, guarantee_id))
    return {"status": "binding_approved", "alias": alias, "mode": mode, "delegation": delegation_id,
            "guarantee": guarantee_id}


def unprovable(reason, **detail):
    return {"status": "unprovable", "reason": reason, **detail}


def _reverse_text(value):
    # Sort key that orders greater text first when used with min().
    return tuple(-ord(ch) for ch in value)


def resolve_foreign(db, realm, observer, consumer, alias, descriptor, binding_mode="live"):
    binding = first(db, """SELECT * FROM foreign_bindings
                        WHERE realm=? AND consumer=? AND delegation=? AND mode=?""",
                    realm, label(consumer), descriptor["delegation"], binding_mode)
    if binding is None:
        return unprovable("consumer_binding_missing")
    credentials = foreign_credentials(db, realm, observer)
    moment = window(db, realm)["moment"]
    start = credentials["delegations"].get(descriptor["delegation"])
    if start is None:
        return unprovable("delegation_evidence_missing")
    if start["revoked"]:
        return unprovable("delegation_revoked")

    if binding["mode"] == "fixed":
        guarantee_row = credentials["guarantees"].get(binding["guarantee"])
        if guarantee_row is None:
            return unprovable("guarantee_evidence_missing")
        if guarantee_row["revoked"]:
            return unprovable("guarantee_revoked")
        if not (guarantee_row["not_before"] <= moment < guarantee_row["not_after"]):
            return unprovable("guarantee_expired")
        canonical = (f"{guarantee_row['target_realm']}/{guarantee_row['target_service']}/"
                     f"{guarantee_row['target_slot']}")
        return {"status": "foreign_alias_resolved", "binding": "fixed", "canonical": canonical,
                "hops": 0, "target_realm": guarantee_row["target_realm"],
                "freshness": "pinned_for_guarantee_window"}

    return resolve_live_chain(db, realm, observer, credentials, start, moment)


def resolve_live_chain(db, realm, observer, credentials, start, moment):
    visited, hops, delegation = set(), 0, start
    current_scope = None
    current_window = None
    while True:
        node = (delegation["realm"], delegation["alias"])
        if node in visited:
            return unprovable("delegation_cycle", path=sorted(visited))
        visited.add(node)
        hops += 1
        if hops > MAX_FOREIGN_HOPS:
            return unprovable("delegation_depth_exceeded", limit=MAX_FOREIGN_HOPS)
        if delegation["revoked"]:
            return unprovable("delegation_revoked", at_hop=hops)
        scope = json.loads(delegation["scope"])
        if not (delegation["not_before"] <= moment < delegation["not_after"]):
            return unprovable("delegation_expired", at_hop=hops)
        if current_scope is not None:
            if not advertisements.scope_strictly_narrows(scope, current_scope):
                return unprovable("scope_not_narrowed", at_hop=hops)
            if not advertisements.window_strictly_narrows(delegation["not_before"], delegation["not_after"],
                                                           *current_window):
                return unprovable("window_not_narrowed", at_hop=hops)

        target_realm, target_alias = delegation["target_realm"], delegation["target_alias"]
        # Only indorsements this observer actually holds are admissible; a newer native row
        # that never reached the observer's evidence set must not be treated as known.
        candidates = []
        for credential in credentials["indorsements"].values():
            if (credential["realm"] == target_realm
                    and credential["source_realm"] == delegation["realm"]
                    and credential["source_alias"] == delegation["alias"]):
                candidates.append(credential)
        if not candidates:
            return unprovable("target_indorsement_evidence_missing", at_hop=hops,
                              target_realm=target_realm)
        live_candidates = [c for c in candidates if not c["revoked"]]
        if not live_candidates:
            return unprovable("target_indorsement_revoked", at_hop=hops)
        # Prefer a native row (the target realm's current state) over a relayed copy;
        # within the same kind take the lexicographically greatest (newest receipt) id.
        indorsement = min(live_candidates, key=lambda c: (c["relayed"], _reverse_text(c["id"])))
        if not (indorsement["not_before"] <= moment < indorsement["not_after"]):
            return unprovable("target_indorsement_expired", at_hop=hops)
        granted = json.loads(indorsement["scope"])
        if not advertisements.scope_within(scope, granted):
            return unprovable("scope_outside_indorsement", at_hop=hops)
        if not (indorsement["not_before"] <= delegation["not_before"]
                and delegation["not_after"] <= indorsement["not_after"]):
            return unprovable("delegation_window_outside_indorsement", at_hop=hops)

        # The next hop is only real for this observer if its delegation evidence is held.
        chain_candidates = [
            credential for credential in credentials["delegations"].values()
            if credential["realm"] == target_realm and credential["alias"] == target_alias
            and not credential["revoked"]
        ]
        if not chain_candidates:
            # Terminal: the target realm's indorsement binds its own canonical service identity.
            canonical = f"{target_realm}/{indorsement['service']}/{indorsement['slot']}"
            return {"status": "foreign_alias_resolved", "binding": "live", "canonical": canonical,
                    "hops": hops, "target_realm": target_realm, "freshness": "current_target"}
        next_delegation = min(chain_candidates,
                              key=lambda c: (c["relayed"], _reverse_text(c["id"])))
        current_scope, current_window = scope, (delegation["not_before"], delegation["not_after"])
        delegation = next_delegation
