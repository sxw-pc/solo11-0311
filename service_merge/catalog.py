import json
from collections import defaultdict

from . import advertisements, leases, replicas
from .store import LedgerError, digest, first, label, labels, packed, tick, window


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


def materialize(db, realm, observer, membership, contract):
    known = replicas.visible(db, realm, observer)
    services = defaultdict(dict)
    plans = {}
    for key, fact in known.items():
        services[fact["service"]][key] = fact
        if fact["kind"] == "merge-plan":
            plans[fact["id"]] = fact
    adoptions = {f["body"]["plan"]: f["body"] for f in known.values() if f["kind"] == "merge-adopt"}
    merge_slots_by_target = defaultdict(set)
    for fact in known.values():
        if fact["kind"] == "merge-ad":
            merge_slots_by_target[fact["service"]].add(fact["body"]["slot"])
    directory, records, indexed = {}, [], defaultdict(set)
    allowed = set(json.loads(contract["regions"]))
    coalesced = {}  # target -> plan body, source -> target
    for plan in plans.values():
        body = plan["body"]
        coalesced[body["target"]] = body
        for source in body["sources"]:
            coalesced[source] = body
    all_services = sorted(set(services) | set(merge_slots_by_target))
    for service in all_services:
        view = services.get(service, {})
        authority = leases.verdict(view, service, membership["moment"], membership["quorum"])
        slots = sorted({f["body"]["slot"] for f in view.values() if f["kind"] in ("ad", "tomb")})
        decisions = {}
        merged_sources = [p for p in plans.values() if service in p["body"]["sources"]]
        if service in coalesced and any(p["body"]["target"] != service for p in merged_sources):
            # A retired source identity keeps its history; its live catalog is
            # never re-projected through the coalesced target's identity.
            directory[service] = {"authority": authority, "slots": decisions,
                                  "coalesced": coalesced[service]["target"],
                                  "mode": coalesced[service]["mode"], "records_kept": True}
            continue
        for slot in slots:
            result = advertisements.resolve_slot(view, slot, authority, membership["quorum"])
            published, decisions[slot] = merge_slot(realm, service, slot, result, contract["mode"],
                                                     allowed)
            for item in published:
                records.append(item)
                for alias in item["aliases"]:
                    qualified = f"{alias}@{item['region']}" if item["region"] else alias
                    indexed[qualified].add(item["canonical"])
        for slot in sorted(merge_slots_by_target.get(service, ())):
            # Coalescence resolution must see every source's facts, not just the
            # target service's slice, so pass the observer's full knowledge.
            result = advertisements.resolve_coalesced_slot(known, service, slot, authority,
                                                            membership["quorum"])
            decisions[f"coalesced:{slot}"] = {k: v for k, v in result.items() if k != "candidates"}
            if result["status"] == "live":
                for candidate in result["candidates"]:
                    payload = candidate["payload"]
                    key = f"{realm}/{service}/{slot}"
                    records.append({"canonical": key, "service": service, "slot": slot, "region": None,
                                    "plan": candidate["plan"], "source_services": candidate["sources"],
                                    "sources": candidate["provenance"], **payload})
                    for alias in payload["aliases"]:
                        indexed[alias].add(key)
        entry = {"authority": authority, "slots": decisions}
        if service in coalesced:
            entry["coalesced"] = coalesced[service]
            entry["adoptions"] = sorted(plan_id for plan_id, adoption in adoptions.items()
                                        if adoption.get("target") == service)
        directory[service] = entry
    # Any coalesced publication for a canonical key supersedes the ordinary
    # source records sharing that key -- including when the coalesced slot is
    # currently quarantined, in which case nothing at all is published under
    # the key rather than silently falling back to a pre-coalescence record.
    coalesced_keys = {f"{realm}/{f['service']}/{f['body']['slot']}"
                      for f in known.values() if f["kind"] == "merge-ad"}
    if coalesced_keys:
        records = [item for item in records
                   if "plan" in item or item["canonical"] not in coalesced_keys]
        # Drop aliases whose only candidate was suppressed (e.g. a quarantined
        # coalesced slot), so current lookups cannot resolve an unpublished key.
        live_keys = {item["canonical"] for item in records}
        indexed = {alias: sorted(key for key in keys if key in live_keys)
                   for alias, keys in indexed.items()}
        indexed = {alias: keys for alias, keys in indexed.items() if keys}
    aliases = {key: sorted(values) for key, values in sorted(indexed.items())}
    return {"realm": realm, "observer": observer, "contract": contract["id"], "mode": contract["mode"],
            "services": directory, "records": records, "alias_conflicts": sorted(k for k, v in aliases.items() if len(v) > 1),
            "coalescence": {plan["id"]: {k: plan["body"][k] for k in ("sources", "target", "mode", "consumers")}
                            for plan in sorted(plans.values(), key=lambda p: p["id"])}}, aliases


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


def _known_plan(db, realm, plan):
    row = first(db, "SELECT body FROM facts WHERE realm=? AND id=? AND kind='merge-plan'", realm, label(plan))
    return None if row is None else json.loads(row["body"])


def adopt(db, event, realm, region, plan, consumer, contract):
    window(db, realm, region)
    planned = _known_plan(db, realm, plan)
    if planned is None:
        return {"status": "plan_unseen"}
    if consumer not in planned["consumers"]:
        return {"status": "consumer_not_affected", "consumer": consumer}
    agreement = edition_contract(db, realm, contract, consumer)
    if agreement is None:
        return {"status": "consumer_contract_missing"}
    known = replicas.visible(db, realm, region)
    if not any(f["kind"] == "merge-consumer-approval" and f["body"]["plan"] == plan
               and f["body"]["consumer"] == consumer for f in known.values()):
        return {"status": "consumer_approval_missing"}
    if first(db, "SELECT 1 FROM facts WHERE id=? AND kind='merge-adopt'", event):
        return {"status": "adoption_immutable"}
    body = {"plan": plan, "consumer": consumer, "contract": contract, "target": planned["target"]}
    return {"status": "identity_adopted",
            **replicas.add_fact(db, event, realm, region, "merge-adopt", planned["target"], body)}


def route(db, event, realm, observer, contract, consumer, identity, slot, alias, revision=None):
    """Honour a pre-coalescence calling contract without silent redirection.

    Historical queries on an old identity always return the original service.
    Live calls follow the plan mode: an ``assume`` target keeps serving a
    consumer that already approved the coalesced content, while a ``new`` target
    requires that consumer's explicit identity adoption first.
    """
    window(db, realm, observer)
    label(identity)
    label(slot)
    if not isinstance(alias, str):
        raise LedgerError("expected alias")
    label(alias)
    agreement = edition_contract(db, realm, contract, consumer)
    if agreement is None:
        return {"status": "consumer_mismatch"}
    if revision is not None:
        historical = lookup(db, event, realm, observer, contract, consumer, alias, tick(revision, 1))
        historical["routed_identity"] = identity
        return historical
    known = replicas.visible(db, realm, observer)
    plan_rows = [f for f in known.values() if f["kind"] == "merge-plan"
                 and (identity == f["body"]["target"] or identity in f["body"]["sources"])]
    if not plan_rows:
        return lookup(db, event, realm, observer, contract, consumer, alias)
    planned = plan_rows[0]["body"]
    approved = any(f["kind"] == "merge-consumer-approval" and f["body"]["plan"] == plan_rows[0]["id"]
                   and f["body"]["consumer"] == consumer for f in known.values())
    if not approved:
        return {"status": "consumer_approval_missing", "plan": plan_rows[0]["id"]}
    if identity != planned["target"]:
        if planned["mode"] == "new":
            return {"status": "identity_retired", "identity": identity, "target": planned["target"],
                    "adoption_required": True}
        return {"status": "identity_retired", "identity": identity, "target": planned["target"],
                "continuity": "assume"}
    if planned["mode"] == "new" and not any(f["kind"] == "merge-adopt" and f["body"]["plan"] == plan_rows[0]["id"]
                                            and f["body"]["consumer"] == consumer for f in known.values()):
        return {"status": "identity_adoption_required", "target": planned["target"]}
    result = lookup(db, event, realm, observer, contract, consumer, alias)
    result["routed_identity"] = planned["target"]
    result["plan"] = plan_rows[0]["id"]
    return result
