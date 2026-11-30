import json
from collections import defaultdict

from . import leases, replicas
from .store import LedgerError, first, label, labels, packed, tick, window


def slot_facts(view, slot, kind):
    return {key: fact for key, fact in view.items() if fact["kind"] == kind and fact["body"]["slot"] == slot}


def ancestry(view, roots):
    found, todo = set(), list(roots)
    while todo:
        key = todo.pop()
        if key in found or key not in view:
            continue
        found.add(key)
        todo.extend(replicas.dependencies(view[key]))
    return found


def heads(view, items):
    dependencies = [ref for item in items.values() for ref in replicas.dependencies(item)]
    superseded = ancestry(view, dependencies) & items.keys()
    return {key: items[key] for key in sorted(items.keys() - superseded)}


def witnesses(view, tombs):
    found = defaultdict(dict)
    for key, fact in view.items():
        if fact["kind"] == "witness" and fact["body"]["tomb"] in tombs:
            found[fact["body"]["tomb"]][fact["origin"]] = key
    return {tomb: found[tomb] for tomb in sorted(tombs)}


def prepare(db, realm, region, service, lease, owner, slot):
    charter = window(db, realm, region)
    label(slot)
    view = replicas.visible(db, realm, region, label(service))
    return charter, view, leases.authorizes(view, charter, service, lease, owner)


def coverage(view, slot):
    tombs = slot_facts(view, slot, "tomb")
    ads = slot_facts(view, slot, "ad")
    gaps = replicas.missing_ancestor(view, list(tombs) + list(ads))
    return tombs, ads, gaps


def advertisement(db, event, realm, region, service, slot, lease, owner, address, aliases, weight,
                  parents=None, restore=None):
    old = labels([] if parents is None else parents)
    payload = {"address": label(address), "aliases": sorted(labels(aliases, 16)), "weight": tick(weight, 1, 100)}
    charter, view, granted = prepare(db, realm, region, service, lease, owner, slot)
    if not granted:
        return {"status": "lease_not_authorized"}
    tombs, ads, gaps = coverage(view, slot)
    if gaps:
        return {"status": "causal_gap", "missing": gaps}
    if set(old) - ads.keys():
        return {"status": "unknown_parent"}
    frontier = heads(view, tombs)
    inherited = set().union(*(set(ads[parent]["body"]["fences"]) for parent in old))
    proofs = []
    if restore is None:
        if frontier.keys() - inherited:
            return {"status": "reinstatement_required", "tombstones": sorted(frontier)}
    else:
        restored = set(labels(restore))
        if not restored or restored != frontier.keys():
            return {"status": "wrong_tombstone_frontier", "expected": sorted(frontier)}
        current_ads = {key: ad for key, ad in ads.items() if ad["body"]["lease"] == lease}
        acknowledged = ancestry(view, old)
        targeted = ancestry(view, [target for fact in frontier.values() for target in fact["body"]["targets"]])
        competing = sorted(heads(view, current_ads).keys() - acknowledged - targeted)
        if any(frontier.keys() - set(ads[key]["body"]["fences"]) for key in competing):
            return {"status": "unresolved_withdrawal_conflict", "uncovered": competing}
        signed = witnesses(view, frontier)
        short = sorted(tomb for tomb, signers in signed.items() if len(signers) < charter["quorum"])
        if short:
            return {"status": "retirement_unconfirmed", "tombstones": short}
        for tomb in signed:
            proofs.extend(signed[tomb][region] for region in sorted(signed[tomb])[:charter["quorum"]])
        inherited.update(ancestry(view, restored) & tombs.keys())
    body = {"slot": slot, "lease": lease, "parents": sorted(old), "payload": payload,
            "fences": sorted(inherited), "proofs": sorted(proofs)}
    result = "reinstated" if restore is not None else "advertised"
    return {"status": result, **replicas.add_fact(db, event, realm, region, "ad", service, body)}


def withdraw(db, event, realm, region, service, slot, lease, owner, targets):
    selected = labels(targets)
    if not selected:
        raise LedgerError("withdrawal must name at least one advertisement")
    _, view, granted = prepare(db, realm, region, service, lease, owner, slot)
    if not granted:
        return {"status": "lease_not_authorized"}
    _, ads, gaps = coverage(view, slot)
    if gaps:
        return {"status": "causal_gap", "missing": gaps}
    if set(selected) - ads.keys():
        return {"status": "unknown_withdrawal_target"}
    body = {"slot": slot, "lease": lease, "targets": sorted(selected)}
    return {"status": "withdrawal_recorded", **replicas.add_fact(db, event, realm, region, "tomb", service, body)}


def witness(db, event, realm, region, tomb):
    window(db, realm, region)
    label(tomb)
    view = replicas.visible(db, realm, region)
    current = view.get(tomb)
    if not current or current["kind"] != "tomb":
        return {"status": "withdrawal_unseen"}
    gaps = replicas.missing_ancestor(view, [tomb])
    if gaps:
        return {"status": "causal_gap", "missing": gaps}
    if region in witnesses(view, [tomb])[tomb]:
        return {"status": "duplicate_witness"}
    return {"status": "withdrawal_witnessed",
            **replicas.add_fact(db, event, realm, region, "witness", current["service"], {"tomb": tomb})}


def inspect(db, event, realm, observer, service, slot):
    charter = window(db, realm, observer)
    view = replicas.visible(db, realm, observer, label(service))
    return resolve_slot(view, label(slot), leases.verdict(view, service, charter["moment"], charter["quorum"]),
                        charter["quorum"])


def resolve_slot(view, slot, authority, quorum):
    tombs, ads, gaps = coverage(view, slot)
    if gaps:
        return {"status": "causal_gap", "missing": gaps, "candidates": []}
    frontier = heads(view, tombs)
    signed = witnesses(view, frontier)
    common = {"tombstones": {tomb: sorted(signers) for tomb, signers in signed.items()}, "candidates": []}
    if authority["status"] != "owned":
        return {**common, "status": "ownership_blocked"}
    relevant = {key: ad for key, ad in ads.items() if ad["body"]["lease"] == authority["lease"]}
    superior = heads(view, relevant)
    covered_ad_ids = {tomb: ancestry(view, f["body"]["targets"]) & ads.keys() for tomb, f in frontier.items()}
    ready, disputed = [], []
    for key, ad in superior.items():
        pending = frontier.keys() - set(ad["body"]["fences"])
        if not pending:
            ready.append({"id": key, "region": ad["origin"], "payload": ad["body"]["payload"]})
        elif not any(key in covered_ad_ids[tomb] for tomb in pending):
            disputed.append(key)
    if disputed:
        return {**common, "status": "withdrawal_conflict", "uncovered": sorted(disputed)}
    if ready:
        return {**common, "status": "live", "candidates": ready}
    if frontier:
        finished = all(len(signers) >= quorum for signers in signed.values())
        return {**common, "status": "retired" if finished else "withdrawal_unconfirmed"}
    return {**common, "status": "unadvertised"}


# ---------------------------------------------------------------------------
# Cross-realm alias delegation: bilateral, evidence-bound, never on the wire.
# Every credential lives in the realm whose authorities issue it; a relay only
# synthesizes an evidence copy into the consuming realm's local knowledge set.
# ---------------------------------------------------------------------------

def scope_within(inner, outer):
    """True when every label in *inner* is covered by *outer*.

    An empty scope is the unbounded grant (the credential itself still bounds it
    by time and identity); the literal label ``all`` in an outer scope is a
    wildcard covering any concrete non-empty inner scope.
    """
    if not outer:
        return True
    if not inner:
        return False
    if "all" in outer:
        return True
    return set(inner).issubset(outer)


def scope_strictly_narrows(inner, outer):
    return scope_within(inner, outer) and (not outer or (bool(inner) and set(inner) != set(outer)))


def window_strictly_narrows(start_a, end_a, start_b, end_b):
    return start_a >= start_b and end_a <= end_b and (start_a, end_a) != (start_b, end_b)


def valid_window(not_before, not_after, moment=None):
    tick(not_before)
    tick(not_after, not_before + 1)
    return moment is None or not_before <= moment < not_after


def scope_values(scope, limit=16):
    values = [] if scope is None else labels(scope, limit)
    return sorted(values)


def owned_live_alias(db, realm, region, service, slot, lease, owner, alias):
    """The alias must currently be advertised locally under this exact lease."""
    charter, view, granted = prepare(db, realm, region, service, lease, owner, slot)
    if not granted:
        return None, {"status": "lease_not_authorized"}
    result = resolve_slot(view, slot, leases.verdict(view, service, charter["moment"], charter["quorum"]),
                          charter["quorum"])
    if result["status"] != "live":
        return None, {"status": "alias_not_live", "slot": result["status"]}
    if not any(alias in candidate["payload"]["aliases"] for candidate in result["candidates"]):
        return None, {"status": "alias_not_live"}
    return charter, None


def know(db, table, realm, region, row_id, receipt):
    db.execute(f"INSERT OR IGNORE INTO {table} VALUES (?,?,?,?)", (realm, region, row_id, receipt))


def known(db, table, realm, region, row_id):
    return first(db, f"SELECT 1 FROM {table} WHERE realm=? AND region=? AND {table.split('_')[0]}=?",
                 realm, region, row_id) is not None


def get_credential(db, table, row_id):
    return first(db, f"SELECT * FROM {table} WHERE id=?", row_id)


def delegate(db, event, realm, region, alias, service, slot, lease, owner,
             target_realm, target_alias, scope, not_before, not_after):
    """Source-realm alias owner authorizes a foreign delegation of that alias."""
    label(realm)
    label(alias)
    label(service)
    label(target_realm)
    label(target_alias)
    window(db, realm, region)
    if target_realm == realm:
        raise LedgerError("cross-realm delegation requires a distinct target realm")
    _, failure = owned_live_alias(db, realm, region, service, slot, lease, owner, alias)
    if failure:
        return failure
    valid_window(not_before, not_after)
    if get_credential(db, "delegations", event) is not None:
        raise LedgerError("credential receipt already registered")
    active = first(db, "SELECT id FROM delegations WHERE realm=? AND alias=? AND revoked=0 AND relayed=0",
                   realm, alias)
    if active is not None:
        return {"status": "delegation_already_active", "delegation": active["id"]}
    db.execute("INSERT INTO delegations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,0,0)",
               (event, realm, alias, service, slot, lease, owner, target_realm, target_alias,
                packed(scope_values(scope)), not_before, not_after))
    know(db, "delegation_knowledge", realm, region, event, event)
    return {"status": "delegation_recorded", "delegation": event}


def relay_delegation(db, event, realm, region, delegation):
    """Synthesize an evidence copy of a foreign delegation into *realm*."""
    label(delegation)
    window(db, realm, region)
    source = get_credential(db, "delegations", delegation)
    if source is None:
        return {"status": "credential_unseen"}
    if source["realm"] == realm:
        raise LedgerError("relay only moves credentials across realms")
    row = dict(source)
    copy_id = f"{delegation}@{realm}"
    copied = get_credential(db, "delegations", copy_id)
    if copied is None:
        db.execute("INSERT INTO delegations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,1)",
                   (copy_id, row["realm"], row["alias"], row["service"], row["slot"], row["lease"],
                    row["owner"], row["target_realm"], row["target_alias"], row["scope"],
                    row["not_before"], row["not_after"], row["revoked"]))
    else:
        db.execute("UPDATE delegations SET revoked=? WHERE id=?", (row["revoked"], copy_id))
    know(db, "delegation_knowledge", realm, region, copy_id, event)
    return {"status": "delegation_relayed", "delegation": copy_id,
            "source_realm": row["realm"], "revoked": bool(row["revoked"])}


def revoke_delegation(db, event, realm, region, delegation):
    """Source alias owner withdraws the delegation; revocation is a standing fence."""
    label(delegation)
    window(db, realm, region)
    row = get_credential(db, "delegations", delegation)
    if row is None or row["realm"] != realm or row["relayed"]:
        return {"status": "delegation_unknown"}
    if row["revoked"]:
        return {"status": "delegation_already_revoked"}
    db.execute("UPDATE delegations SET revoked=1 WHERE id=?", (delegation,))
    know(db, "delegation_knowledge", realm, region, delegation, event)
    return {"status": "delegation_revoked", "delegation": delegation}


def indorse(db, event, realm, region, source_realm, source_alias, service, slot, lease, owner,
            scope, not_before, not_after):
    """Target-realm service owner publishes authorization bound to its canonical identity."""
    label(realm)
    label(source_realm)
    label(source_alias)
    label(service)
    if source_realm == realm:
        raise LedgerError("cross-realm indorsement requires a distinct source realm")
    charter, view, granted = prepare(db, realm, region, service, lease, owner, slot)
    if not granted:
        return {"status": "lease_not_authorized"}
    result = resolve_slot(view, slot, leases.verdict(view, service, charter["moment"], charter["quorum"]),
                          charter["quorum"])
    if result["status"] != "live":
        return {"status": "target_service_not_live", "slot": result["status"]}
    valid_window(not_before, not_after)
    if get_credential(db, "indorsements", event) is not None:
        raise LedgerError("credential receipt already registered")
    active = first(db, """SELECT id FROM indorsements
                       WHERE realm=? AND source_realm=? AND source_alias=? AND revoked=0 AND relayed=0""",
                   realm, source_realm, source_alias)
    if active is not None:
        return {"status": "indorsement_already_active", "indorsement": active["id"]}
    db.execute("INSERT INTO indorsements VALUES (?,?,?,?,?,?,?,?,?,?,?,0,0)",
               (event, realm, source_realm, source_alias, service, slot, lease, owner,
                packed(scope_values(scope)), not_before, not_after))
    know(db, "indorsement_knowledge", realm, region, event, event)
    return {"status": "indorsement_recorded", "indorsement": event}


def relay_indorsement(db, event, realm, region, indorsement):
    """Bring a target-realm indorsement (or its revoked evidence) into the source realm."""
    label(indorsement)
    window(db, realm, region)
    source = get_credential(db, "indorsements", indorsement)
    if source is None:
        return {"status": "credential_unseen"}
    if source["realm"] == realm:
        raise LedgerError("relay only moves credentials across realms")
    row = dict(source)
    copy_id = f"{indorsement}@{realm}"
    copied = get_credential(db, "indorsements", copy_id)
    if copied is None:
        db.execute("INSERT INTO indorsements VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                   (copy_id, row["realm"], row["source_realm"], row["source_alias"], row["service"],
                    row["slot"], row["lease"], row["owner"], row["scope"], row["not_before"],
                    row["not_after"], row["revoked"], 1))
    else:
        db.execute("UPDATE indorsements SET revoked=? WHERE id=?", (row["revoked"], copy_id))
    know(db, "indorsement_knowledge", realm, region, copy_id, event)
    return {"status": "indorsement_relayed", "indorsement": copy_id,
            "target_realm": row["realm"], "revoked": bool(row["revoked"])}


def revoke_indorsement(db, event, realm, region, indorsement):
    """Target owner forcibly revokes the authorization; the fence must propagate, not be cached."""
    label(indorsement)
    window(db, realm, region)
    row = get_credential(db, "indorsements", indorsement)
    if row is None or row["realm"] != realm or row["relayed"]:
        return {"status": "indorsement_unknown"}
    if row["revoked"]:
        return {"status": "indorsement_already_revoked"}
    db.execute("UPDATE indorsements SET revoked=1 WHERE id=?", (indorsement,))
    know(db, "indorsement_knowledge", realm, region, indorsement, event)
    return {"status": "indorsement_revoked", "indorsement": indorsement}


def guarantee(db, event, realm, region, indorsement, scope, not_before, not_after):
    """Target owner's independent fixed-binding commitment: continuous service plus a
    propagatable forced-revocation fence. It is a commitment, not a cached directory entry."""
    label(indorsement)
    window(db, realm, region)
    anchor = get_credential(db, "indorsements", indorsement)
    if anchor is None or anchor["realm"] != realm or anchor["relayed"]:
        return {"status": "indorsement_unknown"}
    if anchor["revoked"]:
        return {"status": "indorsement_revoked"}
    valid_window(not_before, not_after)
    granted_scope = json.loads(anchor["scope"])
    if not scope_within(scope_values(scope), granted_scope):
        return {"status": "guarantee_scope_exceeds_indorsement"}
    if not (anchor["not_before"] <= not_before and not_after <= anchor["not_after"]):
        return {"status": "guarantee_window_exceeds_indorsement"}
    if get_credential(db, "guarantees", event) is not None:
        raise LedgerError("credential receipt already registered")
    active = first(db, "SELECT id FROM guarantees WHERE realm=? AND indorsement=? AND revoked=0 AND relayed=0",
                   realm, indorsement)
    if active is not None:
        return {"status": "guarantee_already_active", "guarantee": active["id"]}
    # guarantees has 15 columns: 13 bound values followed by revoked=0, relayed=0.
    db.execute("INSERT INTO guarantees VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,0,0)",
               (event, realm, indorsement, anchor["source_realm"], anchor["source_alias"], realm,
                anchor["service"], anchor["slot"], anchor["lease"], anchor["owner"],
                packed(scope_values(scope)), not_before, not_after))
    know(db, "guarantee_knowledge", realm, region, event, event)
    return {"status": "guarantee_recorded", "guarantee": event}


def relay_guarantee(db, event, realm, region, guarantee_id):
    label(guarantee_id)
    window(db, realm, region)
    source = get_credential(db, "guarantees", guarantee_id)
    if source is None:
        return {"status": "credential_unseen"}
    if source["realm"] == realm:
        raise LedgerError("relay only moves credentials across realms")
    row = dict(source)
    copy_id = f"{guarantee_id}@{realm}"
    if get_credential(db, "guarantees", copy_id) is None:
        db.execute("INSERT INTO guarantees VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                   (copy_id, row["realm"], row["indorsement"], row["source_realm"], row["source_alias"],
                    row["target_realm"], row["target_service"], row["target_slot"], row["lease"],
                    row["owner"], row["scope"], row["not_before"], row["not_after"], row["revoked"], 1))
    else:
        db.execute("UPDATE guarantees SET revoked=? WHERE id=?", (row["revoked"], copy_id))
    know(db, "guarantee_knowledge", realm, region, copy_id, event)
    return {"status": "guarantee_relayed", "guarantee": copy_id, "revoked": bool(row["revoked"])}


def revoke_guarantee(db, event, realm, region, guarantee_id):
    label(guarantee_id)
    window(db, realm, region)
    row = get_credential(db, "guarantees", guarantee_id)
    if row is None or row["realm"] != realm or row["relayed"]:
        return {"status": "guarantee_unknown"}
    if row["revoked"]:
        return {"status": "guarantee_already_revoked"}
    db.execute("UPDATE guarantees SET revoked=1 WHERE id=?", (guarantee_id,))
    know(db, "guarantee_knowledge", realm, region, guarantee_id, event)
    return {"status": "guarantee_revoked", "guarantee": guarantee_id}
