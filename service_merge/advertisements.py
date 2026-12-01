from collections import defaultdict

from . import leases, replicas
from .store import LedgerError, label, labels, tick, window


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


def prepare(db, realm, region, service, lease, owner, slot, policy="independent"):
    charter = window(db, realm, region)
    label(slot)
    view = replicas.visible(db, realm, region, label(service))
    prover = leases.clock_prover(db, realm, region, policy)
    return charter, view, leases.authorizes(view, charter, service, lease, owner, prover)


def coverage(view, slot):
    tombs = slot_facts(view, slot, "tomb")
    ads = slot_facts(view, slot, "ad")
    gaps = replicas.missing_ancestor(view, list(tombs) + list(ads))
    return tombs, ads, gaps


def advertisement(db, event, realm, region, service, slot, lease, owner, address, aliases, weight,
                  parents=None, restore=None, policy="independent"):
    old = labels([] if parents is None else parents)
    payload = {"address": label(address), "aliases": sorted(labels(aliases, 16)), "weight": tick(weight, 1, 100)}
    charter, view, granted = prepare(db, realm, region, service, lease, owner, slot, policy)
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


def withdraw(db, event, realm, region, service, slot, lease, owner, targets, policy="independent"):
    selected = labels(targets)
    if not selected:
        raise LedgerError("withdrawal must name at least one advertisement")
    _, view, granted = prepare(db, realm, region, service, lease, owner, slot, policy)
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


def inspect(db, event, realm, observer, service, slot, policy="independent"):
    charter = window(db, realm, observer)
    view = replicas.visible(db, realm, observer, label(service))
    prover = leases.clock_prover(db, realm, observer, policy)
    return resolve_slot(view, label(slot),
                        leases.verdict(view, service, charter["moment"], charter["quorum"], prover),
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
