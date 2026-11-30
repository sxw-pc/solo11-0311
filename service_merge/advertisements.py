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


BATCH = "witness-batch"
CONFIRMATIONS = ("per-tomb", "common-frontier")


def _vote(found, origin, key):
    prior = found.get(origin)
    if prior is None or key < prior:
        found[origin] = key


def witnesses(view, tombs):
    """Map each tomb to the regions that witnessed it, at most one fact per region.

    A single-tomb witness and a batch covering that tomb are the same vote for
    the issuing region.  Choosing the lexicographically first fact keeps the
    selection independent of arrival order.
    """
    wanted = set(tombs)
    found = defaultdict(dict)
    for key, fact in view.items():
        if fact["kind"] == "witness" and fact["body"]["tomb"] in wanted:
            _vote(found[fact["body"]["tomb"]], fact["origin"], key)
        elif fact["kind"] == BATCH:
            for tomb in fact["body"]["tombs"]:
                if tomb in wanted:
                    _vote(found[tomb], fact["origin"], key)
    return {tomb: found[tomb] for tomb in sorted(wanted)}


def common_witnesses(signed):
    """Regions that witnessed every tomb, not the union of their headcounts."""
    if not signed:
        return []
    return sorted(set.intersection(*(set(signers) for signers in signed.values())))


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
                  parents=None, restore=None, confirmation="per-tomb"):
    old = labels([] if parents is None else parents)
    payload = {"address": label(address), "aliases": sorted(labels(aliases, 16)), "weight": tick(weight, 1, 100)}
    if confirmation not in CONFIRMATIONS:
        raise LedgerError(f"unknown retirement confirmation {confirmation!r}")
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
        # Two distinct retirement promises: every tomb may carry its own
        # majority ("per-tomb"), or the same majority must witness the whole
        # frontier ("common-frontier").  Neither may be derived from the other.
        if confirmation == "common-frontier":
            common = common_witnesses(signed)
            if len(common) < charter["quorum"]:
                return {"status": "common_frontier_unconfirmed",
                        "tombstones": sorted(frontier), "common": common}
            # The same witnesses must cover every tomb; each still votes once.
            for tomb in signed:
                proofs.extend(signed[tomb][region] for region in common)
        else:
            short = sorted(tomb for tomb, signers in signed.items() if len(signers) < charter["quorum"])
            if short:
                return {"status": "retirement_unconfirmed", "tombstones": short}
            for tomb in signed:
                proofs.extend(signed[tomb][region] for region in sorted(signed[tomb])[:charter["quorum"]])
        inherited.update(ancestry(view, restored) & tombs.keys())
    body = {"slot": slot, "lease": lease, "parents": sorted(old), "payload": payload,
            "fences": sorted(inherited), "proofs": sorted(set(proofs)), "confirmation": confirmation}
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


def witness_batch(db, event, realm, region, tombs):
    """One region attests, in a single fact, the explicit set of tombs it actually holds.

    The batch is only a declaration about that set.  Each tomb still counts the
    issuing region once, so a batch never multiplies a region's headcount.
    """
    window(db, realm, region)
    selected = sorted(labels(tombs, 32))
    if not selected:
        raise LedgerError("batch witness must name at least one tombstone")
    view = replicas.visible(db, realm, region)
    unseen = [tomb for tomb in selected if tomb not in view or view[tomb]["kind"] != "tomb"]
    if unseen:
        return {"status": "withdrawal_unseen", "missing": unseen}
    gaps = replicas.missing_ancestor(view, selected)
    if gaps:
        return {"status": "causal_gap", "missing": gaps}
    signed = witnesses(view, selected)
    duplicate = [tomb for tomb in selected if region in signed[tomb]]
    if duplicate:
        return {"status": "duplicate_witness", "tombstones": duplicate}
    services = {view[tomb]["service"] for tomb in selected}
    if len(services) != 1:
        return {"status": "mixed_service_batch", "tombs": selected}
    body = {"tombs": selected}
    return {"status": "withdrawal_batch_witnessed",
            **replicas.add_fact(db, event, realm, region, BATCH, services.pop(), body)}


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
    shared = common_witnesses(signed)
    # Report both retirement promises separately.  A per-tomb majority never
    # implies a common frontier, and a shared set is never counted twice.
    confirmations = {"per-tomb": bool(signed) and all(len(signers) >= quorum for signers in signed.values()),
                     "common-frontier": bool(signed) and len(shared) >= quorum}
    common = {"tombstones": {tomb: sorted(signers) for tomb, signers in signed.items()},
              "common": shared, "confirmations": confirmations, "candidates": []}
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
        return {**common, "status": "retired" if confirmations["per-tomb"] else "withdrawal_unconfirmed"}
    return {**common, "status": "unadvertised"}
