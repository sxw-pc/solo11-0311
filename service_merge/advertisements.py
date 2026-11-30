from collections import defaultdict

from . import leases, replicas
from .replicas import add_fact
from .store import LedgerError, digest, label, labels, tick, window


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
# Coalescence publication.
#
# A target advertisement may only fold in a source slot once that source's
# *closure* is proven: every parallel head is enumerated, every tombstone on
# the tombstone frontier carries quorum witnesses, and the surviving heads are
# named explicitly.  A source's withdrawals and uncovered parallel heads bind
# the target forever: late, valid counter-evidence quarantines the next target
# edition even after the coalesced service was published.
# ---------------------------------------------------------------------------

def _plan(view, plan_id):
    planned = view.get(plan_id)
    return planned if planned is not None and planned["kind"] == "merge-plan" else None


def source_closure(view, slot, quorum):
    """Local synthesis of one source slot's full closure.

    ``frontier``  = current tombstone heads (with quorum witness signers).
    ``heads``     = every independent advertisement head (parallel heads).
    ``live``      = heads not inside any tombstone target ancestry.
    A tombstone without quorum witnesses or any missing ancestor makes the
    closure unprovable, which keeps the target unpublishable.
    """
    tombs, ads, gaps = coverage(view, slot)
    if gaps:
        return {"status": "causal_gap", "missing": gaps}
    # Half-received withdrawal evidence (a tombstone or witness whose ancestor
    # never arrived) is an evidence gap: an observer must not build a "clean"
    # closure on top of a dangling tombstone reference. Only withdrawal facts are
    # checked here, since target-side coalescence facts legitimately live outside
    # a single source's view.
    withdrawal_roots = [key for key, fact in view.items() if fact["kind"] in ("tomb", "witness")]
    dangling = replicas.missing_ancestor(view, withdrawal_roots)
    if dangling:
        return {"status": "causal_gap", "missing": dangling}
    frontier = heads(view, tombs)
    signed = witnesses(view, frontier)
    short = sorted(tomb for tomb, signers in signed.items() if len(signers) < quorum)
    if short:
        return {"status": "retirement_unconfirmed", "tombstones": short}
    all_heads = heads(view, ads)
    tomb_covered = set()
    for tomb in frontier.values():
        tomb_covered |= ancestry(view, tomb["body"]["targets"]) & ads.keys()
    live = {key: ad for key, ad in all_heads.items() if key not in tomb_covered}
    return {"status": "closed", "frontier": sorted(frontier),
            "witnesses": {tomb: sorted(signers) for tomb, signers in signed.items()},
            "heads": sorted(all_heads), "live": sorted(live)}


def attest(db, event, realm, region, plan, source, slot, lease, owner):
    charter = window(db, realm, region)
    view = replicas.visible(db, realm, region)
    planned = _plan(view, label(plan))
    if planned is None:
        return {"status": "plan_unseen"}
    if source not in planned["body"]["sources"]:
        return {"status": "not_a_coalescence_source", "service": source}
    if not leases.authorizes(view, charter, source, lease, owner):
        return {"status": "lease_not_authorized"}
    # Closures are service-local: another source may reuse the same slot name.
    source_view = {key: fact for key, fact in view.items() if fact["service"] == source}
    closure = source_closure(source_view, label(slot), charter["quorum"])
    if closure["status"] != "closed":
        return closure
    proofs = [fact_id for fact_ids in closure["witnesses"].values()
              for fact_id in sorted(fact_ids)[:charter["quorum"]]]
    body = {"plan": plan, "source": source, "slot": slot, "closure": {k: closure[k] for k in
              ("frontier", "witnesses", "heads", "live")}, "digest": digest(closure), "proofs": sorted(proofs)}
    return {"status": "source_attested",
            **add_fact(db, event, realm, region, "merge-attest", planned["body"]["target"], body)}


def _attest_facts(view, plan):
    return {f["body"]["source"]: f for f in view.values()
            if f["kind"] == "merge-attest" and f["body"]["plan"] == plan}


def merge_advertisement(db, event, realm, region, plan, target_lease, target_owner, slot,
                        address, aliases, weight, parents=None):
    charter = window(db, realm, region)
    view = replicas.visible(db, realm, region)
    planned = _plan(view, label(plan))
    if planned is None:
        return {"status": "plan_unseen"}
    target = planned["body"]["target"]
    grant = leases.coalescence_grant(view, charter, plan, target_lease, target_owner)
    if grant["status"] != "granted":
        return grant
    old = labels([] if parents is None else parents)
    payload = {"address": label(address), "aliases": sorted(labels(aliases, 16)),
               "weight": tick(weight, 1, 100)}
    label(slot)
    prior = {key: f for key, f in view.items()
             if f["kind"] == "merge-ad" and f["body"]["plan"] == plan and f["body"]["slot"] == slot}
    if set(old) - prior.keys():
        return {"status": "unknown_parent"}
    attestations = _attest_facts(view, plan)
    missing_sources = sorted(set(planned["body"]["sources"]) - attestations.keys())
    if missing_sources:
        return {"status": "source_evidence_gap", "missing_sources": missing_sources}
    provenance = []
    for source in planned["body"]["sources"]:
        attestation = attestations[source]
        source_view = {key: fact for key, fact in view.items() if fact["service"] == source}
        current = source_closure(source_view, slot, charter["quorum"])
        if current["status"] != "closed":
            return current
        if digest(current) != attestation["body"]["digest"]:
            return {"status": "source_closure_stale", "source": source}
        if not current["live"]:
            return {"status": "source_slot_retired", "source": source}
        provenance.extend(current["live"])
    body = {"plan": plan, "slot": slot, "lease": target_lease, "payload": payload,
            "attestations": sorted(attestations[s]["id"] for s in planned["body"]["sources"]),
            "sources": sorted(planned["body"]["sources"]), "provenance": sorted(provenance),
            "parents": sorted(old)}
    return {"status": "coalesced_advertised",
            **add_fact(db, event, realm, region, "merge-ad", target, body)}


def resolve_coalesced_slot(view, target, slot, authority, quorum):
    """Re-check every source closure against *current* source knowledge.

    Runs on every publication, so a tombstone or parallel head that arrives
    after the coalesced ad was first published quarantines the next edition.
    """
    ads = {key: f for key, f in view.items()
           if f["kind"] == "merge-ad" and f["service"] == target and f["body"]["slot"] == slot}
    if not ads:
        return {"status": "unadvertised", "candidates": []}
    plans = {f["id"]: f for f in view.values() if f["kind"] == "merge-plan"}
    blocked = []
    ready = []
    for key, ad in heads(view, ads).items():
        plan_id = ad["body"]["plan"]
        planned = plans.get(plan_id)
        if planned is None:
            blocked.append({"id": key, "reason": "plan_unseen"})
            continue
        if authority.get("status") != "owned" or authority.get("lease") != ad["body"]["lease"]:
            blocked.append({"id": key, "reason": "target_authorization_lost"})
            continue
        sources = {fact["body"]["source"]: fact for fact in view.values()
                   if fact["kind"] == "merge-attest" and fact["id"] in ad["body"]["attestations"]}
        reasons = []
        for source in planned["body"]["sources"]:
            attestation = sources.get(source)
            if attestation is None or replicas.missing_ancestor(view, [attestation["id"]]):
                reasons.append({"source": source, "status": "source_evidence_gap"})
                continue
            source_view = {fkey: fact for fkey, fact in view.items() if fact["service"] == source}
            current = source_closure(source_view, slot, quorum)
            if current["status"] != "closed":
                reasons.append({"source": source, "status": current["status"]})
            elif digest(current) != attestation["body"]["digest"]:
                reasons.append({"source": source, "status": "source_counter_evidence",
                                "frontier": current["frontier"], "heads": current["heads"]})
            elif not current["live"]:
                reasons.append({"source": source, "status": "source_slot_retired"})
        if reasons:
            blocked.append({"id": key, "reasons": reasons})
        else:
            ready.append({"id": key, "region": ad["origin"], "plan": plan_id,
                          "sources": ad["body"]["sources"], "provenance": ad["body"]["provenance"],
                          "payload": ad["body"]["payload"]})
    if blocked:
        return {"status": "quarantined", "blocked": blocked, "candidates": ready}
    return {"status": "live", "candidates": ready}
