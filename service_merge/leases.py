import json
from collections import defaultdict

from .replicas import add_fact, dependencies, missing_ancestor, visible
from .store import LedgerError, first, label, labels, packed, tick, window

MEMBERSHIP = "membership"


def create_realm(db, event, realm, regions):
    label(realm)
    members = sorted(labels(regions, 9))
    if not 3 <= len(members) <= 9:
        raise LedgerError("a realm needs 3..9 regions")
    if first(db, "SELECT 1 FROM windows WHERE id=?", realm):
        return {"status": "realm_immutable"}
    quorum = len(members) // 2 + 1
    db.execute("INSERT INTO windows VALUES (?,?,?,0)", (realm, packed(members), quorum))
    db.execute("INSERT INTO configs VALUES (?,?,?,?,?,?,?,?,?,?)",
               (realm, 0, packed(members), quorum, "base", "active", "{}", "{}", "{}", None))
    return {"status": "realm_created", "quorum": quorum}


def configuration(db, realm, *regions):
    """The currently active declared configuration: vote pool, quorum, clock and takeover record."""
    record = window(db, realm, *regions)
    row = first(db, "SELECT * FROM configs WHERE realm=? AND status='active'", realm)
    return {"generation": row["generation"], "regions": json.loads(record["regions"]),
            "quorum": record["quorum"], "moment": record["moment"],
            "fence": json.loads(row["fence"]), "carry": json.loads(row["carry"]),
            "tombs": json.loads(row["tombs"])}


def advance(db, event, realm, moment):
    prior = window(db, realm)["moment"]
    tick(moment)
    if moment < prior:
        return {"status": "clock_regression", "moment": prior}
    db.execute("UPDATE windows SET moment=? WHERE id=?", (moment, realm))
    return {"status": "clock_advanced", "moment": moment}


def propose(db, event, realm, region, service, owner, epoch, start, end):
    charter = configuration(db, realm, region)
    label(service)
    label(owner)
    tick(epoch, 1)
    tick(start)
    tick(end, start + 1)
    body = {"owner": owner, "epoch": epoch, "start": start, "end": end,
            "generation": charter["generation"]}
    return {"status": "lease_proposed", **add_fact(db, event, realm, region, "lease", service, body)}


def vote(db, event, realm, region, proposal):
    window(db, realm, region)
    label(proposal)
    seen = visible(db, realm, region)
    target = seen.get(proposal)
    if not target or target["kind"] != "lease":
        return {"status": "proposal_unseen"}
    if any(f["origin"] == region and f["kind"] == "vote" and f["body"]["lease"] == proposal for f in seen.values()):
        return {"status": "duplicate_endorsement"}
    return {"status": "endorsement_recorded", **add_fact(db, event, realm, region, "vote", target["service"],
                                                        {"lease": proposal})}


def verdict(view, service, config):
    """Ownership under one declared configuration.

    Only leases stamped with the active generation and votes cast by that
    configuration's own regions count; old and new pools never merge.  The
    fence recorded at takeover floors every later decision, and a joint
    commitment carries the still-valid old lease until a new-generation
    majority supersedes it.
    """
    moment, quorum = config["moment"], config["quorum"]
    regions = set(config["regions"])
    floor = config["fence"].get(service, 0)
    proposals = {f["id"]: f["body"] for f in view.values() if f["service"] == service and f["kind"] == "lease"}
    missing = {fact["body"]["lease"] for fact in view.values()
               if fact["service"] == service and fact["kind"] == "vote" and fact["body"]["lease"] not in proposals}
    if missing:
        return {"status": "authority_evidence_gap", "missing": sorted(missing)}
    eligible = {key: body for key, body in proposals.items()
                if body.get("generation", 0) == config["generation"] and body["epoch"] > floor}
    by_proposal = {key: set() for key in eligible}
    by_signer = defaultdict(set)
    for fact in view.values():
        if fact["kind"] != "vote" or fact["service"] != service:
            continue
        key, signer = fact["body"]["lease"], fact["origin"]
        if key not in eligible or signer not in regions:
            continue
        epoch = eligible[key]["epoch"]
        by_proposal[key].add(signer)
        by_signer[epoch, signer].add(key)
    # A raw majority for a started epoch creates a monotone fence for this observation history.
    # Excluding contradicting votes below can revoke authority without falling back to an older owner.
    certified = {key for key, p in eligible.items() if p["start"] <= moment and len(by_proposal[key]) >= quorum}
    fence = max([floor] + [eligible[key]["epoch"] for key in certified])
    equivocators = {signer for (epoch, signer), choices in by_signer.items() if epoch == fence and len(choices) > 1}
    current = sorted(key for key in certified if eligible[key]["epoch"] == fence)
    detail = {"fence": fence, "generation": config["generation"], "equivocators": sorted(equivocators),
              "candidates": {key: sorted(by_proposal[key] - equivocators) for key in current}}
    clean = [key for key in current if len(by_proposal[key] - equivocators) >= quorum]
    if len(clean) == 1:
        winner = clean[0]
        if moment >= eligible[winner]["end"]:
            return {"status": "ownership_expired", **detail}
        return {"status": "owned", "lease": winner, "owner": eligible[winner]["owner"], **detail}
    if certified:
        return {"status": "ownership_conflict", **detail}
    carried = config["carry"].get(service)
    if carried and carried in proposals:
        body = proposals[carried]
        if body["start"] <= moment < body["end"]:
            return {"status": "owned", "lease": carried, "owner": body["owner"],
                    "commitment": "joint", **detail}
        if moment >= body["end"]:
            return {"status": "ownership_expired", **detail}
    return {"status": "no_quorum", "fence": fence}


def check(db, event, realm, observer, service):
    charter = configuration(db, realm, observer)
    return verdict(visible(db, realm, observer, label(service)), service, charter)


def authorizes(view, charter, service, lease, owner):
    label(lease)
    label(owner)
    result = verdict(view, service, charter)
    return result["status"] == "owned" and (result["lease"], result["owner"]) == (lease, owner)


def reconfigure(db, event, realm, region, regions, mode):
    charter = configuration(db, realm, region)
    members = sorted(labels(regions, 9))
    if not 3 <= len(members) <= 9:
        raise LedgerError("a realm needs 3..9 regions")
    if mode not in ("handoff", "joint"):
        raise LedgerError("unknown takeover mode")
    quorum = len(members) // 2 + 1
    body = {"generation": charter["generation"] + 1, "regions": members, "quorum": quorum, "mode": mode}
    return {"status": "config_proposed", "generation": body["generation"], "quorum": quorum,
            **add_fact(db, event, realm, region, "config", MEMBERSHIP, body)}


def assent(db, event, realm, region, config):
    charter = configuration(db, realm, region)
    label(config)
    seen = visible(db, realm, region)
    target = seen.get(config)
    if not target or target["kind"] != "config":
        return {"status": "config_unseen"}
    if target["body"]["generation"] != charter["generation"] + 1:
        return {"status": "config_not_pending"}
    if any(f["origin"] == region and f["kind"] == "assent" and f["body"]["config"] == config
           for f in seen.values()):
        return {"status": "duplicate_commitment"}
    return {"status": "commitment_recorded",
            **add_fact(db, event, realm, region, "assent", MEMBERSHIP, {"config": config})}


def _ancestry(view, roots):
    found, todo = set(), list(roots)
    while todo:
        key = todo.pop()
        if key in found or key not in view:
            continue
        found.add(key)
        todo.extend(dependencies(view[key]))
    return found


def _frontier_tombs(view):
    tombs = {key: fact for key, fact in view.items() if fact["kind"] == "tomb"}
    deps = [ref for fact in tombs.values() for ref in dependencies(fact)]
    superseded = _ancestry(view, deps) & tombs.keys()
    return {key: tombs[key] for key in sorted(tombs.keys() - superseded)}


def _witness_sets(view, tombs):
    signed = {tomb: {} for tomb in tombs}
    for fact in view.values():
        if fact["kind"] == "witness" and fact["body"]["tomb"] in signed:
            signed[fact["body"]["tomb"]][fact["origin"]] = fact["id"]
    return signed


def takeover(db, event, realm, observer, config):
    """Witnessed configuration takeover anchored at one observer's evidence.

    Both paths keep disjoint majorities from authorizing owners at the same
    time: the handoff waits for every observed old lease to expire, the joint
    commitment needs both declared quorums and carries the highest fence, the
    still-valid lease and the confirmed tombstone frontier into the next
    generation.
    """
    charter = configuration(db, realm, observer)
    label(config)
    view = visible(db, realm, observer)
    target = view.get(config)
    if not target or target["kind"] != "config":
        return {"status": "config_unseen"}
    body = target["body"]
    if body["generation"] != charter["generation"] + 1:
        return {"status": "config_not_next", "generation": charter["generation"]}
    gaps = missing_ancestor(view, [key for key, fact in view.items() if fact["service"] == MEMBERSHIP])
    if gaps:
        return {"status": "takeover_evidence_gap", "service": MEMBERSHIP, "missing": gaps}
    assents = {}
    for fact in view.values():
        if fact["kind"] == "assent" and fact["body"]["config"] == config:
            assents.setdefault(fact["origin"], fact["id"])
    old_regions, new_regions = set(charter["regions"]), set(body["regions"])
    backing_old = sorted(origin for origin in assents if origin in old_regions)
    backing_new = sorted(origin for origin in assents if origin in new_regions)
    if len(backing_new) < body["quorum"] or (body["mode"] == "joint" and len(backing_old) < charter["quorum"]):
        return {"status": "commitment_short", "old": backing_old, "new": backing_new}
    fence, carry, tombs = {}, {}, {}
    for service in sorted({fact["service"] for fact in view.values() if fact["service"] != MEMBERSHIP}):
        sview = {key: fact for key, fact in view.items() if fact["service"] == service}
        gaps = missing_ancestor(view, sview)
        if gaps:
            return {"status": "takeover_evidence_gap", "service": service, "missing": gaps}
        prior = verdict(sview, service, charter)
        if body["mode"] == "handoff" and prior["status"] == "owned":
            return {"status": "handoff_lease_active", "service": service, "lease": prior["lease"],
                    "end": sview[prior["lease"]]["body"]["end"]}
        frontier = _frontier_tombs(sview)
        signed = _witness_sets(sview, frontier)
        short = sorted(tomb for tomb in frontier if len(signed[tomb]) < charter["quorum"])
        if short:
            return {"status": "takeover_frontier_unconfirmed", "service": service, "tombstones": short}
        fence[service] = prior.get("fence", 0)
        if body["mode"] == "joint" and prior["status"] == "owned":
            carry[service] = prior["lease"]
        if frontier:
            tombs[service] = {tomb: {"slot": sview[tomb]["body"]["slot"],
                                     "witnesses": sorted(signed[tomb]), "quorum": charter["quorum"]}
                              for tomb in frontier}
    db.execute("UPDATE configs SET status='superseded' WHERE realm=? AND status='active'", (realm,))
    db.execute("INSERT INTO configs VALUES (?,?,?,?,?,?,?,?,?,?)",
               (realm, body["generation"], packed(body["regions"]), body["quorum"], body["mode"],
                "active", packed(fence), packed(carry), packed(tombs), config))
    db.execute("UPDATE windows SET regions=?, quorum=? WHERE id=?",
               (packed(body["regions"]), body["quorum"], realm))
    return {"status": "takeover_complete", "generation": body["generation"], "mode": body["mode"],
            "fence": fence, "carry": carry, "tombs": tombs,
            "old_commitment": backing_old, "new_commitment": backing_new}
