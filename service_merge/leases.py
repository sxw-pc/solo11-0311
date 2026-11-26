from collections import defaultdict

from .replicas import add_fact, visible
from .store import LedgerError, first, label, labels, packed, tick, window


def create_realm(db, event, realm, regions):
    label(realm)
    members = sorted(labels(regions, 9))
    if not 3 <= len(members) <= 9:
        raise LedgerError("a realm needs 3..9 regions")
    if first(db, "SELECT 1 FROM windows WHERE id=?", realm):
        return {"status": "realm_immutable"}
    quorum = len(members) // 2 + 1
    db.execute("INSERT INTO windows VALUES (?,?,?,0)", (realm, packed(members), quorum))
    return {"status": "realm_created", "quorum": quorum}


def advance(db, event, realm, moment):
    prior = window(db, realm)["moment"]
    tick(moment)
    if moment < prior:
        return {"status": "clock_regression", "moment": prior}
    db.execute("UPDATE windows SET moment=? WHERE id=?", (moment, realm))
    return {"status": "clock_advanced", "moment": moment}


def propose(db, event, realm, region, service, owner, epoch, start, end):
    window(db, realm, region)
    label(service)
    label(owner)
    tick(epoch, 1)
    tick(start)
    tick(end, start + 1)
    body = {"owner": owner, "epoch": epoch, "start": start, "end": end}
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


def verdict(view, service, moment, quorum):
    proposals = {f["id"]: f["body"] for f in view.values() if f["service"] == service and f["kind"] == "lease"}
    missing = {fact["body"]["lease"] for fact in view.values()
               if fact["service"] == service and fact["kind"] == "vote" and fact["body"]["lease"] not in proposals}
    if missing:
        return {"status": "authority_evidence_gap", "missing": sorted(missing)}
    by_proposal = {key: set() for key in proposals}
    by_signer = defaultdict(set)
    for fact in view.values():
        if fact["kind"] != "vote" or fact["service"] != service:
            continue
        key, signer = fact["body"]["lease"], fact["origin"]
        epoch = proposals[key]["epoch"]
        by_proposal[key].add(signer)
        by_signer[epoch, signer].add(key)
    # A raw majority for a started epoch creates a monotone fence for this observation history.
    # Excluding contradicting votes below can revoke authority without falling back to an older owner.
    certified = {key for key, p in proposals.items() if p["start"] <= moment and len(by_proposal[key]) >= quorum}
    if not certified:
        return {"status": "no_quorum", "fence": 0}
    fence = max(proposals[key]["epoch"] for key in certified)
    equivocators = {signer for (epoch, signer), choices in by_signer.items() if epoch == fence and len(choices) > 1}
    current = sorted(key for key in certified if proposals[key]["epoch"] == fence)
    detail = {"fence": fence, "equivocators": sorted(equivocators),
              "candidates": {key: sorted(by_proposal[key] - equivocators) for key in current}}
    clean = [key for key in current if len(by_proposal[key] - equivocators) >= quorum]
    if len(clean) != 1:
        return {"status": "ownership_conflict", **detail}
    winner = clean[0]
    if moment >= proposals[winner]["end"]:
        return {"status": "ownership_expired", **detail}
    return {"status": "owned", "lease": winner, "owner": proposals[winner]["owner"], **detail}


def check(db, event, realm, observer, service):
    charter = window(db, realm, observer)
    return verdict(visible(db, realm, observer, label(service)), service, charter["moment"], charter["quorum"])


def authorizes(view, charter, service, lease, owner):
    label(lease)
    label(owner)
    result = verdict(view, service, charter["moment"], charter["quorum"])
    return result["status"] == "owned" and (result["lease"], result["owner"]) == (lease, owner)
