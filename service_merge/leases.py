from collections import defaultdict

from .replicas import add_fact, visible
from .store import LedgerError, digest, first, label, labels, packed, tick, window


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


# ---------------------------------------------------------------------------
# Service coalescence governance.
#
# A coalescence joins two distinct service identities (the *sources*) into one
# target identity.  The target earns its own exclusive lease; tickets issued
# for the two source services are collected separately, by service, and can
# never be pooled into a target majority.  Both current lawful owners and every
# affected consumer must independently approve the exact same plan.  All of
# this evidence is synthesised locally from facts the observer actually knows.
# ---------------------------------------------------------------------------

PLAN_MODES = ("assume", "new")


def merge_plan(db, event, realm, region, plan, sources, target, mode, consumers):
    window(db, realm, region)
    label(plan)
    source_set = labels(sources, 2)
    if len(source_set) != 2:
        raise LedgerError("coalescence needs exactly two distinct source services")
    label(target)
    if mode not in PLAN_MODES:
        raise LedgerError("coalescence mode must be 'assume' or 'new'")
    if mode == "assume" and target not in source_set:
        raise LedgerError("an 'assume' plan keeps one source identity as the target")
    if mode == "new" and target in source_set:
        raise LedgerError("a 'new' plan must introduce a fresh target identity")
    consumer_set = labels(consumers, 16)
    if not consumer_set:
        raise LedgerError("a coalescence must name the affected consumers")
    if first(db, "SELECT 1 FROM facts WHERE id=? AND kind='merge-plan'", plan):
        return {"status": "plan_immutable"}
    body = {"sources": source_set, "target": target, "mode": mode, "consumers": consumer_set,
            "digest": digest({"sources": source_set, "target": target, "mode": mode,
                              "consumers": consumer_set})}
    return {"status": "merge_planned", **add_fact(db, event, realm, region, "merge-plan", target, body)}


def plan_fact(view, plan):
    label(plan)
    found = view.get(plan)
    if found is None or found["kind"] != "merge-plan":
        return None
    return found


def owner_approval(db, event, realm, region, plan, service, lease, owner):
    window(db, realm, region)
    view = visible(db, realm, region)
    planned = plan_fact(view, plan)
    if planned is None:
        return {"status": "plan_unseen"}
    if service not in planned["body"]["sources"]:
        return {"status": "not_a_coalescence_source", "service": service}
    charter = window(db, realm)
    if not authorizes(view, charter, service, lease, owner):
        return {"status": "lease_not_authorized"}
    if any(f["kind"] == "merge-owner-approval" and f["body"]["plan"] == plan
           and f["body"]["service"] == service for f in view.values()):
        return {"status": "duplicate_owner_approval"}
    body = {"plan": plan, "service": service, "lease": lease, "owner": owner}
    return {"status": "owner_approved",
            **add_fact(db, event, realm, region, "merge-owner-approval", planned["body"]["target"], body)}


def consumer_approval(db, event, realm, region, plan, consumer, contract):
    window(db, realm, region)
    view = visible(db, realm, region)
    planned = plan_fact(view, plan)
    if planned is None:
        return {"status": "plan_unseen"}
    if consumer not in planned["body"]["consumers"]:
        return {"status": "consumer_not_affected", "consumer": consumer}
    agreement = first(db, "SELECT * FROM charters WHERE realm=? AND id=?", realm, label(contract))
    if agreement is None or agreement["consumer"] != consumer:
        return {"status": "consumer_contract_missing"}
    if any(f["kind"] == "merge-consumer-approval" and f["body"]["plan"] == plan
           and f["body"]["consumer"] == consumer for f in view.values()):
        return {"status": "duplicate_consumer_approval"}
    body = {"plan": plan, "consumer": consumer, "contract": contract}
    return {"status": "consumer_approved",
            **add_fact(db, event, realm, region, "merge-consumer-approval", planned["body"]["target"], body)}


def _owner_approvals(view, planned):
    body = planned["body"]
    granted = {}
    for fact in view.values():
        if fact["kind"] != "merge-owner-approval" or fact["body"]["plan"] != planned["id"]:
            continue
        entry = fact["body"]
        if entry["service"] in body["sources"]:
            granted[entry["service"]] = (entry["lease"], entry["owner"], fact["id"])
    return granted


def _consumer_approvals(view, planned):
    return {fact["body"]["consumer"]: fact["id"] for fact in view.values()
            if fact["kind"] == "merge-consumer-approval" and fact["body"]["plan"] == planned["id"]
            and fact["body"]["consumer"] in planned["body"]["consumers"]}


def assert_tickets_are_service_local(view):
    """Hard invariant: every endorsement cites a proposal of its own service.

    Lease tickets belong to exactly one service.  This guards the structural
    rule that the two sources' correct majorities cannot be counted together as
    a target majority, and that neither source may surrender the other's right.
    """
    proposals = {f["id"]: f for f in view.values() if f["kind"] == "lease"}
    foreign = sorted(vote["id"] for vote in view.values()
                     if vote["kind"] == "vote"
                     and vote["body"]["lease"] in proposals
                     and proposals[vote["body"]["lease"]]["service"] != vote["service"])
    if foreign:
        raise LedgerError(f"cross-service lease ticket pooling: {foreign}")


def coalescence_grant(view, charter, plan, target_lease, target_owner):
    """Verify the independent authority behind a coalescence target.

    Returns a detail dict whose ``status`` is ``granted`` only when:
      * the plan is known and immutable;
      * every source has a current lawful owner verdict and a matching local
        owner approval (each approval bound to that source's own lease);
      * every affected consumer approved the exact plan;
      * the target itself holds an exclusive lease for ``target_lease``/owner,
        derived solely from target-service tickets -- never pooled source votes.
    """
    assert_tickets_are_service_local(view)
    planned = plan_fact(view, plan)
    if planned is None:
        return {"status": "plan_unseen"}
    body = planned["body"]
    detail = {"plan": plan, "sources": body["sources"], "target": body["target"], "mode": body["mode"]}
    owner_ok = _owner_approvals(view, planned)
    source_verdicts = {}
    for source in body["sources"]:
        source_verdicts[source] = verdict(view, source, charter["moment"], charter["quorum"])
        approval = owner_ok.get(source)
        verdict_now = source_verdicts[source]
        if verdict_now["status"] != "owned":
            return {**detail, "status": "source_ownership_missing", "service": source,
                    "source_verdicts": source_verdicts}
        if approval is None or (approval[0], approval[1]) != (verdict_now["lease"], verdict_now["owner"]):
            return {**detail, "status": "owner_approval_missing", "service": source,
                    "source_verdicts": source_verdicts}
    consumer_ok = _consumer_approvals(view, planned)
    missing_consumers = sorted(set(body["consumers"]) - consumer_ok.keys())
    if missing_consumers:
        return {**detail, "status": "consumer_approval_missing", "consumers": missing_consumers,
                "source_verdicts": source_verdicts}
    target = body["target"]
    target_verdict = verdict(view, target, charter["moment"], charter["quorum"])
    if target_verdict.get("status") != "owned":
        return {**detail, "status": "target_authority_missing", "target_verdict": target_verdict,
                "source_verdicts": source_verdicts}
    if (target_verdict["lease"], target_verdict["owner"]) != (label(target_lease), label(target_owner)):
        return {**detail, "status": "target_authority_mismatch", "target_verdict": target_verdict,
                "source_verdicts": source_verdicts}
    return {**detail, "status": "granted", "lease": target_verdict["lease"], "owner": target_verdict["owner"],
            "owner_approvals": sorted(owner_ok[s][2] for s in body["sources"]),
            "consumer_approvals": sorted(consumer_ok.values()),
            "source_verdicts": source_verdicts, "target_verdict": target_verdict}


def grant(db, event, realm, observer, plan, target_lease, target_owner):
    charter = window(db, realm, observer)
    return coalescence_grant(visible(db, realm, observer), charter, plan, target_lease, target_owner)
