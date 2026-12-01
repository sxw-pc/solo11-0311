from collections import defaultdict

from . import clocks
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
    # The lease window is defined on the proposing region's own clock; the
    # bound is stored with its issuer so it can never be compared across clocks
    # directly.
    body = {"owner": owner, "epoch": epoch, "start": start, "end": end, "issuer_clock": region}
    return {"status": "lease_proposed", **add_fact(db, event, realm, region, "lease", service, body)}


def clock_prover(db, realm, observer, policy):
    """Build a per-lease validity prover bound to one observer and contract.

    Returns ``None`` for realms without a registered clock domain, in which
    case lease windows stay on the single synthetic realm clock as before.
    """
    if clocks.domain_row(db, realm) is None:
        return None
    # Contracts created before clock domains existed carry the conservative
    # independent-envelope route: they never adopt a common calibration.
    if policy == "legacy":
        policy = "independent"
    if policy not in clocks.CONTRACTS:
        raise LedgerError(f"unknown evidence contract {policy!r}")

    def prover(view, key, proposal):
        issuer = proposal.get("issuer_clock")
        if issuer is None:
            return {"state": "clock_proof_unavailable", "lease": key}
        try:
            return clocks.prove_lease(db, realm, observer, issuer, policy,
                                      proposal["start"], proposal["end"])
        except LedgerError as error:
            return {"state": "clock_proof_unavailable", "lease": key, "reason": str(error)}

    return prover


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


def verdict(view, service, moment, quorum, prover=None):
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

    def started_and_state(key):
        """Whether the lease epoch has begun, and its clock-proof state."""
        proposal = proposals[key]
        if prover is None:
            return proposal["start"] <= moment, ("granted" if moment < proposal["end"] else "expired"), None
        proof = prover(view, key, proposal)
        state = proof.get("state")
        if state not in ("granted", "expired", "not_started", "uncertain"):
            # Missing/expired/conflicting evidence cannot authorize anything.
            return False, state, proof
        # An epoch has begun unless the whole feasible set is provably before
        # its start.  An "uncertain" feasible set straddles a boundary, so it
        # may already have begun and must be treated as a started-but-undecided
        # epoch rather than silently skipped.
        return state != "not_started", state, proof

    proofs = {}
    blocked = {}
    certified = set()
    quorum_begun = set()
    for key in proposals:
        if len(by_proposal[key]) < quorum:
            continue
        begun, state, proof = started_and_state(key)
        proofs[key] = proof
        if not begun:
            # Either genuinely before its start, or its evidence is unusable.
            if state not in ("granted", "expired", "not_started", "uncertain"):
                blocked[key] = state
            continue
        quorum_begun.add(key)
        if state not in ("granted", "expired"):
            # A quorum-backed epoch whose validity cannot be decided is recorded
            # so it can block publication without masking a decidable owner.
            blocked[key] = state
            continue
        certified.add(key)
    # A quorum-backed epoch with unusable evidence blocks everything: there is
    # no conservative answer and it must never silently fall back.
    hard_blocked = {key: state for key, state in blocked.items()
                    if state not in ("granted", "expired", "not_started", "uncertain")}
    if hard_blocked:
        key = sorted(hard_blocked)[0]
        return {"status": "clock_evidence_gap",
                "fence": max(proposals[k]["epoch"] for k in quorum_begun | set(hard_blocked)),
                "lease": key, "proof": proofs[key]}
    # An uncertain epoch only blocks when no quorum epoch is decidable; a
    # separately provable lower/other owner remains a legitimate conservative
    # grant and the fence never regresses.
    if blocked and not certified:
        key = sorted(blocked)[0]
        return {"status": "lease_validity_uncertain",
                "fence": max(proposals[k]["epoch"] for k in quorum_begun),
                "lease": key, "proof": proofs[key]}
    if not certified:
        return {"status": "no_quorum", "fence": 0}
    # A raw majority for a started epoch creates a monotone fence for this
    # observation history.  A proven-expired epoch still counts toward the
    # fence, so its expiry can never reanimate a lower epoch owner.
    fence = max(proposals[key]["epoch"] for key in quorum_begun)
    equivocators = {signer for (epoch, signer), choices in by_signer.items() if epoch == fence and len(choices) > 1}
    current = sorted(key for key in certified if proposals[key]["epoch"] == fence)
    detail = {"fence": fence, "equivocators": sorted(equivocators),
              "candidates": {key: sorted(by_proposal[key] - equivocators) for key in current}}
    clean = [key for key in current if len(by_proposal[key] - equivocators) >= quorum]
    if len(clean) != 1:
        return {"status": "ownership_conflict", **detail}
    winner = clean[0]
    if prover is None:
        if moment >= proposals[winner]["end"]:
            return {"status": "ownership_expired", **detail}
    elif proofs[winner] is not None and proofs[winner].get("state") == "expired":
        return {"status": "ownership_expired", **detail, "proof": proofs[winner]}
    return {"status": "owned", "lease": winner, "owner": proposals[winner]["owner"], **detail,
            **({"proof": proofs[winner]} if proofs.get(winner) is not None else {})}


def check(db, event, realm, observer, service, policy="independent"):
    charter = window(db, realm, observer)
    prover = clock_prover(db, realm, observer, policy)
    return verdict(visible(db, realm, observer, label(service)), service, charter["moment"],
                   charter["quorum"], prover)


def authorizes(view, charter, service, lease, owner, prover=None):
    label(lease)
    label(owner)
    result = verdict(view, service, charter["moment"], charter["quorum"], prover)
    return result["status"] == "owned" and (result["lease"], result["owner"]) == (lease, owner)
