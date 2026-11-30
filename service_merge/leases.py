import json
from collections import defaultdict

from .replicas import add_fact, visible
from .store import LedgerError, digest, first, label, labels, packed, tick, window


REBUILD_PENDING = "authority_rebuild_pending"

# Maximum raw/derived qualification facts one observation window may inspect. Index bookkeeping
# probes (which rows are already incorporated) do not count as proof work.
DEFAULT_BUDGET = 200


class ProofInvalid(LedgerError):
    """The incremental authority evidence is missing a dependency or no longer matches the raw text."""


class Meter:
    """Counts the qualification facts actually read for a proof route against the window budget."""

    def __init__(self, budget=None):
        self.budget = budget
        self.reads = 0

    def charge(self, amount=1):
        self.reads += amount
        if self.budget is not None and self.reads > self.budget:
            raise ProofInvalid("proof window exhausted")
        return amount


def _xor_hex(left, right):
    return f"{int(left, 16) ^ int(right, 16):064x}"


def xor_digest(items):
    total = 0
    for item in items:
        total ^= int(digest(item if isinstance(item, str) else packed(item)), 16)
    return f"{total:064x}"


def _summary(db, realm, observer, service):
    return first(db, "SELECT * FROM auth_summary WHERE realm=? AND observer=? AND service=?",
                 realm, observer, service)


def _swap_row_digest(db, realm, observer, service, old, new):
    row = _summary(db, realm, observer, service)
    current = int(row["row_digest"], 16)
    if old is not None:
        current ^= int(digest(packed(old)), 16)
    current ^= int(digest(packed(new)), 16)
    db.execute("UPDATE auth_summary SET row_digest=? WHERE realm=? AND observer=? AND service=?",
               (f"{current:064x}", realm, observer, service))


def _ensure_summary(db, realm, observer, service):
    if _summary(db, realm, observer, service) is None:
        db.execute("INSERT INTO auth_summary VALUES (?,?,?,?,?,?,?,?)",
                   (realm, observer, service, 0, f"{0:064x}", 0, 0, f"{0:064x}"))


def _proposal_record(lease, body, signers, vote_facts):
    return [lease, body, sorted(signers), sorted(vote_facts)]


def _adopt_proposal(db, realm, observer, service, lease, meter, fold_votes=False, quorum=None):
    """Create the derived proposal row and resolve any waiting gap votes, all from raw facts."""
    fact = first(db, "SELECT * FROM facts WHERE id=?", lease)
    if fact is None or fact["kind"] != "lease" or fact["service"] != service:
        raise ProofInvalid(f"proposal {lease} has no raw lease fact")
    meter.charge()
    body = json.loads(fact["body"])
    gap = first(db, "SELECT vote_facts FROM auth_gaps WHERE realm=? AND observer=? AND service=? AND lease=?",
                realm, observer, service, lease)
    waiting = json.loads(gap["vote_facts"]) if gap else []
    signers, vote_facts = [], []
    db.execute("DELETE FROM auth_gaps WHERE realm=? AND observer=? AND service=? AND lease=?",
               (realm, observer, service, lease))
    if gap is not None:
        _swap_row_digest(db, realm, observer, service,
                         ["gap", service, lease, sorted(waiting)], None)
    if first(db, "SELECT 1 FROM auth_proposals WHERE realm=? AND observer=? AND service=? AND lease=?",
             realm, observer, service, lease) is not None:
        return
    record = _proposal_record(lease, body, signers, vote_facts)
    db.execute("INSERT INTO auth_proposals VALUES (?,?,?,?,?,?,?,?)",
               (realm, observer, service, lease, body["epoch"], packed(body),
                packed(signers), packed(vote_facts)))
    _swap_row_digest(db, realm, observer, service, None, ["proposal", service] + record)
    if fold_votes:
        for vote_id in waiting:
            _admit_vote(db, realm, observer, service, vote_id, meter, quorum)


def _gap_vote(db, realm, observer, service, lease, vote_id, meter):
    """Park a vote whose proposal is still absent; arrival order never picks its generation."""
    meter.charge()
    row = first(db, "SELECT vote_facts FROM auth_gaps WHERE realm=? AND observer=? AND service=? AND lease=?",
                realm, observer, service, lease)
    old = sorted(json.loads(row["vote_facts"])) if row else []
    if vote_id in old:
        return
    new = sorted(old + [vote_id])
    payload = ["gap", service, lease, new]
    if row is None:
        db.execute("INSERT INTO auth_gaps VALUES (?,?,?,?,?)",
                   (realm, observer, service, lease, packed(new)))
        _swap_row_digest(db, realm, observer, service, None, payload)
    else:
        db.execute("UPDATE auth_gaps SET vote_facts=? WHERE realm=? AND observer=? AND service=? AND lease=?",
                   (packed(new), realm, observer, service, lease))
        _swap_row_digest(db, realm, observer, service, ["gap", service, lease, old], payload)


def _seal_epoch(db, realm, observer, service, epoch, quorum, meter):
    """Maintain the per-epoch raw majority set; a majority, once established, is never revoked.

    peak_epoch is the highest epoch ever holding a raw majority: the monotone fact-level fence.
    Whether that epoch is already in force depends on the observer clock at verdict time (its
    lease start), so adjudication only walks epochs that actually achieved a raw majority.
    """
    rows = db.execute("""SELECT lease,signers FROM auth_proposals
                         WHERE realm=? AND observer=? AND service=? AND epoch=?""",
                      (realm, observer, service, epoch)).fetchall()
    majority = sorted(r["lease"] for r in rows if len(json.loads(r["signers"])) >= quorum)
    if not majority:
        return
    meter.charge(len(majority))
    row = first(db, "SELECT majority FROM auth_epochs WHERE realm=? AND observer=? AND service=? AND epoch=?",
                realm, observer, service, epoch)
    old = sorted(json.loads(row["majority"])) if row else []
    if old == majority:
        return
    payload = ["epoch", service, epoch, majority]
    if row is None:
        db.execute("INSERT INTO auth_epochs VALUES (?,?,?,?,?)",
                   (realm, observer, service, epoch, packed(majority)))
        _swap_row_digest(db, realm, observer, service, None, payload)
    else:
        db.execute("UPDATE auth_epochs SET majority=? WHERE realm=? AND observer=? AND service=? AND epoch=?",
                   (packed(majority), realm, observer, service, epoch))
        _swap_row_digest(db, realm, observer, service, ["epoch", service, epoch, old], payload)
    summary = _summary(db, realm, observer, service)
    if epoch > summary["peak_epoch"]:
        db.execute("UPDATE auth_summary SET peak_epoch=? WHERE realm=? AND observer=? AND service=?",
                   (epoch, realm, observer, service))


def _admit_vote(db, realm, observer, service, vote_id, meter, quorum=None):
    """Fold one raw vote into the same-generation choice and the proposal's raw majority set."""
    if quorum is None:
        quorum = window(db, realm)["quorum"]
    fact = first(db, "SELECT * FROM facts WHERE id=?", vote_id)
    if fact is None or fact["kind"] != "vote" or fact["service"] != service:
        raise ProofInvalid(f"vote {vote_id} has no raw vote fact")
    meter.charge()
    body = json.loads(fact["body"])
    lease, signer = body["lease"], fact["origin"]
    if first(db, "SELECT 1 FROM knowledge WHERE realm=? AND region=? AND fact=?",
             realm, observer, vote_id) is None:
        raise ProofInvalid(f"vote {vote_id} is outside the observer knowledge")
    proposal = first(db, """SELECT epoch,body,signers,vote_facts FROM auth_proposals
                            WHERE realm=? AND observer=? AND service=? AND lease=?""",
                     realm, observer, service, lease)
    if proposal is None:
        _gap_vote(db, realm, observer, service, lease, vote_id, meter)
        return
    pbody = json.loads(proposal["body"])
    signers, vote_facts = json.loads(proposal["signers"]), json.loads(proposal["vote_facts"])
    if vote_id in vote_facts:
        return
    new_signers = sorted(set(signers) | {signer})
    new_vote_facts = sorted(vote_facts + [vote_id])
    old_record = _proposal_record(lease, pbody, signers, vote_facts)
    record = _proposal_record(lease, pbody, new_signers, new_vote_facts)
    db.execute("""UPDATE auth_proposals SET signers=?, vote_facts=?
                  WHERE realm=? AND observer=? AND service=? AND lease=?""",
               (packed(new_signers), packed(new_vote_facts), realm, observer, service, lease))
    _swap_row_digest(db, realm, observer, service,
                     ["proposal", service] + old_record, ["proposal", service] + record)
    epoch = pbody["epoch"]
    choice = first(db, """SELECT leases FROM auth_choices
                          WHERE realm=? AND observer=? AND service=? AND epoch=? AND signer=?""",
                   realm, observer, service, epoch, signer)
    old_choices = sorted(json.loads(choice["leases"])) if choice else []
    new_choices = sorted(set(old_choices) | {lease})
    if new_choices != old_choices:
        payload = ["choice", service, epoch, signer, new_choices]
        if choice is None:
            db.execute("INSERT INTO auth_choices VALUES (?,?,?,?,?,?)",
                       (realm, observer, service, epoch, signer, packed(new_choices)))
            _swap_row_digest(db, realm, observer, service, None, payload)
        else:
            db.execute("""UPDATE auth_choices SET leases=?
                          WHERE realm=? AND observer=? AND service=? AND epoch=? AND signer=?""",
                       (packed(new_choices), realm, observer, service, epoch, signer))
            _swap_row_digest(db, realm, observer, service,
                             ["choice", service, epoch, signer, old_choices], payload)
    _seal_epoch(db, realm, observer, service, epoch, quorum, meter)


def _incorporate(db, realm, observer, service, fact_id, meter, quorum=None):
    if first(db, "SELECT 1 FROM auth_incorporated WHERE realm=? AND observer=? AND service=? AND fact=?",
             realm, observer, service, fact_id):
        return
    fact = first(db, """SELECT f.* FROM facts f JOIN knowledge k
                        ON k.fact=f.id AND k.realm=f.realm
                        WHERE f.id=? AND k.realm=? AND k.region=?""",
                 fact_id, realm, observer)
    if fact is None or fact["service"] != service or fact["kind"] not in ("lease", "vote"):
        return
    meter.charge()
    _ensure_summary(db, realm, observer, service)
    db.execute("INSERT INTO auth_incorporated VALUES (?,?,?,?)", (realm, observer, service, fact_id))
    summary = _summary(db, realm, observer, service)
    db.execute("""UPDATE auth_summary SET incorporated_count=incorporated_count+1, fact_digest=?
                  WHERE realm=? AND observer=? AND service=?""",
               (_xor_hex(summary["fact_digest"], digest(fact_id)), realm, observer, service))
    if fact["kind"] == "lease":
        _adopt_proposal(db, realm, observer, service, fact_id, meter, fold_votes=True, quorum=quorum)
    else:
        lease = json.loads(fact["body"])["lease"]
        if first(db, "SELECT 1 FROM auth_proposals WHERE realm=? AND observer=? AND service=? AND lease=?",
                 realm, observer, service, lease):
            _admit_vote(db, realm, observer, service, fact_id, meter, quorum)
        else:
            _gap_vote(db, realm, observer, service, lease, fact_id, meter)


def _drop_service_index(db, realm, observer, service):
    for table in ("auth_incorporated", "auth_proposals", "auth_choices", "auth_gaps", "auth_epochs",
                  "auth_summary"):
        db.execute(f"DELETE FROM {table} WHERE realm=? AND observer=? AND service=?",
                   (realm, observer, service))


def rebuild_authority(db, realm, observer, service, meter=None):
    """Full scan route: rebuild every derived qualification fact from the visible raw history.

    Set-based: the raw facts are read in one query and all derived tables are recomputed in
    memory, so the cost is a handful of SQL round trips regardless of history length. The output
    is identical to folding the same facts incrementally (same sorted payloads and XOR row
    digest), which is what verify_authority_index relies on.
    """
    label(service)
    quorum = window(db, realm, observer)["quorum"]
    meter = meter or Meter()
    rows = db.execute("""SELECT f.id,f.origin,f.kind,f.body FROM knowledge k JOIN facts f ON f.id=k.fact
                         WHERE k.realm=? AND k.region=? AND f.service=?
                           AND f.kind IN ('lease','vote') ORDER BY f.id""",
                      (realm, observer, service)).fetchall()
    # A bounded rebuild that runs out of its window must not leave a half-built proof behind:
    # roll the derived tables back to their prior state, then surface the rebuild requirement.
    savepoint = meter.budget is not None
    if savepoint:
        db.execute("SAVEPOINT authority_rebuild")
    try:
        meter.charge(len(rows))
        result = _build_authority_tables(db, realm, observer, service, rows, quorum, meter)
    except ProofInvalid:
        if savepoint:
            db.execute("ROLLBACK TO SAVEPOINT authority_rebuild")
            db.execute("RELEASE SAVEPOINT authority_rebuild")
        raise
    if savepoint:
        db.execute("RELEASE SAVEPOINT authority_rebuild")
    return result


def _build_authority_tables(db, realm, observer, service, rows, quorum, meter):
    _drop_service_index(db, realm, observer, service)

    fact_ids = [row["id"] for row in rows]
    # Pass 1: collect every visible proposal. Arrival order is irrelevant because the full raw
    # history is in hand, so a vote whose proposal sits later in the stream still joins it.
    proposals = {row["id"]: json.loads(row["body"]) for row in rows if row["kind"] == "lease"}
    # Pass 2: assign each vote either to its proposal or, if the proposal is genuinely absent,
    # to the authority evidence gap set (mirroring the incremental fold exactly).
    signer_votes, gap_votes = {}, defaultdict(list)
    for row in rows:
        if row["kind"] != "vote":
            continue
        lease = json.loads(row["body"])["lease"]
        if lease in proposals:
            # One region contributes at most one endorsement per proposal.
            signer_votes.setdefault(lease, {})[row["origin"]] = row["id"]
        else:
            gap_votes[lease].append(row["id"])

    proposal_rows, choice_map, epoch_majorities = [], {}, defaultdict(set)
    for lease in sorted(proposals):
        body = proposals[lease]
        votes = signer_votes.get(lease, {})
        signers = sorted(votes)
        # Vote facts are stored in canonical (lexicographic) order, identical to incremental folding.
        vote_facts = sorted(votes.values())
        proposal_rows.append((realm, observer, service, lease, body["epoch"],
                              packed(body), packed(signers), packed(vote_facts)))
        for signer in signers:
            choice_map.setdefault((body["epoch"], signer), set()).add(lease)
        if len(signers) >= quorum:
            epoch_majorities[body["epoch"]].add(lease)

    row_digest = 0

    def fold(payload):
        nonlocal row_digest
        row_digest ^= int(digest(packed(payload)), 16)

    for lease in sorted(proposals):
        votes = signer_votes.get(lease, {})
        signers = sorted(votes)
        fold(["proposal", service] + _proposal_record(lease, proposals[lease], signers,
                                                      sorted(votes.values())))
    for lease in sorted(gap_votes):
        fold(["gap", service, lease, sorted(gap_votes[lease])])
    for (epoch, signer) in sorted(choice_map):
        fold(["choice", service, epoch, signer, sorted(choice_map[(epoch, signer)])])
    for epoch in sorted(epoch_majorities):
        fold(["epoch", service, epoch, sorted(epoch_majorities[epoch])])

    db.executemany("INSERT INTO auth_incorporated VALUES (?,?,?,?)",
                   ((realm, observer, service, fact_id) for fact_id in fact_ids))
    db.executemany("INSERT INTO auth_proposals VALUES (?,?,?,?,?,?,?,?)", proposal_rows)
    db.executemany("INSERT INTO auth_gaps VALUES (?,?,?,?,?)",
                   ((realm, observer, service, lease, packed(sorted(gap_votes[lease])))
                    for lease in sorted(gap_votes)))
    db.executemany("INSERT INTO auth_choices VALUES (?,?,?,?,?,?)",
                   ((realm, observer, service, epoch, signer, packed(sorted(leases_)))
                    for (epoch, signer), leases_ in sorted(choice_map.items())))
    db.executemany("INSERT INTO auth_epochs VALUES (?,?,?,?,?)",
                   ((realm, observer, service, epoch, packed(sorted(epoch_majorities[epoch])))
                    for epoch in sorted(epoch_majorities)))
    peak = max(epoch_majorities, default=0)
    db.execute("INSERT INTO auth_summary VALUES (?,?,?,?,?,?,?,?)",
               (realm, observer, service, len(fact_ids), xor_digest(fact_ids), peak, 0,
                f"{row_digest:064x}"))
    return _summary(db, realm, observer, service)


def _pending(reason, meter, route):
    return {"status": REBUILD_PENDING, "reason": reason, "route": route, "facts_read": meter.reads}


def _verify_proposal(db, realm, observer, service, lease, meter):
    """Re-check a fence proposal and its raw majority set against the original facts."""
    derived = first(db, "SELECT * FROM auth_proposals WHERE realm=? AND observer=? AND service=? AND lease=?",
                    realm, observer, service, lease)
    if derived is None:
        raise ProofInvalid(f"missing derived proposal {lease}")
    raw = first(db, "SELECT body FROM facts WHERE id=? AND kind='lease' AND service=? AND realm=?",
                lease, service, realm)
    if raw is None or raw["body"] != derived["body"]:
        raise ProofInvalid(f"raw lease text for {lease} diverged from the index")
    meter.charge()
    signers, vote_facts = json.loads(derived["signers"]), json.loads(derived["vote_facts"])
    if len(signers) != len(vote_facts) or len(set(signers)) != len(signers):
        raise ProofInvalid(f"raw majority set for {lease} is malformed")
    seen = set()
    for vote_id in vote_facts:
        row = first(db, """SELECT f.origin,f.body FROM facts f JOIN knowledge k
                           ON k.fact=f.id AND k.realm=f.realm
                           WHERE f.id=? AND f.kind='vote' AND f.service=?
                             AND k.realm=? AND k.region=?""",
                    vote_id, service, realm, observer)
        if row is None or json.loads(row["body"])["lease"] != lease:
            raise ProofInvalid(f"vote fact {vote_id} no longer backs {lease}")
        if row["origin"] in seen:
            raise ProofInvalid(f"raw majority for {lease} contains two votes from one region")
        seen.add(row["origin"])
        meter.charge()
    if seen != set(signers):
        raise ProofInvalid(f"raw majority signers for {lease} do not match its vote facts")
    return json.loads(derived["body"]), signers


def _active_fence(db, realm, observer, service, moment, meter):
    """Highest raw-majority epoch with at least one started lease.

    Only auth_epochs rows (epochs that actually achieved a raw majority) are read in one query,
    so a long history of failed or empty proposals costs nothing. The proposal bodies inspected
    are charged against the proof window.
    """
    rows = db.execute("""SELECT epoch,majority FROM auth_epochs
                         WHERE realm=? AND observer=? AND service=? ORDER BY epoch DESC""",
                      (realm, observer, service)).fetchall()
    meter.charge(len(rows))
    for row in rows:
        leases_ = json.loads(row["majority"])
        for lease in leases_:
            body = first(db, "SELECT body FROM auth_proposals WHERE realm=? AND observer=? AND service=? AND lease=?",
                         realm, observer, service, lease)
            if body is None:
                raise ProofInvalid(f"majority lease {lease} lacks its derived proposal")
            meter.charge()
            if json.loads(body["body"])["start"] <= moment:
                return row["epoch"], sorted(leases_)
    return 0, []


def _adjudicate(db, realm, observer, service, moment, quorum, meter):
    gaps = db.execute("SELECT lease,vote_facts FROM auth_gaps WHERE realm=? AND observer=? AND service=?",
                      (realm, observer, service)).fetchall()
    missing = sorted(row["lease"] for row in gaps)
    meter.charge(len(gaps))
    if missing:
        return {"status": "authority_evidence_gap", "missing": missing}
    fence, fence_leases = _active_fence(db, realm, observer, service, moment, meter)
    if fence == 0:
        return {"status": "no_quorum", "fence": 0}
    db.execute("UPDATE auth_summary SET fence_epoch=? WHERE realm=? AND observer=? AND service=?",
               (fence, realm, observer, service))
    # The raw majority that built the fence stays on record even after contradiction strips every
    # clean majority; a conflict or expiry here can never reanimate an older epoch's owner.
    proposals, raw_sets = {}, {}
    for lease in fence_leases:
        proposals[lease], raw_sets[lease] = _verify_proposal(db, realm, observer, service, lease, meter)
    choices = db.execute("""SELECT signer,leases FROM auth_choices
                            WHERE realm=? AND observer=? AND service=? AND epoch=?""",
                         (realm, observer, service, fence)).fetchall()
    meter.charge(len(choices))
    equivocators = sorted(row["signer"] for row in choices if len(json.loads(row["leases"])) > 1)
    detail = {"fence": fence, "equivocators": equivocators,
              "candidates": {lease: sorted(set(raw_sets[lease]) - set(equivocators))
                             for lease in fence_leases}}
    clean = [lease for lease in fence_leases
             if proposals[lease]["start"] <= moment
             and len(set(raw_sets[lease]) - set(equivocators)) >= quorum]
    if len(clean) != 1:
        return {"status": "ownership_conflict", **detail}
    winner = clean[0]
    if moment >= proposals[winner]["end"]:
        return {"status": "ownership_expired", **detail}
    return {"status": "owned", "lease": winner, "owner": proposals[winner]["owner"], **detail}


def maintain_authority_index(db, realm, observer, service, fact_ids=None):
    """Atomically fold newly visible raw facts into the observer's incremental authority proof.

    Used by the write paths (local proposal/vote and anti-entropy exchange) inside their existing
    transaction. Maintenance is not bounded by an observation window: initialization and catch-up
    may scan everything. A damaged index is never repaired silently; the caller's transaction is
    rolled back and an explicit rebuild is required.
    """
    label(service)
    quorum = window(db, realm, observer)["quorum"]
    meter = Meter()
    if fact_ids is None:
        rows = db.execute("""SELECT f.id FROM knowledge k JOIN facts f ON f.id=k.fact
                             WHERE k.realm=? AND k.region=? AND f.service=?
                               AND f.kind IN ('lease','vote') ORDER BY f.id""",
                          (realm, observer, service)).fetchall()
        fact_ids = [row["id"] for row in rows]
    for fact_id in fact_ids:
        _incorporate(db, realm, observer, service, fact_id, meter, quorum)
    return {"status": "authority_index_maintained", "service": service, "facts_read": meter.reads}


def prove_authority(db, realm, observer, service, moment=None, quorum=None,
                    route="incremental", budget=None):
    """Return the current verdict plus an independently checkable incremental authority proof.

    route="full" rebuilds the whole visible raw history (the reference window). route="incremental"
    only folds unincorporated facts and reads derived qualification facts. When the read budget is
    exhausted or the index is damaged, authority is withheld pending an explicit rebuild: stale
    cache rows never authorize publication.
    """
    label(service)
    charter = window(db, realm, observer)
    moment = charter["moment"] if moment is None else tick(moment)
    quorum = charter["quorum"] if quorum is None else quorum
    meter = Meter(budget)
    if route == "full":
        try:
            rebuild_authority(db, realm, observer, service, meter)
        except ProofInvalid:
            return _pending("history_exceeds_window", meter, route)
    else:
        if route != "incremental":
            raise LedgerError(f"unknown authority route {route!r}")
        if _summary(db, realm, observer, service) is None:
            return _pending("index_absent", meter, route)
        pending_rows = db.execute("""SELECT f.id FROM knowledge k JOIN facts f ON f.id=k.fact
                                     WHERE k.realm=? AND k.region=? AND f.service=?
                                       AND f.kind IN ('lease','vote')
                                       AND f.id NOT IN (SELECT fact FROM auth_incorporated
                                                        WHERE realm=? AND observer=? AND service=?)
                                     ORDER BY f.id""",
                                  (realm, observer, service, realm, observer, service)).fetchall()
        try:
            for row in pending_rows:
                _incorporate(db, realm, observer, service, row["id"], meter)
            fresh = _summary(db, realm, observer, service)
            total = first(db, """SELECT COUNT(*) AS n FROM knowledge k JOIN facts f ON f.id=k.fact
                                 WHERE k.realm=? AND k.region=? AND f.service=?
                                   AND f.kind IN ('lease','vote')""",
                          realm, observer, service)["n"]
            if fresh["incorporated_count"] != total:
                return _pending("index_dependency_missing", meter, route)
        except ProofInvalid:
            return _pending("index_damaged", meter, route)
    try:
        result = _adjudicate(db, realm, observer, service, moment, quorum, meter)
    except ProofInvalid as error:
        return _pending(str(error), meter, route)
    result["proof"] = {
        "route": route, "facts_read": meter.reads, "budget": budget,
        "fence_evidence": _fence_evidence(db, realm, observer, service, result)}
    return result


def _fence_evidence(db, realm, observer, service, result):
    """The proof carries both the raw fence majority and the de-equivocated effective majority."""
    if result["status"] == "authority_evidence_gap" or result.get("fence", 0) == 0:
        return {"fence_epoch": result.get("fence", 0), "raw_majority": {}, "effective_majority": {}}
    fence = result["fence"]
    evidence = {"fence_epoch": fence, "raw_majority": {}, "effective_majority": {}}
    for row in db.execute("""SELECT lease,signers,vote_facts FROM auth_proposals
                             WHERE realm=? AND observer=? AND service=? AND epoch=?""",
                          (realm, observer, service, fence)):
        lease = row["lease"]
        evidence["raw_majority"][lease] = {
            "signers": json.loads(row["signers"]), "vote_facts": json.loads(row["vote_facts"])}
    evidence["effective_majority"] = result.get("candidates", {})
    return evidence


def _snapshot_index(db, realm, observer, service):
    tables = {}
    for table in ("auth_summary", "auth_incorporated", "auth_proposals", "auth_choices",
                  "auth_gaps", "auth_epochs"):
        rows = db.execute(
            f"SELECT * FROM {table} WHERE realm=? AND observer=? AND service=?",
            (realm, observer, service)).fetchall()
        if table == "auth_summary":
            # fence_epoch is clock-dependent and only materialized during adjudication; it is not
            # part of the history-derived evidence, so exclude it from the equality comparison.
            tables[table] = sorted(
                (tuple(v for k, v in dict(row).items() if k != "fence_epoch") for row in rows),
                key=lambda item: packed(list(item)))
        else:
            tables[table] = sorted((tuple(row) for row in rows),
                                   key=lambda item: packed(list(item)))
    return tables


def verify_authority_index(db, realm, observer, service, budget=None):
    """Independent recomputation: rebuild from raw text and compare every derived qualification fact."""
    label(service)
    charter = window(db, realm, observer)
    before = _snapshot_index(db, realm, observer, service)
    meter = Meter(budget)
    try:
        rebuilt = rebuild_authority(db, realm, observer, service, meter)
    except ProofInvalid:
        return {"status": REBUILD_PENDING, "reason": "history_exceeds_window",
                "facts_read": meter.reads}
    # Materialize the clock-dependent fence on the rebuilt index under the current moment.
    _adjudicate(db, realm, observer, service, charter["moment"], charter["quorum"], Meter())
    after = _snapshot_index(db, realm, observer, service)
    reference = verdict(visible(db, realm, observer, service), service,
                        charter["moment"], charter["quorum"])
    proven = prove_authority(db, realm, observer, service)
    verdicts_match = {k: v for k, v in proven.items() if k != "proof"} == reference
    derived_match = before == after
    return {
        "status": "authority_proof_verified" if derived_match and verdicts_match
        else "authority_proof_diverged",
        "facts_read": meter.reads, "derived_facts_match": derived_match,
        "verdicts_match": verdicts_match,
        "summary": {"incorporated_count": rebuilt["incorporated_count"],
                    "peak_epoch": rebuilt["peak_epoch"], "fence_epoch": rebuilt["fence_epoch"]}}


def check(db, event, realm, observer, service):
    charter = window(db, realm, observer)
    service = label(service)
    return prove_authority(db, realm, observer, service, charter["moment"], charter["quorum"])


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
    if any(f["origin"] == region and f["kind"] == "vote" and f["body"]["lease"] == proposal
           for f in seen.values()):
        return {"status": "duplicate_endorsement"}
    return {"status": "endorsement_recorded",
            **add_fact(db, event, realm, region, "vote", target["service"], {"lease": proposal})}


def verdict(view, service, moment, quorum):
    """Reference route: rebuild the verdict from the full visible raw text on every call."""
    proposals = {f["id"]: f["body"] for f in view.values()
                 if f["service"] == service and f["kind"] == "lease"}
    missing = {fact["body"]["lease"] for fact in view.values()
               if fact["service"] == service and fact["kind"] == "vote"
               and fact["body"]["lease"] not in proposals}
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
    certified = {key for key, p in proposals.items()
                 if p["start"] <= moment and len(by_proposal[key]) >= quorum}
    if not certified:
        return {"status": "no_quorum", "fence": 0}
    fence = max(proposals[key]["epoch"] for key in certified)
    equivocators = {signer for (epoch, signer), choices in by_signer.items()
                    if epoch == fence and len(choices) > 1}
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


def authorizes(view, charter, service, lease, owner):
    label(lease)
    label(owner)
    result = verdict(view, service, charter["moment"], charter["quorum"])
    return result["status"] == "owned" and (result["lease"], result["owner"]) == (lease, owner)


def authorizes_proven(db, realm, observer, service, lease, owner):
    """Publication gate backed by the incremental authority proof rather than a full rescan."""
    label(lease)
    label(owner)
    charter = window(db, realm, observer)
    result = prove_authority(db, realm, observer, label(service),
                             charter["moment"], charter["quorum"])
    return result["status"] == "owned" and (result["lease"], result["owner"]) == (lease, owner)
