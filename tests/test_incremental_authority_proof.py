import json
import tempfile
import unittest
from pathlib import Path

from service_merge import leases
from service_merge.journal import audit
from service_merge.replicas import add_fact
from service_merge.store import open_ledger, packed

from support import command

REALM = "harbors"
SERVICE = "lantern"
REGIONS = ["east", "north", "west"]
# The task caps one observation window at 200 qualification-fact reads; mirror the engine's constant.
BUDGET = leases.DEFAULT_BUDGET


def make_ledger():
    tmp = tempfile.TemporaryDirectory()
    path = Path(tmp.name) / "authority.sqlite"
    db = open_ledger(path)
    return tmp, db, path


def fast_journal(db):
    # The ledger's durable rollback journal pays an fsync per write on this sandbox filesystem.
    # These are throwaway synthetic databases; an in-memory journal keeps the 50k-fact case about
    # proof work rather than disk flushing. Production callers keep open_ledger's default durability.
    db.execute("PRAGMA journal_mode=MEMORY")
    db.execute("PRAGMA synchronous=OFF")
    return db


class AuthorityProofFixture(unittest.TestCase):
    def setUp(self):
        self.tmp, self.db, self.path = make_ledger()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.db.close)
        command(self.db, "realm", "leases", "realm", realm=REALM, regions=REGIONS)

    def do(self, uid, lane, verb, **data):
        return command(self.db, uid, lane, verb, **({"realm": REALM} | data))

    def propose(self, uid, region, owner, epoch, start=0, end=100, service=SERVICE):
        result = self.do(uid, "leases", "propose", region=region, service=service,
                         owner=owner, epoch=epoch, start=start, end=end)
        self.assertEqual(result["status"], "lease_proposed")
        return result

    def vote(self, uid, region, proposal):
        result = self.do(uid, "leases", "vote", region=region, proposal=proposal)
        self.assertEqual(result["status"], "endorsement_recorded")
        return result

    def transfer(self, uid, source, destination, facts):
        return self.do(uid, "regional", "exchange", source=source, destination=destination, facts=facts)

    def advance(self, uid, moment):
        return self.do(uid, "leases", "advance", moment=moment)

    def check(self, uid, observer="east", **kwargs):
        return self.do(uid, "leases", "check", observer=observer, service=SERVICE, **kwargs)

    def prove(self, observer="east", **kwargs):
        return leases.prove_authority(self.db, REALM, observer, SERVICE, **kwargs)

    def two_region_majority(self, uid, region, owner, epoch, start=0, end=100, observer="east"):
        """A proposal voted by its origin and north; north's vote is fed back to the origin.

        When the origin is not the observer, the whole raw majority (proposal plus both votes)
        is replicated to the observer so that observer actually holds the fence evidence.
        """
        lease = f"{uid}-lease"
        self.propose(lease, region, owner, epoch, start, end)
        self.transfer(f"{uid}-to-north", region, "north", [lease])
        self.vote(f"{uid}-{region}-v", region, lease)
        self.vote(f"{uid}-north-v", "north", lease)
        self.transfer(f"{uid}-feed", "north", region, [f"{uid}-north-v"])
        if region != observer:
            self.transfer(f"{uid}-observe-proposal", region, observer, [lease, f"{uid}-{region}-v"])
            self.transfer(f"{uid}-observe-north", "north", observer, [f"{uid}-north-v"])
        return lease


class MonotoneFenceTest(AuthorityProofFixture):
    def test_higher_epoch_losing_clean_majority_never_falls_back_to_lower_owner(self):
        low = self.two_region_majority("low", "east", "survey", 1, end=90)
        self.assertEqual(self.check("low-owned")["lease"], low)
        high = self.two_region_majority("high", "west", "pilot", 2, start=5, end=80)
        self.advance("start-high", 5)
        owned = self.check("high-owned")
        self.assertEqual(owned["status"], "owned")
        self.assertEqual(owned["lease"], high)
        self.assertEqual(owned["fence"], 2)
        proof = owned["proof"]
        self.assertEqual(proof["fence_evidence"]["fence_epoch"], 2)
        # The raw majority that formed the fence is retained separately from the clean set.
        self.assertEqual(proof["fence_evidence"]["raw_majority"][high]["signers"], ["north", "west"])
        self.assertEqual(proof["fence_evidence"]["effective_majority"][high], ["north", "west"])

        # B (north) casts a same-generation second vote: the raw majority still fences epoch 2,
        # but no proposal keeps a clean majority. A lower, still-unexpired owner must not return.
        rival = "rival-lease"
        self.propose(rival, "west", "pilot", 2, start=5, end=80)
        self.transfer("rival-to-north", "west", "north", [rival])
        self.vote("rival-west-v", "west", rival)
        self.vote("rival-north-v", "north", rival)
        self.transfer("rival-feed", "north", "west", ["rival-north-v"])
        # Bring the parallel proposal and both equivocating votes into the east observer's view.
        self.transfer("rival-to-east", "west", "east", [rival, "rival-west-v"])
        self.transfer("rival-north-to-east", "north", "east", ["rival-north-v"])
        conflict = self.check("equivocated")
        self.assertEqual(conflict["status"], "ownership_conflict")
        self.assertEqual(conflict["fence"], 2)
        self.assertEqual(conflict["equivocators"], ["north", "west"])
        self.assertEqual(conflict["candidates"], {high: [], rival: []})
        evidence = conflict["proof"]["fence_evidence"]
        self.assertEqual(sorted(evidence["raw_majority"]), [high, rival])
        self.assertTrue(all(set(v["signers"]) == {"north", "west"}
                            for v in evidence["raw_majority"].values()))
        self.assertEqual(evidence["effective_majority"], {high: [], rival: []})

        # Even past the disputed epoch's end the fence stays at epoch 2: conflict (not expiry and
        # never a fallback) keeps the epoch-1 owner retired. The reference verdict checks the clean
        # majority before expiry, so an unresolved equivocation remains ownership_conflict.
        self.advance("past-high-end", 80)
        expired = self.check("expired")
        self.assertEqual(expired["status"], "ownership_conflict")
        self.assertEqual(expired["fence"], 2)
        self.assertNotEqual(expired.get("lease"), low)


class EvidenceGapTest(AuthorityProofFixture):
    def test_out_of_order_vote_keeps_gap_until_proposal_arrives_then_joins_epoch(self):
        low = self.two_region_majority("low", "east", "survey", 1)
        # North sees a vote before its proposal (arrival order must not pick an epoch for it).
        self.propose("late-proposal", "north", "pilot", 2, start=0, end=100)
        self.vote("late-vote", "north", "late-proposal")
        gap = self.transfer("vote-only", "north", "east", ["late-vote"])
        self.assertEqual(gap["causal_gaps"], ["late-proposal"])
        blocked = self.check("blocked")
        self.assertEqual(blocked["status"], "authority_evidence_gap")
        self.assertEqual(blocked["missing"], ["late-proposal"])
        gap_rows = self.db.execute("SELECT lease,vote_facts FROM auth_gaps WHERE realm=? AND observer='east'",
                                   (REALM,)).fetchall()
        self.assertEqual([(r["lease"], json.loads(r["vote_facts"])) for r in gap_rows],
                         [("late-proposal", ["late-vote"])])

        # Back-filling the proposal folds the waiting vote into the correct generation in the
        # same exchange transaction; authority is decided from evidence, not arrival order.
        self.transfer("fill-proposal", "north", "east", ["late-proposal"])
        self.assertEqual(self.check("still-low")["lease"], low)
        no_gaps = self.db.execute("SELECT COUNT(*) FROM auth_gaps WHERE observer='east'").fetchone()[0]
        self.assertEqual(no_gaps, 0)
        derived = self.db.execute("SELECT signers FROM auth_proposals WHERE lease='late-proposal' AND observer='east'"
                                  ).fetchone()
        self.assertEqual(json.loads(derived["signers"]), ["north"])
        choice = self.db.execute("SELECT leases FROM auth_choices WHERE epoch=2 AND signer='north' AND observer='east'"
                                 ).fetchone()
        self.assertEqual(json.loads(choice["leases"]), ["late-proposal"])

    def test_database_index_does_not_cover_gap_by_last_write_wins(self):
        # Two parallel votes from different regions, both missing ancestors: updating by arrival
        # order would keep only the latest. The gap set must retain both vote facts.
        self.propose("p-one", "north", "a", 3)
        self.propose("p-two", "west", "b", 3)
        self.vote("v-one", "north", "p-one")
        self.vote("v-two", "west", "p-two")
        self.transfer("gap-one", "north", "east", ["v-one"])
        self.transfer("gap-two", "west", "east", ["v-two"])
        blocked = self.check("both-missing")
        self.assertEqual(blocked["status"], "authority_evidence_gap")
        self.assertEqual(blocked["missing"], ["p-one", "p-two"])


class SameTransactionTest(AuthorityProofFixture):
    def test_exchange_updates_proof_in_same_transaction_and_next_check_conflicts(self):
        high = self.two_region_majority("high", "west", "pilot", 2, start=0, end=100)
        self.assertEqual(self.check("publishable")["lease"], high)
        rival = "rival-lease"
        self.propose(rival, "west", "pilot", 2)
        self.transfer("rival-to-north", "west", "north", [rival])
        self.vote("rival-west", "west", rival)
        self.vote("rival-north", "north", rival)
        self.transfer("rival-feed", "north", "west", ["rival-north"])
        # The equivocating votes reach east via anti-entropy; the derived index update is part of
        # the exchange transaction, so the very next check is a conflict, never a rollback.
        self.transfer("double-vote-arrives", "west", "east",
                      [rival, "rival-west"])
        self.transfer("north-vote-arrives", "north", "east", ["rival-north"])
        result = self.check("after-arrival")
        self.assertEqual(result["status"], "ownership_conflict")
        self.assertEqual(result["fence"], 2)
        incorporated = self.db.execute(
            "SELECT COUNT(*) FROM auth_incorporated WHERE observer='east' AND fact IN ('rival-north','rival-west')"
        ).fetchone()[0]
        self.assertEqual(incorporated, 2)

    def test_maintenance_failure_rolls_back_the_knowledge_import(self):
        high = self.two_region_majority("high", "west", "pilot", 2)
        # A new equivocating vote exists at west; corrupt the derived index first. The exchange's
        # maintenance must then fail its transaction instead of importing raw knowledge while a
        # stale proof still authorizes the old owner.
        rival = "rival-lease"
        self.propose(rival, "west", "pilot", 2)
        self.transfer("rival-to-north", "west", "north", [rival])
        self.vote("rival-west", "west", rival)
        self.vote("rival-north", "north", rival)
    def test_maintenance_failure_rolls_back_the_knowledge_import(self):
        # East holds a vote whose proposal is still missing (an authority evidence gap).
        self.propose("later", "north", "pilot", 3)
        self.vote("later-vote", "north", "later")
        self.transfer("vote-only", "north", "east", ["later-vote"])
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM auth_gaps WHERE observer='east' AND lease='later'")
            .fetchone()[0], 1)
        # Damage the index: the gap vote's knowledge row disappears while the derived gap still
        # references it. Back-filling the proposal folds that vote and the knowledge check raises.
        self.db.execute("DELETE FROM knowledge WHERE region='east' AND fact='later-vote'")
        before = self.db.execute("SELECT COUNT(*) FROM knowledge WHERE region='east'").fetchone()[0]
        with self.assertRaises(Exception):
            self.transfer("fill-proposal", "north", "east", ["later"])
        after = self.db.execute("SELECT COUNT(*) FROM knowledge WHERE region='east'").fetchone()[0]
        # The whole exchange (knowledge import plus proof maintenance) rolled back atomically.
        self.assertEqual(before, after)
        self.assertFalse(leases.authorizes_proven(self.db, REALM, "east", SERVICE, "later", "pilot"))


class ClockBoundaryTest(AuthorityProofFixture):
    def test_new_vote_and_clock_boundaries_change_current_authority_immediately(self):
        future = self.two_region_majority("future", "east", "survey", 2, start=10, end=20)
        self.advance("zero", 0)
        # Not started yet: the established raw majority is recorded but the epoch is not in force.
        self.assertEqual(self.check("not-started")["status"], "no_quorum")
        self.advance("at-start", 10)
        self.assertEqual(self.check("at-start-check")["lease"], future)
        self.advance("at-end", 20)
        self.assertEqual(self.check("at-end-check")["status"], "ownership_expired")
        # A fresh endorsement after expiry changes nothing about the fence but a new clean epoch 3
        # proposal immediately re-authorizes without any history rescan.
        newer = self.two_region_majority("newer", "east", "survey", 3, start=20, end=40)
        self.assertEqual(self.check("new-owner")["lease"], newer)


class BoundedProofWorkTest(AuthorityProofFixture):
    def _busy_service_history(self, proposals):
        # 2*proposals raw facts all belonging to the SAME service, only the last epoch wins a
        # majority (quorum 2), mirroring 50k historical facts with one newly arriving vote.
        for index in range(1, proposals + 1):
            add_fact(self.db, f"old-lease-{index}", REALM, "east", "lease", SERVICE,
                     {"owner": "survey", "epoch": index, "start": 0, "end": 10**9})
            add_fact(self.db, f"old-vote-{index}", REALM, "east", "vote", SERVICE,
                     {"lease": f"old-lease-{index}"})
        last = proposals + 1
        add_fact(self.db, "win-lease", REALM, "east", "lease", SERVICE,
                 {"owner": "survey", "epoch": last, "start": 0, "end": 10**9})
        add_fact(self.db, "win-east-vote", REALM, "east", "vote", SERVICE, {"lease": "win-lease"})
        add_fact(self.db, "win-north-vote", REALM, "north", "vote", SERVICE, {"lease": "win-lease"})
        self.db.execute("INSERT INTO knowledge VALUES (?,?,?)", (REALM, "east", "win-north-vote"))
        return last

    def test_full_scan_waits_for_rebuild_window_while_incremental_proof_finishes_now(self):
        fast_journal(self.db)
        history = 25000  # 50,000 lease/vote facts on one observed service
        with self.db:  # single transaction for the bulk synthetic history
            last_epoch = self._busy_service_history(history)
        total_facts = self.db.execute(
            "SELECT COUNT(*) FROM knowledge k JOIN facts f ON f.id=k.fact "
            "WHERE k.region='east' AND f.service=? AND f.kind IN ('lease','vote')", (SERVICE,)).fetchone()[0]
        # 50,000 historical lease/vote facts plus the winning epoch's lease and two votes.
        self.assertEqual(total_facts, 50003)

        # Initialization is allowed one full scan, but the bounded observation window is not it.
        blocked = self.prove(route="full", budget=BUDGET)
        self.assertEqual(blocked["status"], leases.REBUILD_PENDING)
        self.assertEqual(blocked["reason"], "history_exceeds_window")
        self.assertGreater(blocked["facts_read"], BUDGET)
        # The exhausted rebuild returned no verdict and rolled back rather than leaving a
        # half-built proof. Authority is never granted from the failed window itself.
        self.assertNotIn("lease", blocked)
        self.assertEqual(blocked["route"], "full")

        # An independent rebuild window (no read cap) constructs the complete proof once.
        rebuilt = self.prove(route="full")
        self.assertEqual(rebuilt["status"], "owned")
        self.assertEqual(rebuilt["fence"], last_epoch)
        self.assertGreater(rebuilt["proof"]["facts_read"], BUDGET)

        # Subsequent windows only touch one genuinely new fact (a third region's endorsement)
        # plus the small fence evidence: the current authority verdict completes inside the
        # 200-fact window despite 50k historical facts.
        add_fact(self.db, "fresh-vote", REALM, "west", "vote", SERVICE, {"lease": "win-lease"})
        self.db.execute("INSERT INTO knowledge VALUES (?,?,?)", (REALM, "east", "fresh-vote"))
        incremental = self.prove(route="incremental", budget=BUDGET)
        self.assertEqual(incremental["status"], "owned")
        self.assertLessEqual(incremental["proof"]["facts_read"], BUDGET)
        self.assertLess(incremental["proof"]["facts_read"], 50)

    def test_absent_index_is_reported_not_silently_rebuilt_inside_window(self):
        self.two_region_majority("high", "east", "survey", 1)
        self.db.execute("DELETE FROM auth_summary WHERE observer='east'")
        pending = self.prove(route="incremental", budget=BUDGET)
        self.assertEqual(pending["status"], leases.REBUILD_PENDING)
        self.assertEqual(pending["reason"], "index_absent")


class IndexIntegrityTest(AuthorityProofFixture):
    def test_damaged_or_stale_index_withholds_authority_until_explicit_rebuild(self):
        lease = self.two_region_majority("high", "east", "survey", 2)
        self.assertEqual(self.check("healthy")["lease"], lease)

        # Tamper with the derived raw-majority evidence directly.
        self.db.execute("UPDATE auth_proposals SET signers=? WHERE lease=? AND observer='east'",
                        (packed(["east"]), lease))
        damaged = self.prove(route="incremental", budget=BUDGET)
        self.assertEqual(damaged["status"], leases.REBUILD_PENDING)
        # The structural reason may vary; the contract is that no verdict is produced.
        self.assertNotIn("lease", damaged)
        # Publication must not use the stale cache.
        self.assertFalse(leases.authorizes_proven(self.db, REALM, "east", SERVICE, lease, "survey"))

        # An explicit rebuild from the untouched raw history restores a verifiable proof. The
        # monotone raw-majority peak is materialized immediately; the clock-dependent fence is
        # recomputed on the next adjudication.
        recovered = leases.rebuild_authority(self.db, REALM, "east", SERVICE)
        self.assertEqual(recovered["peak_epoch"], 2)
        self.assertEqual(self.check("recovered")["lease"], lease)

    def test_raw_text_tampering_is_detected_through_backing_fact_checks(self):
        lease = self.two_region_majority("high", "east", "survey", 2)
        self.db.execute("UPDATE facts SET body=? WHERE id=?",
                        (packed({"owner": "intruder", "epoch": 2, "start": 0, "end": 100}), lease))
        result = self.prove(route="incremental", budget=BUDGET)
        self.assertEqual(result["status"], leases.REBUILD_PENDING)
        self.assertIn("diverged", result["reason"])

    def test_independent_recomputation_matches_raw_history_and_reference_verdict(self):
        self.two_region_majority("one", "east", "survey", 1)
        rival = self.two_region_majority("two", "west", "pilot", 2, start=0, end=50)
        self.advance("now", 10)
        verification = leases.verify_authority_index(self.db, REALM, "east", SERVICE)
        self.assertEqual(verification["status"], "authority_proof_verified")
        self.assertTrue(verification["derived_facts_match"])
        self.assertTrue(verification["verdicts_match"])
        # The reference verdict (full in-memory rebuild from visible raw text) and the incremental
        # route agree field-for-field apart from the proof envelope.
        from service_merge.replicas import visible
        charter = self.db.execute("SELECT * FROM windows WHERE id=?", (REALM,)).fetchone()
        reference = leases.verdict(visible(self.db, REALM, "east", SERVICE), SERVICE,
                                   charter["moment"], charter["quorum"])
        proven = self.prove()
        self.assertEqual({k: v for k, v in proven.items() if k != "proof"}, reference)
        self.assertEqual(proven["lease"], rival)

    def test_equivocation_does_not_invalidate_independent_recomputation(self):
        self.two_region_majority("high", "west", "pilot", 2)
        self.propose("rival", "west", "pilot", 2)
        self.transfer("rival-to-north", "west", "north", ["rival"])
        self.vote("rv-w", "west", "rival")
        self.vote("rv-n", "north", "rival")
        self.transfer("rv-feed", "north", "west", ["rv-n"])
        self.transfer("to-east-w", "west", "east", ["rival", "rv-w"])
        self.transfer("to-east-n", "north", "east", ["rv-n"])
        verification = leases.verify_authority_index(self.db, REALM, "east", SERVICE)
        self.assertEqual(verification["status"], "authority_proof_verified")


class JournalReplayTest(AuthorityProofFixture):
    def test_audit_replays_incremental_proof_decisions_deterministically(self):
        self.two_region_majority("one", "east", "survey", 1)
        self.two_region_majority("two", "west", "pilot", 2, start=0, end=40)
        self.advance("clock", 5)
        self.check("audited-check")
        report = audit(self.db)
        self.assertTrue(report["verified"], report)
        self.assertEqual(report["mismatches"], [])

    def test_nine_region_realm_keeps_majority_and_bounded_reads(self):
        tmp, db, path = make_ledger()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(db.close)
        fast_journal(db)
        nine = ["r1", "r2", "r3", "r4", "r5", "r6", "r7", "r8", "r9"]
        command(db, "big-realm", "leases", "realm", realm="wide", regions=nine)
        command(db, "p", "leases", "propose", realm="wide", region="r1", service=SERVICE,
                owner="survey", epoch=1, start=0, end=100)
        for index, region in enumerate(nine[:5], start=1):
            if region != "r1":
                command(db, f"share-{region}", "regional", "exchange", realm="wide",
                        source="r1", destination=region, facts=["p"])
            command(db, f"v-{region}", "leases", "vote", realm="wide", region=region, proposal="p")
        for region in nine[1:5]:
            command(db, f"feed-{region}", "regional", "exchange", realm="wide",
                    source=region, destination="r1", facts=[f"v-{region}"])
        result = leases.prove_authority(db, "wide", "r1", SERVICE, budget=BUDGET)
        self.assertEqual(result["status"], "owned")
        self.assertLessEqual(result["proof"]["facts_read"], BUDGET)
        self.assertEqual(len(result["proof"]["fence_evidence"]["raw_majority"]["p"]["signers"]), 5)


if __name__ == "__main__":
    unittest.main()
