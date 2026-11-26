import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

from service_merge.journal import audit, ingest
from service_merge.store import LedgerError, open_ledger

from support import Desk, command


class LeaseAndReplicaTest(Desk, unittest.TestCase):
    def test_one_region_cannot_make_quorum_or_publish(self):
        self.propose()
        self.assertEqual(self.vote("other", "north")["status"], "proposal_unseen")
        self.vote("east", "east")
        self.assertEqual(self.vote("twice", "east")["status"], "duplicate_endorsement")
        self.assertEqual(self.check("no")["status"], "no_quorum")
        self.assertEqual(self.announce("not-owned")["status"], "lease_not_authorized")
        self.transfer("north-lease", "east", "north", ["active"])
        self.vote("vote-north", "north")
        self.transfer("return", "north", "east", ["vote-north"])
        self.assertEqual(self.announce("owned")["status"], "advertised")

    def test_local_quorums_freeze_after_equivocation_then_clean_epoch_recovers(self):
        result = self.fixtures(0)
        self.assertEqual(result[15]["view"]["records"][0]["address"], "east-copy")
        self.assertEqual(result[16]["view"]["records"][0]["address"], "west-copy")
        self.reopen()
        disputed = self.check("verify-ownership")
        self.assertEqual(disputed["status"], "ownership_conflict")
        self.assertEqual(disputed["equivocators"], ["north"])
        self.assertEqual(disputed["candidates"], {"east-lease": ["east"], "west-lease": ["west"]})
        self.assertEqual(result[19]["view"]["records"], [])
        self.assertEqual(self.lookup("no-signal")["status"], "alias_missing")
        recovery = self.fixtures(1, stop=9)[-1]
        self.assertEqual(recovery["view"]["services"]["lantern"]["authority"]["fence"], 2)
        self.assertEqual(recovery["view"]["records"][0]["sources"], ["dock-east"])
        self.assertEqual(self.lookup("new-signal")["canonical"], "harbors/lantern/beacon")
        self.assertEqual(self.announce("old-owner", lease="west-lease", owner="maps")["status"], "lease_not_authorized")
        self.assertTrue(audit(self.db)["verified"])

    def test_higher_epoch_expiry_does_not_reanimate_a_lower_grant(self):
        self.activate(end=90)
        self.announce("original")
        self.assertEqual(self.check("before")["lease"], "active")
        self.activate("short", epoch=2, start=5, end=10)
        self.assertEqual(self.check("future")["lease"], "active")
        self.do("start", "leases", "advance", moment=5)
        self.assertEqual(self.check("new")["lease"], "short")
        self.do("expiry", "leases", "advance", moment=10)
        self.assertEqual(self.do("back", "leases", "advance", moment=4)["status"], "clock_regression")
        self.assertEqual(self.check("expired")["status"], "ownership_expired")
        self.assertEqual(self.reconcile("no-fallback")["view"]["records"], [])

    def test_out_of_order_authority_evidence_is_gated_until_ancestor_arrives(self):
        self.activate()
        self.announce("original")
        self.propose("late-proposal", epoch=2, region="north")
        self.vote("late-vote", "north", "late-proposal")
        transfer = self.transfer("partial", "north", "east", ["late-vote"])
        self.assertEqual(transfer["causal_gaps"], ["late-proposal"])
        self.assertEqual(self.check("blocked-lease")["status"], "authority_evidence_gap")
        self.assertEqual(self.reconcile("blocked-edition")["view"]["records"], [])
        self.transfer("finished", "north", "east", ["late-proposal"])
        self.assertEqual(self.check("active-owner")["lease"], "active")
        self.assertTrue(self.reconcile("recovered")["view"]["records"])

    def test_exchange_frontier_keeps_received_holes_and_limits_batches(self):
        self.activate()
        for key in ("one", "two", "three"):
            self.announce(key)
        self.assertEqual(self.transfer("unknown", "north", "west", ["one"])["status"], "source_does_not_know")
        gap = self.transfer("skip", "east", "west", ["three"])
        self.assertEqual(gap["causal_gaps"], ["active"])
        first = self.do("frontier-one", "regional", "frontier", observer="west")
        self.assertEqual(first["channels"]["east"], {"prefix": 0, "beyond": [5]})
        batch = self.transfer("next-one", "east", "west", limit=1)
        self.assertEqual(batch["imported"], ["active"])
        self.assertEqual(batch["causal_gaps"], [])
        self.transfer("finish-anti-entropy", "east", "west")
        final = self.do("frontier-final", "regional", "frontier", observer="west")
        self.assertEqual(final["channels"]["east"], {"prefix": 5, "beyond": []})

    def test_parallel_regional_endorsements_have_one_dot(self):
        self.propose()
        start = Barrier(4)

        def record(index):
            with closing(open_ledger(self.path)) as db:
                start.wait(timeout=8)
                return command(db, f"race-{index}", "leases", "vote", realm="harbors", region="east", proposal="active")

        with ThreadPoolExecutor(max_workers=4) as pool:
            outcomes = list(pool.map(record, range(4)))
        self.assertEqual(sum(x["status"] == "endorsement_recorded" for x in outcomes), 1)
        self.assertEqual(sum(x["status"] == "duplicate_endorsement" for x in outcomes), 3)
        self.assertEqual([tuple(row) for row in self.db.execute("SELECT ordinal,kind FROM facts ORDER BY ordinal")],
                         [(1, "lease"), (2, "vote")])
        self.assertTrue(audit(self.db)["verified"])


class CatalogAndTombstoneTest(Desk, unittest.TestCase):
    def test_same_evidence_global_quarantine_or_qualified_publication(self):
        self.fixtures(0)
        self.fixtures(1, stop=10)
        self.reopen()
        unified = self.reconcile("one-channel")
        regional = self.reconcile("separate-channels", contract="harbor-only")
        slot = unified["view"]["services"]["lantern"]["slots"]["beacon"]
        self.assertEqual(slot, {"status": "split", "conflicts": {"harbors/lantern/beacon": ["dock-east", "dock-west"]}})
        self.assertEqual(unified["view"]["records"], [])
        self.assertEqual([r["canonical"] for r in regional["view"]["records"]],
                         ["harbors/lantern/beacon@east", "harbors/lantern/beacon@west"])
        self.assertEqual(self.lookup("unqualified", contract="harbor-only")["status"], "alias_missing")
        self.assertEqual(self.lookup("qualified", "signal@west", contract="harbor-only")["canonical"],
                         "harbors/lantern/beacon@west")
        self.assertEqual(self.lookup("history", revision=3)["canonical"], "harbors/lantern/beacon")
        self.assertTrue(audit(self.db)["verified"])

    def test_catalog_approval_is_independent_and_region_scoped(self):
        base = {"contract": "another", "publisher": "coord", "consumer": "dispatch", "agreed_consumer": "dispatch",
                "mode": "regional", "regions": ["east", "west"]}
        self.assertEqual(self.do("partial", "catalog", "charter", **(base | {"regional_approvals": ["east"]}))["status"],
                         "regional_approval_missing")
        self.assertEqual(self.do("self-approved", "catalog", "charter", **(base | {"publisher": "dispatch"}))["status"],
                         "consumer_approval_missing")
        self.assertEqual(self.reconcile("wrong-consumer", consumer="another")["status"], "consumer_mismatch")
        self.assertEqual(self.lookup("no-edition")["status"], "edition_missing")

    def test_identical_concurrent_data_coalesces_without_losing_source_regions(self):
        self.activate()
        self.transfer("to-west", "east", "west")
        self.announce("one", aliases=["signal", "beam"])
        self.announce("two", aliases=["beam", "signal"], region="west")
        self.transfer("from-west", "west", "east")
        edition = self.reconcile("both")["view"]
        self.assertEqual(len(edition["records"]), 1)
        self.assertEqual(edition["records"][0]["sources"], ["one", "two"])
        self.assertEqual(edition["records"][0]["source_regions"], ["east", "west"])
        self.assertEqual(self.announce("unknown-branch", parents=["lost"])["status"], "unknown_parent")
        self.announce("unified-head", parents=["one", "two"], address="merged-dock")
        self.assertEqual(self.reconcile("latest")["view"]["records"][0]["sources"], ["unified-head"])

    def test_alias_conflict_preserves_canonical_identities_and_historical_edition(self):
        self.activate()
        self.announce("first-ad")
        self.activate("other-lease", service="pilot")
        self.announce("added", service="pilot", lease="other-lease")
        merged = self.reconcile("merged")["view"]
        self.assertEqual(len(merged["records"]), 2)
        self.assertEqual(merged["alias_conflicts"], ["signal"])
        both = self.lookup("both")
        self.assertEqual(both["candidates"], ["harbors/lantern/beacon", "harbors/pilot/beacon"])
        self.announce("renamed", service="pilot", lease="other-lease", aliases=["pilot-help"], parents=["added"])
        self.assertEqual(self.reconcile("updated")["revision"], 2)
        self.assertEqual(self.reconcile("same")["status"], "unchanged")
        self.assertEqual(self.lookup("current")["canonical"], "harbors/lantern/beacon")
        self.assertEqual(self.lookup("historical", revision=1)["status"], "alias_contested")

    def test_tombstone_checks_ancestor_then_requires_each_frontier_quorum(self):
        self.fixtures(0)
        self.fixtures(1)
        early = self.fixtures(2, stop=8)
        self.assertEqual(early[3], {"status": "causal_gap", "missing": ["dock-east"]})
        self.assertEqual(early[6]["status"], "withdrawal_witnessed")
        self.reopen()
        stale = self.fixtures(2, start=8, stop=14)
        slot = stale[0]["view"]["services"]["lantern"]["slots"]["beacon"]
        self.assertEqual(slot["status"], "withdrawal_conflict")
        self.assertEqual(slot["uncovered"], ["dock-west"])
        self.assertEqual(stale[1]["status"], "unresolved_withdrawal_conflict")
        self.assertEqual(stale[-1], {"status": "retirement_unconfirmed", "tombstones": ["tomb-west"]})
        finished = self.fixtures(2, start=14)
        self.assertEqual(finished[2]["view"]["services"]["lantern"]["slots"]["beacon"]["status"], "retired")
        self.assertEqual(finished[3]["status"], "reinstated")
        self.assertEqual(finished[4]["view"]["records"][0]["canonical"], "harbors/lantern/beacon")
        self.assertEqual(finished[4]["view"]["records"][0]["address"], "recovered-lighthouse")
        self.assertTrue(audit(self.db)["verified"])

    def test_unseen_concurrent_tomb_reopens_fence_after_reinstatement(self):
        self.activate()
        self.announce("original")
        self.transfer("base-to-west", "east", "west")
        self.withdraw("east-tomb")
        self.withdraw("west-tomb", region="west")
        self.confirm_tomb("east-tomb")
        self.assertEqual(self.announce("reinstated", restore=["east-tomb"])["status"], "reinstated")
        self.assertEqual(self.reconcile("ready")["view"]["records"][0]["sources"], ["reinstated"])
        self.reopen()
        self.transfer("late-west", "west", "east", ["west-tomb"])
        self.assertEqual(self.inspect("reopened")["status"], "withdrawal_conflict")
        self.assertEqual(self.announce("wrong", restore=["east-tomb"])["status"], "wrong_tombstone_frontier")
        self.assertEqual(self.reconcile("block")["view"]["records"], [])
        self.assertEqual(self.lookup("old-edition", revision=1)["canonical"], "harbors/lantern/beacon")

    def test_derived_update_inherits_old_fence_and_new_withdrawal_subsumes_it(self):
        self.activate()
        self.announce("original")
        self.withdraw()
        self.assertEqual(self.inspect("unconfirmed")["status"], "withdrawal_unconfirmed")
        self.assertEqual(self.announce("blind")["status"], "reinstatement_required")
        self.confirm_tomb()
        self.announce("reinstated", restore=["tomb"])
        self.assertEqual(self.announce("successor", parents=["reinstated"])["status"], "advertised")
        self.withdraw("new-tomb", ["successor"])
        self.confirm_tomb("new-tomb")
        self.assertEqual(self.inspect("new-frontier")["tombstones"], {"new-tomb": ["east", "north"]})
        self.assertEqual(self.witness("double", "north", "new-tomb")["status"], "duplicate_witness")
        self.assertEqual(self.announce("fresh", restore=["new-tomb"])["status"], "reinstated")
        self.assertEqual(self.reconcile("snapshot")["view"]["records"][0]["sources"], ["fresh"])

    def test_owner_takeover_inherits_predecessor_tombstone_fence(self):
        self.activate()
        self.announce("original")
        original = self.reconcile("old-release")["view"]["records"][0]
        self.withdraw()
        self.confirm_tomb()
        self.activate("successor-lease", epoch=2, owner="pilot")
        self.assertEqual(self.check("next-owner")["owner"], "pilot")
        self.assertEqual(self.announce("blind-new-owner", lease="successor-lease", owner="pilot")["status"],
                         "reinstatement_required")
        self.assertEqual(self.announce("old-owner-restore", restore=["tomb"])["status"], "lease_not_authorized")
        self.assertFalse(self.reconcile("still-retired")["view"]["records"])
        self.assertEqual(self.announce("successor-ad", lease="successor-lease", owner="pilot",
                                       address="new-side", restore=["tomb"])["status"], "reinstated")
        new = self.reconcile("new-release")["view"]["records"][0]
        self.assertEqual(new["canonical"], original["canonical"])
        self.assertEqual(new["address"], "new-side")
        self.assertTrue(audit(self.db)["verified"])

    def test_reinstatement_frame_alone_cannot_bypass_missing_witness_proofs(self):
        self.activate()
        self.announce("original")
        self.withdraw()
        self.confirm_tomb()
        self.announce("reinstated", restore=["tomb"])
        self.transfer("only-reinstatement", "east", "west", ["reinstated"])
        incomplete = self.inspect("incomplete", observer="west")
        self.assertEqual(incomplete["status"], "causal_gap")
        self.assertIn("tomb-north-witness", incomplete["missing"])
        self.assertEqual(self.reconcile("blocked", observer="west")["view"]["records"], [])
        self.transfer("proof-closure", "east", "west")
        self.assertEqual(self.reconcile("ready", observer="west")["view"]["records"][0]["sources"], ["reinstated"])

    def test_antientropy_converges_canonical_records_after_different_arrival_orders(self):
        self.fixtures(0)
        self.fixtures(1)
        self.transfer("to-north", "east", "north", ["dock-west", "new-lease", "dock-east"])
        self.transfer("north-rest", "east", "north")
        self.transfer("west-rest", "east", "west")
        first = self.reconcile("after-east", "east", "harbor-only")["view"]
        for region in ("north", "west"):
            replica = self.reconcile(f"after-{region}", region, "harbor-only")["view"]
            self.assertEqual(replica["records"], first["records"])
            self.assertEqual(replica["services"], first["services"])

    def test_raw_fixture_replay_detects_projection_and_output_tampering(self):
        for part in (0, 1, 2):
            self.fixtures(part)
        result = audit(self.db)
        self.assertEqual(result, {"verified": True, "events": 54, "mismatches": [], "editions": 9, "facts": 20})
        self.fixtures(2)
        self.assertEqual(audit(self.db), result)
        self.db.execute("DELETE FROM alias_index WHERE alias='signal@east'")
        self.assertEqual(audit(self.db)["mismatches"], ["alias_index"])
        self.db.execute("UPDATE commands SET result='{}' WHERE position=18")
        self.assertEqual(audit(self.db), {"verified": False, "first_divergent_command": 18})

    def test_invalid_and_conflicting_commands_do_not_enter_the_journal(self):
        with self.assertRaisesRegex(LedgerError, "different command"):
            self.do("realm", "leases", "realm", regions=["east", "west", "north", "south"])
        with self.assertRaisesRegex(LedgerError, "duplicate JSON"):
            ingest(self.db, '{"receipt":"bogus","receipt":"again"}')
        with self.assertRaisesRegex(LedgerError, "unknown region"):
            self.transfer("other-realm", "east", "pacific")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM commands").fetchone()[0], 3)
        self.assertTrue(audit(self.db)["verified"])


if __name__ == "__main__":
    unittest.main()
