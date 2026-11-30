import unittest

from service_merge import advertisements, replicas
from service_merge.store import LedgerError

from support import Desk


class BatchRetirementWitnessTest(Desk, unittest.TestCase):
    """A batch witness is one fact that declares one region's explicit tomb set.

    Each region still casts at most one vote per tomb, and the two retirement
    promises -- per-tomb majorities and a common frontier majority -- stay
    distinct and are never unions of one another.
    """

    def _two_heads(self):
        self.activate()
        self.announce("original")
        self.assertEqual(self.withdraw("t1", ["original"])["status"], "withdrawal_recorded")
        self.assertEqual(self.withdraw("t2", ["original"])["status"], "withdrawal_recorded")

    def _split_witnesses(self):
        """t1 is seen whole by east+west, t2 by west+north; only west sees both."""
        self._two_heads()
        self.transfer("all-to-west", "east", "west")
        west = self.do("west-batch", "regional", "witness-batch", region="west", tombs=["t1", "t2"])
        self.assertEqual(west["status"], "withdrawal_batch_witnessed")
        self.transfer("west-batch-to-east", "west", "east", [west["fact"]])
        self.assertEqual(self.witness("east-t1", "east", "t1")["status"], "withdrawal_witnessed")
        self.transfer("t2-to-north", "east", "north", ["active", "original", "t2"])
        north = self.do("north-batch", "regional", "witness-batch", region="north", tombs=["t2"])
        self.assertEqual(north["status"], "withdrawal_batch_witnessed")
        self.transfer("north-batch-to-east", "north", "east", [north["fact"]])
        return west, north

    def test_batch_is_one_fact_and_one_vote_per_tomb_not_a_multiplied_headcount(self):
        self._two_heads()
        self.transfer("all-to-west", "east", "west")
        batch = self.do("west-batch", "regional", "witness-batch", region="west", tombs=["t1", "t2"])
        self.assertEqual(batch["status"], "withdrawal_batch_witnessed")
        self.transfer("batch-to-east", "west", "east", [batch["fact"]])

        view = replicas.visible(self.db, "harbors", "east")
        self.assertEqual(replicas.dependencies(view[batch["fact"]]), ["t1", "t2"])
        signed = advertisements.witnesses(view, ["t1", "t2"])
        self.assertEqual(signed, {"t1": {"west": batch["fact"]}, "t2": {"west": batch["fact"]}})

        seen = self.inspect("single-region-batch")
        # One batch cannot become two votes: each tomb still counts west once.
        self.assertEqual(seen["tombstones"], {"t1": ["west"], "t2": ["west"]})
        self.assertEqual(seen["common"], ["west"])
        self.assertEqual(seen["confirmations"], {"per-tomb": False, "common-frontier": False})
        self.assertEqual(seen["status"], "withdrawal_unconfirmed")
        blocked = self.announce("restore", restore=["t1", "t2"])
        self.assertEqual(blocked["status"], "retirement_unconfirmed")
        self.assertEqual(blocked["tombstones"], ["t1", "t2"])

    def test_split_per_tomb_majorities_do_not_become_a_common_frontier_majority(self):
        west, north = self._split_witnesses()
        seen = self.inspect("split")
        self.assertEqual(seen["tombstones"], {"t1": ["east", "west"], "t2": ["north", "west"]})
        self.assertEqual(seen["common"], ["west"])
        self.assertEqual(seen["confirmations"], {"per-tomb": True, "common-frontier": False})
        self.assertEqual(seen["status"], "retired")

        # Same A/B/C evidence: per-tomb majorities exist but only B is shared.
        common = self.announce("common-frontier", restore=["t1", "t2"], confirmation="common-frontier")
        self.assertEqual(common["status"], "common_frontier_unconfirmed")
        self.assertEqual(common["common"], ["west"])
        self.assertEqual(common["tombstones"], ["t1", "t2"])

        # The independent per-tomb promise is enough to retire and reinstate.
        restored = self.announce("restored", restore=["t1", "t2"])
        self.assertEqual(restored["status"], "reinstated")
        self.assertEqual(self.reconcile("published")["view"]["records"][0]["sources"], ["restored"])

    def test_batch_dependency_keeps_causal_gap_until_tomb_ancestor_arrives(self):
        self._two_heads()
        self.assertEqual(self.witness("east-t1", "east", "t1")["status"], "withdrawal_witnessed")
        self.transfer("all-to-west", "east", "west")
        batch = self.do("west-batch", "regional", "witness-batch", region="west", tombs=["t1", "t2"])
        self.assertEqual(batch["status"], "withdrawal_batch_witnessed")

        # North is authorized but receives the batch before the tomb's ancestor ad.
        self.transfer("authority-to-north", "east", "north", ["active", "active-east-v"])
        first = self.transfer("batch-first", "west", "north", [batch["fact"]])
        self.assertEqual(first["causal_gaps"], ["t1", "t2"])
        self.transfer("tombs-to-north", "east", "north", ["t1", "t2"])
        frontier = self.do("gap-frontier", "regional", "frontier", observer="north")
        self.assertEqual(frontier["causal_gaps"], ["original"])

        blocked = self.announce("early-restore", region="north", restore=["t1", "t2"])
        self.assertEqual(blocked["status"], "causal_gap")
        self.assertEqual(blocked["missing"], ["original"])
        self.assertEqual(self.reconcile("blocked-edition", observer="north")["view"]["records"], [])

        # A batch summary alone cannot reinstate; the ancestor must arrive.
        self.transfer("ancestor-to-north", "east", "north", ["original"])
        waiting = self.announce("needs-witnesses", region="north", restore=["t1", "t2"])
        self.assertEqual(waiting["status"], "retirement_unconfirmed")

        self.transfer("east-proof-to-north", "east", "north", ["east-t1"])
        northed = self.do("north-batch", "regional", "witness-batch", region="north", tombs=["t2"])
        self.assertEqual(northed["status"], "withdrawal_batch_witnessed")
        recovered = self.announce("recovered", region="north", restore=["t1", "t2"])
        self.assertEqual(recovered["status"], "reinstated")
        self.assertEqual(self.reconcile("recovered-edition", observer="north")["view"]["records"][0]["sources"],
                         ["recovered"])

    def test_new_tombstone_blocks_restored_service_and_old_batch_cannot_cover_it(self):
        self._split_witnesses()
        self.assertEqual(self.announce("restored", restore=["t1", "t2"])["status"], "reinstated")
        self.assertEqual(self.reconcile("before")["view"]["records"][0]["sources"], ["restored"])

        self.assertEqual(self.withdraw("t3", ["restored"])["status"], "withdrawal_recorded")
        seen = self.inspect("after-new-tomb")
        self.assertEqual(seen["tombstones"], {"t3": []})
        self.assertEqual(seen["confirmations"], {"per-tomb": False, "common-frontier": False})
        self.assertNotEqual(seen["status"], "live")
        self.assertEqual(seen["status"], "withdrawal_unconfirmed")
        self.assertEqual(self.reconcile("blocked")["view"]["records"], [])

        stale = self.announce("stale", restore=["t1", "t2"])
        self.assertEqual(stale["status"], "wrong_tombstone_frontier")
        self.assertEqual(stale["expected"], ["t3"])
        pending = self.announce("borrow", restore=["t3"])
        self.assertEqual(pending["status"], "retirement_unconfirmed")
        self.assertEqual(pending["tombstones"], ["t3"])

        view = replicas.visible(self.db, "harbors", "east")
        batch = next(fact for fact in view.values()
                     if fact["kind"] == advertisements.BATCH and fact["origin"] == "west")
        self.assertEqual(batch["body"]["tombs"], ["t1", "t2"])
        self.assertEqual(advertisements.witnesses(view, ["t3"]), {"t3": {}})

    def test_common_frontier_commitment_succeeds_only_with_shared_batch_proofs(self):
        self._two_heads()
        self.transfer("all-to-west", "east", "west")
        east = self.do("east-both", "regional", "witness-batch", region="east", tombs=["t1", "t2"])
        west = self.do("west-both", "regional", "witness-batch", region="west", tombs=["t1", "t2"])
        self.assertEqual(east["status"], "withdrawal_batch_witnessed")
        self.assertEqual(west["status"], "withdrawal_batch_witnessed")
        self.transfer("west-batches-to-east", "west", "east", [west["fact"]])

        seen = self.inspect("shared")
        self.assertEqual(seen["common"], ["east", "west"])
        self.assertEqual(seen["confirmations"], {"per-tomb": True, "common-frontier": True})

        result = self.announce("shared-restore", restore=["t1", "t2"], confirmation="common-frontier")
        self.assertEqual(result["status"], "reinstated")
        view = replicas.visible(self.db, "harbors", "east")
        restored = view[result["fact"]]
        self.assertEqual(restored["body"]["confirmation"], "common-frontier")
        self.assertEqual(restored["body"]["proofs"], sorted([east["fact"], west["fact"]]))
        # Both batch proofs must travel with the reinstatement as causal deps.
        self.assertEqual(replicas.dependencies(restored), ["active", *restored["body"]["proofs"]])
        self.assertEqual(replicas.missing_ancestor(view, [result["fact"]]), [])

    def test_uncovered_parallel_head_blocks_batch_restoration_old_batch_stays_scoped(self):
        self.activate()
        self.announce("original")
        self.transfer("sync-west", "east", "west")
        self.withdraw("t1", ["original"])

        # West never saw t1, so it advertises a parallel head without a fence.
        self.assertEqual(self.announce("sibling", region="west", address="west-side")["status"], "advertised")
        self.transfer("sibling-to-east", "west", "east", ["sibling"])
        blocked = self.inspect("uncovered")
        self.assertEqual(blocked["status"], "withdrawal_conflict")
        self.assertEqual(blocked["uncovered"], ["sibling"])

        self.transfer("t1-to-north", "east", "north", ["active", "original", "t1"])
        east = self.do("east-t1", "regional", "witness-batch", region="east", tombs=["t1"])
        north = self.do("north-t1", "regional", "witness-batch", region="north", tombs=["t1"])
        self.transfer("north-t1-to-east", "north", "east", [north["fact"]])
        self.assertEqual(east["status"], "withdrawal_batch_witnessed")
        conflict = self.announce("restore-t1", restore=["t1"])
        self.assertEqual(conflict["status"], "unresolved_withdrawal_conflict")
        self.assertEqual(conflict["uncovered"], ["sibling"])
        self.assertEqual(self.reconcile("still-blocked")["view"]["records"], [])

        # Withdrawing the parallel head adds a new tomb the old batch cannot cover.
        self.assertEqual(self.withdraw("t2", ["sibling"])["status"], "withdrawal_recorded")
        stale = self.announce("restore-old", restore=["t1"])
        self.assertEqual(stale, {"status": "wrong_tombstone_frontier", "expected": ["t1", "t2"]})
        self.assertEqual(self.reconcile("old-batch-scope")["view"]["records"], [])

    def test_batch_declares_only_known_tombs_with_complete_ancestry(self):
        self.activate()
        self.announce("original")
        self.withdraw("t1", ["original"])

        unseen = self.do("unknown-batch", "regional", "witness-batch", region="west", tombs=["t1"])
        self.assertEqual(unseen, {"status": "withdrawal_unseen", "missing": ["t1"]})
        with self.assertRaisesRegex(LedgerError, "up to 32"):
            self.do("too-many", "regional", "witness-batch", region="east", tombs=[f"t-{i}" for i in range(33)])
        with self.assertRaisesRegex(LedgerError, "at least one"):
            self.do("empty", "regional", "witness-batch", region="east", tombs=[])

        # West holds the lease and the tomb but not the tomb's ancestor ad.
        self.transfer("lease-to-west", "east", "west", ["active"])
        self.transfer("tomb-to-west", "east", "west", ["t1"])
        gapped = self.do("gapped-batch", "regional", "witness-batch", region="west", tombs=["t1"])
        self.assertEqual(gapped, {"status": "causal_gap", "missing": ["original"]})

        self.transfer("ancestor-to-west", "east", "west", ["original"])
        known = self.do("known-batch", "regional", "witness-batch", region="west", tombs=["t1"])
        self.assertEqual(known["status"], "withdrawal_batch_witnessed")

        # A single witness and a batch from the same region are the same vote.
        self.assertEqual(self.do("east-batch", "regional", "witness-batch", region="east",
                                 tombs=["t1"])["status"], "withdrawal_batch_witnessed")
        self.assertEqual(self.witness("east-again", "east", "t1"), reports_duplicate("t1"))
        self.assertEqual(self.do("east-batch-again", "regional", "witness-batch", region="east",
                                 tombs=["t1"])["status"], "duplicate_witness")

    def test_batch_accepts_thirty_two_tombs_as_one_fact(self):
        self._two_heads()
        names = [f"t-{index:02d}" for index in range(30)]
        for name in names:
            self.assertEqual(self.withdraw(name, ["original"])["status"], "withdrawal_recorded")
        self.transfer("everything-to-west", "east", "west")

        batch = self.do("batch-32", "regional", "witness-batch", region="west",
                        tombs=["t1", "t2"] + names)
        self.assertEqual(batch["status"], "withdrawal_batch_witnessed")
        view = replicas.visible(self.db, "harbors", "west")
        self.assertEqual(replicas.dependencies(view[batch["fact"]]), sorted(["t1", "t2"] + names))
        signed = advertisements.witnesses(view, ["t1", "t2"] + names)
        self.assertEqual(len(signed), 32)
        self.assertTrue(all(signers == {"west": batch["fact"]} for signers in signed.values()))

        with self.assertRaisesRegex(LedgerError, "up to 32"):
            self.do("batch-33", "regional", "witness-batch", region="east",
                    tombs=["t1", "t2"] + names + ["t-32"])

    def test_same_region_counts_once_across_single_and_batch_facts(self):
        view = {
            "a0": {"origin": "east", "kind": "witness", "body": {"tomb": "t1"}},
            "a1": {"origin": "east", "kind": advertisements.BATCH, "body": {"tombs": ["t1", "t2"]}},
            "b0": {"origin": "west", "kind": advertisements.BATCH, "body": {"tombs": ["t1", "t2"]}},
            "c0": {"origin": "north", "kind": "witness", "body": {"tomb": "t2"}},
        }
        signed = advertisements.witnesses(view, ["t1", "t2"])
        # East's single and batch facts collapse to one vote per tomb (min fact).
        self.assertEqual(signed, {"t1": {"east": "a0", "west": "b0"},
                                  "t2": {"east": "a1", "west": "b0", "north": "c0"}})
        self.assertEqual(len(signed["t2"]), 3)
        # Every region here covers both tombs, so the shared frontier is east+west.
        self.assertEqual(advertisements.common_witnesses(signed), ["east", "west"])
        self.assertEqual(advertisements.common_witnesses({"t1": {"east": "x"}, "t2": {"east": "y"}}), ["east"])


def reports_duplicate(tomb):
    return {"status": "duplicate_witness"}


if __name__ == "__main__":
    unittest.main()
