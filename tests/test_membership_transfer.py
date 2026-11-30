import json
import tempfile
import unittest
from pathlib import Path

from service_merge.journal import audit
from service_merge.store import LedgerError, first, open_ledger

from support import command


class TransferDesk(unittest.TestCase):
    """Realm whose voting membership is reshuffled from [a,b,c] to [c,d,e].

    The old majority {a,b} backs owner x, the incoming majority {d,e} backs
    owner y; the two majorities share no region.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = open_ledger(Path(self.tmp.name) / "directory.sqlite")
        self.addCleanup(self.db.close)
        self.assertEqual(self.do("realm", "leases", "realm", regions=["a", "b", "c"]),
                         {"status": "realm_created", "quorum": 2})
        self.do("national", "catalog", "charter", contract="national", publisher="coord",
                consumer="dispatch", agreed_consumer="dispatch", mode="unified")

    def do(self, uid, lane, verb, **data):
        return command(self.db, uid, lane, verb, **({"realm": "harbors"} | data))

    def reopen(self):
        self.db.close()
        self.db = open_ledger(Path(self.tmp.name) / "directory.sqlite")

    def transfer(self, uid, source, destination, facts=None):
        return self.do(uid, "regional", "exchange", source=source, destination=destination, facts=facts)

    def propose(self, uid, region, owner, epoch, end, start=0):
        return self.do(uid, "leases", "propose", region=region, service="lantern", owner=owner,
                       epoch=epoch, start=start, end=end)

    def vote(self, uid, region, proposal):
        return self.do(uid, "leases", "vote", region=region, proposal=proposal)

    def check(self, uid, observer):
        return self.do(uid, "leases", "check", observer=observer, service="lantern")

    def advance(self, uid, moment):
        return self.do(uid, "leases", "advance", moment=moment)

    def reconfigure(self, uid, region, regions, mode):
        return self.do(uid, "leases", "reconfigure", region=region, regions=regions, mode=mode)

    def assent(self, uid, region, config):
        return self.do(uid, "leases", "assent", region=region, config=config)

    def takeover(self, uid, observer, config):
        return self.do(uid, "leases", "takeover", observer=observer, config=config)

    def announce(self, uid, region, lease, owner, address, **extra):
        data = {"region": region, "service": "lantern", "slot": "beacon", "lease": lease,
                "owner": owner, "address": address, "aliases": ["signal"], "weight": 20} | extra
        return self.do(uid, "regional", "announce", **data)

    def withdraw(self, uid, region, lease, owner, targets):
        return self.do(uid, "regional", "withdraw", region=region, service="lantern", slot="beacon",
                       lease=lease, owner=owner, targets=targets)

    def witness(self, uid, region, tomb):
        return self.do(uid, "regional", "witness", region=region, tomb=tomb)

    def reconcile(self, uid, observer):
        return self.do(uid, "catalog", "reconcile", observer=observer, contract="national",
                       consumer="dispatch")

    def lookup(self, uid, observer, alias="signal", revision=None):
        data = {"observer": observer, "contract": "national", "consumer": "dispatch", "alias": alias}
        if revision is not None:
            data["revision"] = revision
        return self.do(uid, "catalog", "lookup", **data)

    def old_majority(self):
        """Owner x holds lease x-lease epoch 1 [0,20) with votes from a and b."""
        self.propose("x-lease", "a", "x", 1, 20)
        self.transfer("x-lease-to-b", "a", "b", ["x-lease"])
        self.vote("x-vote-a", "a", "x-lease")
        self.vote("x-vote-b", "b", "x-lease")
        self.transfer("x-votes-back", "b", "a", ["x-vote-b"])

    def joint_config(self):
        """Declare a joint config contract and collect both-side commitments at c."""
        self.reconfigure("cfg", "a", ["c", "d", "e"], "joint")
        for region in ("b", "d", "e"):
            self.transfer(f"cfg-to-{region}", "a", region, ["cfg"])
        for region in ("a", "b", "d", "e"):
            self.assent(f"ok-{region}", region, "cfg")
        for region in ("b", "d", "e"):
            self.transfer(f"ok-{region}-to-c", region, "c")

    def edition(self, observer, revision):
        row = first(self.db, "SELECT document FROM editions WHERE realm='harbors' AND observer=? "
                             "AND charter='national' AND revision=?", observer, revision)
        return json.loads(row["document"]) if row else None


class MembershipTransferTest(TransferDesk):
    def test_disjoint_majorities_never_authorize_both_owners(self):
        self.old_majority()
        self.assertEqual(self.check("pre", "a")["owner"], "x")
        declared = self.reconfigure("cfg", "a", ["c", "d", "e"], "handoff")
        self.assertEqual((declared["status"], declared["generation"], declared["quorum"]),
                         ("config_proposed", 1, 2))
        # The incoming regions assemble their own genuine majority for y.
        self.transfer("cfg-to-d", "a", "d", ["cfg"])
        self.transfer("cfg-to-e", "a", "e", ["cfg"])
        self.propose("y-lease", "d", "y", 1, 20)
        self.transfer("y-lease-to-e", "d", "e", ["y-lease"])
        self.vote("y-vote-d", "d", "y-lease")
        self.vote("y-vote-e", "e", "y-lease")
        self.transfer("y-vote-d-to-e", "d", "e", ["y-vote-d"])
        self.transfer("y-vote-e-to-d", "e", "d", ["y-vote-e"])
        # Both complete majorities land in one view: still only x is owned.
        self.transfer("x-side", "a", "c")
        self.transfer("y-side", "e", "c")
        merged = self.check("merged", "c")
        self.assertEqual((merged["status"], merged["lease"], merged["owner"]), ("owned", "x-lease", "x"))
        # y's genuine but undeclared majority authorizes nothing.
        self.assertEqual(self.check("d-view", "d")["status"], "no_quorum")
        self.assertEqual(self.announce("y-ad", "d", "y-lease", "y", "y-side")["status"],
                         "lease_not_authorized")
        self.assertEqual(self.announce("x-ad", "a", "x-lease", "x", "x-side")["status"], "advertised")
        self.assertTrue(audit(self.db)["verified"])

    def test_handoff_takeover_then_old_evidence_is_historical_only(self):
        self.old_majority()
        self.announce("x-ad", "a", "x-lease", "x", "x-side")
        self.transfer("base-to-c", "a", "c")
        self.assertEqual(self.reconcile("rev1", "c")["view"]["records"][0]["address"], "x-side")
        # More old-generation evidence: a higher-epoch lease and a second ad.
        self.propose("x-boost", "a", "x", 5, 15)
        self.transfer("boost-to-b", "a", "b", ["x-boost"])
        self.vote("boost-vote-a", "a", "x-boost")
        self.vote("boost-vote-b", "b", "x-boost")
        self.announce("x-late-ad", "a", "x-lease", "x", "stale-copy")
        self.transfer("more-to-c", "a", "c")
        self.transfer("boost-vote-to-c", "b", "c", ["boost-vote-b"])
        # The handoff contract collects the incoming majority's commitment.
        self.reconfigure("cfg", "a", ["c", "d", "e"], "handoff")
        self.transfer("cfg-to-d", "a", "d", ["cfg"])
        self.transfer("cfg-to-e", "a", "e", ["cfg"])
        self.assent("ok-d", "d", "cfg")
        self.assent("ok-e", "e", "cfg")
        self.transfer("ok-d-to-c", "d", "c")
        self.transfer("ok-e-to-c", "e", "c")
        # While any observed old lease runs, the handoff waits for its end.
        self.advance("clock", 10)
        waiting = self.takeover("early-takeover", "c", "cfg")
        self.assertEqual((waiting["status"], waiting["lease"], waiting["end"]),
                         ("handoff_lease_active", "x-boost", 15))
        self.advance("clock-2", 20)
        done = self.takeover("takeover", "c", "cfg")
        self.assertEqual(done["status"], "takeover_complete")
        self.assertEqual(done["fence"], {"lantern": 5})
        self.assertEqual(done["carry"], {})
        self.assertEqual(done["tombs"], {})
        self.assertEqual(done["new_commitment"], ["d", "e"])
        # The recorded fence floors the next generation: epoch 3 cannot certify.
        self.propose("y-low", "d", "y", 3, 99)
        self.transfer("low-to-e", "d", "e", ["y-low"])
        self.vote("low-vote-d", "d", "y-low")
        self.vote("low-vote-e", "e", "y-low")
        self.transfer("low-vote-back", "e", "d", ["low-vote-e"])
        low = self.check("low-check", "d")
        self.assertEqual((low["status"], low["fence"]), ("no_quorum", 5))
        # A new-generation lease above the fence certifies y under [c,d,e].
        self.propose("y-lease", "d", "y", 6, 99)
        self.transfer("y-lease-to-e", "d", "e", ["y-lease"])
        self.vote("y-vote-d", "d", "y-lease")
        self.vote("y-vote-e", "e", "y-lease")
        self.transfer("y-vote-back", "e", "d", ["y-vote-e"])
        self.assertEqual(self.check("y-check", "d")["owner"], "y")
        self.announce("y-ad", "d", "y-lease", "y", "y-side")
        self.assertEqual(self.reconcile("rev2", "d")["view"]["records"][0]["address"], "y-side")
        # Late old-config votes, old-generation leases and old-region ads arrive
        # in full: they are historical evidence and cannot revert the catalog.
        self.transfer("late-old-evidence", "c", "d")
        self.assertEqual(self.check("late-check", "d")["owner"], "y")
        self.assertEqual(self.reconcile("rev3", "d")["status"], "unchanged")
        self.assertEqual(self.announce("x-again", "c", "x-lease", "x", "x-third")["status"],
                         "lease_not_authorized")
        self.assertEqual(self.announce("boost-again", "c", "x-boost", "x", "x-fourth")["status"],
                         "lease_not_authorized")
        with self.assertRaises(LedgerError):
            self.vote("stale-region", "a", "y-lease")
        # The published history and its aliases stay exactly as issued.
        self.assertEqual(self.lookup("h1", "c", revision=1),
                         {"status": "alias_resolved", "canonical": "harbors/lantern/beacon",
                          "revision": 1})
        self.assertEqual(self.edition("c", 1)["records"][0]["address"], "x-side")
        self.reopen()
        self.assertEqual(self.edition("c", 1)["records"][0]["address"], "x-side")
        self.assertTrue(audit(self.db)["verified"])

    def test_missing_old_tombstones_block_restore_under_new_config(self):
        self.old_majority()
        self.announce("original", "a", "x-lease", "x", "old-side")
        self.withdraw("tomb", "a", "x-lease", "x", ["original"])
        self.transfer("tomb-to-b", "a", "b")
        self.witness("wit-a", "a", "tomb")
        self.witness("wit-b", "b", "tomb")
        self.transfer("mesh-a-c", "a", "c")
        self.transfer("mesh-b-c", "b", "c")
        self.reconfigure("cfg", "a", ["c", "d", "e"], "handoff")
        self.transfer("cfg-to-d", "a", "d", ["cfg"])
        self.transfer("cfg-to-e", "a", "e", ["cfg"])
        self.assent("ok-d", "d", "cfg")
        self.assent("ok-e", "e", "cfg")
        self.transfer("ok-d-to-c", "d", "c")
        self.transfer("ok-e-to-c", "e", "c")
        self.advance("clock", 20)
        done = self.takeover("takeover", "c", "cfg")
        self.assertEqual(done["status"], "takeover_complete")
        self.assertEqual(done["fence"], {"lantern": 1})
        self.assertEqual(done["tombs"], {"lantern": {"tomb": {"slot": "beacon",
                                                              "witnesses": ["a", "b"], "quorum": 2}}})
        # y certifies a new-generation lease under the new configuration.
        self.propose("y-lease", "d", "y", 2, 99)
        self.transfer("y-lease-to-e", "d", "e", ["y-lease"])
        self.vote("y-vote-d", "d", "y-lease")
        self.vote("y-vote-e", "e", "y-lease")
        self.transfer("y-vote-d-to-e", "d", "e", ["y-vote-d"])
        # e receives the old lease and ad but never the tombstone.
        self.transfer("partial-old", "c", "e", ["x-lease", "original"])
        blind = self.announce("blind", "e", "y-lease", "y", "new-side")
        self.assertEqual(blind, {"status": "reinstatement_required", "tombstones": ["tomb"]})
        listed = self.announce("listed", "e", "y-lease", "y", "new-side", restore=["tomb"])
        self.assertEqual(listed, {"status": "retirement_unconfirmed", "tombstones": ["tomb"]})
        dark = self.reconcile("dark", "e")["view"]
        self.assertEqual(dark["records"], [])
        self.assertEqual(dark["services"]["lantern"]["slots"]["beacon"]["status"], "retired")
        # Once the tombstone frontier actually arrives, the recheck passes.
        self.transfer("closure", "c", "e")
        self.assertEqual(self.announce("restored", "e", "y-lease", "y", "new-side",
                                       restore=["tomb"])["status"], "reinstated")
        self.assertEqual(self.reconcile("lit", "e")["view"]["records"][0]["address"], "new-side")
        self.assertTrue(audit(self.db)["verified"])

    def test_joint_commitment_carries_live_service_through_takeover(self):
        self.old_majority()
        self.announce("x-ad", "a", "x-lease", "x", "x-side")
        self.transfer("base-to-c", "a", "c")
        self.assertEqual(self.reconcile("rev1", "c")["view"]["records"][0]["address"], "x-side")
        self.reconfigure("cfg", "a", ["c", "d", "e"], "joint")
        for region in ("b", "d", "e"):
            self.transfer(f"cfg-to-{region}", "a", region, ["cfg"])
        self.assent("ok-d", "d", "cfg")
        self.assent("ok-e", "e", "cfg")
        self.transfer("ok-d-to-c", "d", "c")
        self.transfer("ok-e-to-c", "e", "c")
        # The new majority alone is not a joint commitment.
        self.assertEqual(self.takeover("short", "c", "cfg"),
                         {"status": "commitment_short", "old": [], "new": ["d", "e"]})
        self.assent("ok-a", "a", "cfg")
        self.assent("ok-b", "b", "cfg")
        self.transfer("ok-a-to-c", "a", "c", ["ok-a"])
        self.transfer("ok-b-to-c", "b", "c", ["ok-b"])
        self.advance("clock", 5)  # the old lease is still valid
        done = self.takeover("takeover", "c", "cfg")
        self.assertEqual(done["status"], "takeover_complete")
        self.assertEqual(done["carry"], {"lantern": "x-lease"})
        self.assertEqual(done["fence"], {"lantern": 1})
        self.assertEqual(done["old_commitment"], ["a", "b"])
        # The both-side-committed service keeps publishing under the old lease.
        carried = self.check("carried", "c")
        self.assertEqual((carried["status"], carried["owner"], carried["commitment"]),
                         ("owned", "x", "joint"))
        self.assertEqual(self.announce("x-next", "c", "x-lease", "x", "x-continued",
                                       parents=["x-ad"])["status"], "advertised")
        self.assertEqual(self.reconcile("rev2", "c")["view"]["records"][0]["address"], "x-continued")
        # A new-generation majority supersedes the carry; x loses authorization.
        self.propose("y-lease", "d", "y", 2, 99)
        self.transfer("y-lease-to-e", "d", "e", ["y-lease"])
        self.vote("y-vote-d", "d", "y-lease")
        self.vote("y-vote-e", "e", "y-lease")
        self.transfer("y-vote-back", "e", "d", ["y-vote-e"])
        self.transfer("y-side-to-c", "d", "c")
        self.assertEqual(self.check("now-y", "c")["owner"], "y")
        self.assertEqual(self.announce("x-third", "c", "x-lease", "x", "x-third")["status"],
                         "lease_not_authorized")
        self.announce("y-ad", "d", "y-lease", "y", "y-side")
        self.transfer("y-ad-to-c", "d", "c")
        self.assertEqual(self.reconcile("rev3", "c")["view"]["records"][0]["address"], "y-side")
        # A late vote for the old-generation lease is historical evidence only.
        self.assertEqual(self.vote("late-c-vote", "c", "x-lease")["status"], "endorsement_recorded")
        self.assertEqual(self.check("after-late", "c")["owner"], "y")
        self.assertEqual(self.reconcile("still-same", "c")["status"], "unchanged")
        # Old editions and aliases remain queryable and unchanged.
        self.assertEqual(self.lookup("h1", "c", revision=1)["canonical"], "harbors/lantern/beacon")
        self.assertEqual(self.edition("c", 1)["records"][0]["address"], "x-side")
        self.assertTrue(audit(self.db)["verified"])

    def test_takeover_requires_closed_and_confirmed_evidence(self):
        self.old_majority()
        self.announce("original", "a", "x-lease", "x", "old-side")
        self.withdraw("tomb", "a", "x-lease", "x", ["original"])
        self.transfer("partial", "a", "c", ["x-lease", "tomb"])  # target ad withheld
        self.reconfigure("cfg", "a", ["c", "d", "e"], "handoff")
        self.transfer("cfg-to-d", "a", "d", ["cfg"])
        self.transfer("cfg-to-e", "a", "e", ["cfg"])
        self.assent("ok-d", "d", "cfg")
        self.assent("ok-e", "e", "cfg")
        self.transfer("ok-d-to-c", "d", "c")
        self.transfer("ok-e-to-c", "e", "c")
        self.advance("clock", 20)
        gap = self.takeover("take-gap", "c", "cfg")
        self.assertEqual(gap, {"status": "takeover_evidence_gap", "service": "lantern",
                               "missing": ["original"]})
        self.transfer("close-gap", "a", "c", ["original"])
        unconfirmed = self.takeover("take-unconfirmed", "c", "cfg")
        self.assertEqual(unconfirmed, {"status": "takeover_frontier_unconfirmed",
                                       "service": "lantern", "tombstones": ["tomb"]})
        self.transfer("tomb-to-b", "a", "b")
        self.witness("wit-a", "a", "tomb")
        self.witness("wit-b", "b", "tomb")
        self.transfer("wit-a-to-c", "a", "c", ["wit-a"])
        self.transfer("wit-b-to-c", "b", "c", ["wit-b"])
        done = self.takeover("takeover", "c", "cfg")
        self.assertEqual(done["status"], "takeover_complete")
        self.assertEqual(done["fence"], {"lantern": 0})  # the anchor observed no votes
        self.assertEqual(sorted(done["tombs"]["lantern"]), ["tomb"])
        # The same contract cannot take over twice; late commitments are stale.
        self.assertEqual(self.takeover("again", "c", "cfg")["status"], "config_not_next")
        self.assertEqual(self.assent("late-assent", "c", "cfg")["status"], "config_not_pending")
        self.assertTrue(audit(self.db)["verified"])

    def test_handoff_waits_where_joint_commitment_proceeds(self):
        self.old_majority()
        self.announce("x-ad", "a", "x-lease", "x", "x-side")
        self.transfer("base-to-b", "a", "b")
        # The same input offers both transition contracts for generation 1.
        self.reconfigure("cfg-h", "a", ["c", "d", "e"], "handoff")
        self.reconfigure("cfg-j", "a", ["c", "d", "e"], "joint")
        for region in ("b", "d", "e"):
            self.transfer(f"cfgs-to-{region}", "a", region, ["cfg-h", "cfg-j"])
        for region in ("d", "e"):
            self.assent(f"h-ok-{region}", region, "cfg-h")
            self.assent(f"j-ok-{region}", region, "cfg-j")
        self.assent("j-ok-a", "a", "cfg-j")
        self.assent("j-ok-b", "b", "cfg-j")
        for region in ("b", "d", "e"):
            self.transfer(f"back-{region}", region, "c")
        self.transfer("base-to-c", "a", "c")
        # Same valid old lease, both sides able to commit, dependencies closed:
        # the handoff waits for the old lease to end ...
        waiting = self.takeover("try-handoff", "c", "cfg-h")
        self.assertEqual((waiting["status"], waiting["lease"]), ("handoff_lease_active", "x-lease"))
        # ... while the joint commitment takes over and carries the service.
        done = self.takeover("take-joint", "c", "cfg-j")
        self.assertEqual(done["status"], "takeover_complete")
        self.assertEqual(done["carry"], {"lantern": "x-lease"})
        self.assertEqual(done["fence"], {"lantern": 1})
        self.assertEqual(self.check("carried", "c")["commitment"], "joint")
        # The stalled handoff contract is now stale, not a second takeover path.
        self.assertEqual(self.takeover("handoff-late", "c", "cfg-h")["status"], "config_not_next")
        self.assertTrue(audit(self.db)["verified"])


if __name__ == "__main__":
    unittest.main()
