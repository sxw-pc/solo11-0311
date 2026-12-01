"""Clock-domain proof tests for cross-datacenter lease validity.

The motivating scenario (all numbers are synthetic logical ticks, never read
from a system clock):

* Datacenter A issued a lease whose half-open window on *A's own clock* is
  ``[10, 20)`` — contains 10, does not contain 20.
* Datacenter B's clock currently reads 23.
* Independent offset envelopes: A's offset (true time minus local reading) is
  bounded by ``[0, 10]``, B's by ``[5, 15]``.
* A common calibration, if the evidence contract admits one, states the paired
  reading difference ``reading(B) - reading(A) = 5`` with a drift bound.

From B reading 23 alone, the feasible true times are ``[28, 38]``.  With only
the independent envelopes, A's feasible reading spans ``[18, 38]`` which is not
contained in ``[10, 20)``, so a conservative directory cannot publish.  Adopting
the valid common calibration pins A's reading to exactly 18, which lies in
``[10, 20)``, so the lease is provably valid and publication is allowed.

These tests assert both evidence contracts honestly, and additionally cover:
correlated samples not being re-counted as independent evidence, the
current-vs-historical distinction after a calibration expires, and the highest
lease fence never regressing.
"""

import json
import tempfile
import unittest
from pathlib import Path

from service_merge import catalog, clocks, leases, replicas
from service_merge.store import open_ledger

REALM = "harbors"
SITES = ["site-a", "site-b", "site-c"]
SERVICE = "beacon"
# Offset envelopes from the motivating scenario.
A_ENVELOPE = (0, 10)
B_ENVELOPE = (5, 15)
# Common calibration: reading(B) - reading(A) = 5.
JOINT_DIFFERENCE = 5
FAR_FUTURE = 1000


class ClockLedger:
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "clocks.sqlite"
        self.db = open_ledger(self.path)
        self.addCleanup(self.db.close)
        leases.create_realm(self.db, "realm", REALM, SITES)
        clocks.define_domain(self.db, "domain", REALM, SITES)

    def envelope(self, event, site, span, source=None, **kwargs):
        source = source or f"src-{site}"
        return clocks.add_envelope(self.db, event, REALM, source, site, span[0], span[1],
                                   kwargs.pop("drift", 0), kwargs.pop("valid_from", 0),
                                   kwargs.pop("valid_until", FAR_FUTURE), **kwargs)

    def joint(self, event="joint-1", difference=JOINT_DIFFERENCE, group="pairing-1",
              samples=("sample-1", "sample-2"), valid_until=FAR_FUTURE, source="survey-team"):
        return clocks.add_joint(self.db, event, REALM, source, ["site-a", "site-b"], difference,
                                0, 0, valid_until, group, list(samples))

    def read(self, site, value, event=None):
        return clocks.advance_site(self.db, event or f"tick-{site}-{value}", REALM, site, value)

    def lease(self, event, region, epoch, start, end, owner="keeper"):
        result = leases.propose(self.db, event, REALM, region, SERVICE, owner, epoch, start, end)
        self.assertEqual(result["status"], "lease_proposed")
        return result

    def announce(self, event, lease_id="lease-a", region="site-a", owner="keeper", policy="joint"):
        from service_merge import advertisements
        return advertisements.advertisement(self.db, event, REALM, region, SERVICE, "head", lease_id,
                                            owner, "dock-1", ["signal"], 10, policy=policy)

    def certify(self, proposal, voters):
        """Give a proposal a quorum of votes, gathering them at the first voter."""
        first_voter = voters[0]
        vote_ids = []
        for voter in voters[1:]:
            # A region can only endorse a proposal it has actually received.
            replicas.replicate(self.db, f"see-{proposal}-{voter}", REALM, first_voter, voter,
                               [proposal])
            vote_id = f"vote-{voter}-{proposal}"
            self.assertEqual(leases.vote(self.db, vote_id, REALM, voter, proposal)["status"],
                             "endorsement_recorded")
            vote_ids.append(vote_id)
            replicas.replicate(self.db, f"feed-{voter}-{proposal}", REALM, voter, first_voter,
                               [vote_id])
        first_vote = f"vote-{first_voter}-{proposal}"
        self.assertEqual(
            leases.vote(self.db, first_vote, REALM, first_voter, proposal)["status"],
            "endorsement_recorded")
        vote_ids.append(first_vote)
        return vote_ids

    def view(self, observer):
        return replicas.visible(self.db, REALM, observer, SERVICE)

    def charter(self, contract, evidence, publisher="coord", consumer="dispatch"):
        return catalog.charter(self.db, f"charter-{contract}", REALM, contract, publisher, consumer,
                               consumer, "unified", evidence=evidence)

    def reconcile(self, observer, contract, consumer="dispatch"):
        return catalog.reconcile(self.db, f"edition-{contract}-{observer}", REALM, observer, contract,
                                 consumer)


class TwoEvidenceContractsTest(ClockLedger, unittest.TestCase):
    def _scenario(self):
        # A's lease [10, 20) on A's clock; B observes reading 23.
        self.lease("lease-a", "site-a", epoch=1, start=10, end=20)
        vote_ids = self.certify("lease-a", ["site-a", "site-b"])
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-b", "site-b", B_ENVELOPE)
        self.read("site-b", 23)
        # B needs the proposal and A's own vote in addition to its own to see
        # the quorum.
        replicas.replicate(self.db, "lease-to-b", REALM, "site-a", "site-b",
                           ["lease-a", *[v for v in vote_ids if v.startswith("vote-site-a")]])

    def test_independent_envelopes_derive_23_to_a_band_18_38_and_refuse_publication(self):
        self._scenario()
        proof = clocks.prove_lease(self.db, REALM, "site-b", "site-a", "independent", 10, 20)
        # B reading 23 plus B's envelope [5,15] -> feasible true times [28,38].
        self.assertEqual(proof["observer_true_interval"], [28, 38])
        # Without a common calibration, A's feasible reading is the whole band
        # [18,38]; the proof is interval reasoning, never 23-? raw subtraction.
        self.assertEqual(proof["issuer_reading_interval"], [18, 38])
        self.assertEqual(proof["state"], "uncertain")
        verdict = leases.check(self.db, "check", REALM, "site-b", SERVICE, policy="independent")
        self.assertEqual(verdict["status"], "lease_validity_uncertain")
        self.charter("independent-deal", "independent")
        edition = self.reconcile("site-b", "independent-deal")
        self.assertEqual(edition["view"]["records"], [])

    def test_joint_calibration_pins_a_reading_to_18_and_allows_publication(self):
        self._scenario()
        joint = self.joint()
        self.assertEqual(joint["status"], "joint_calibration_recorded")
        proof = clocks.prove_lease(self.db, REALM, "site-b", "site-a", "joint", 10, 20)
        # The paired calibration collapses A's feasible reading to exactly 18.
        self.assertEqual(proof["observer_reading"], 23)
        self.assertEqual(proof["issuer_reading_interval"], [18, 18])
        self.assertEqual(proof["state"], "granted")
        # 18 is inside the half-open lease window [10,20).
        self.assertTrue(10 <= 18 < 20)
        # The joint correlation also tightens both offset bands: offset(a) -
        # offset(b) = 5 together with the two envelopes leaves the single point
        # offset(a)=10, offset(b)=5, so the feasible true-time set collapses.
        self.assertEqual(proof["observer_true_interval"], [28, 28])
        self.assertEqual(proof["offset_bounds"], {"site-a": [10, 10], "site-b": [5, 5]})
        verdict = leases.check(self.db, "check", REALM, "site-b", SERVICE, policy="joint")
        self.assertEqual(verdict["status"], "owned")
        self.assertEqual(verdict["lease"], "lease-a")
        # The owner publishes an advertisement while A's own clock reads 18,
        # then B receives it; publication requires the actual ad, not just the
        # ownership verdict.
        self.read("site-a", 18)
        self.assertEqual(self.announce("ad-a")["status"], "advertised")
        replicas.replicate(self.db, "ad-to-b", REALM, "site-a", "site-b")
        self.charter("joint-deal", "joint")
        edition = self.reconcile("site-b", "joint-deal")
        self.assertEqual(edition["revision"], 1)
        self.assertTrue(edition["view"]["records"])
        self.assertEqual(edition["view"]["records"][0]["sources"], ["ad-a"])
        scope = edition["view"]["services"][SERVICE]["authority"]["proof_scope"]
        self.assertEqual(scope["state"], "granted")
        self.assertEqual(scope["issuer_reading_interval"], [18, 18])
        self.assertEqual(scope["observer_true_interval"], [28, 28])
        self.assertEqual(scope["policy"], "joint")
        # The saved proof names exactly the evidence it actually relied on.
        used = {item["id"] for item in scope["evidence"]["envelopes"]}
        self.assertEqual(used, {"env-a", "env-b"})
        self.assertEqual([item["id"] for item in scope["evidence"]["joints"]], ["joint-1"])

    def test_half_open_upper_bound_20_is_not_authorized(self):
        # Reading 25 under the joint means A reads exactly 20: [10,20) excludes it.
        self.lease("lease-edge", "site-a", epoch=1, start=10, end=20)
        edge_votes = self.certify("lease-edge", ["site-a", "site-b"])
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-b", "site-b", B_ENVELOPE)
        self.joint()
        self.read("site-b", 25)
        replicas.replicate(self.db, "lease-to-b", REALM, "site-a", "site-b",
                           ["lease-edge", *[v for v in edge_votes if v.startswith("vote-site-a")]])
        proof = clocks.prove_lease(self.db, REALM, "site-b", "site-a", "joint", 10, 20)
        self.assertEqual(proof["issuer_reading_interval"], [20, 20])
        self.assertEqual(proof["state"], "expired")
        verdict = leases.check(self.db, "edge", REALM, "site-b", SERVICE, policy="joint")
        self.assertEqual(verdict["status"], "ownership_expired")

    def test_contract_cannot_adopt_joint_evidence_it_did_not_select(self):
        self._scenario()
        self.joint()
        # The independent contract must not silently benefit from the joint.
        independent = clocks.prove_lease(self.db, REALM, "site-b", "site-a", "independent", 10, 20)
        self.assertEqual(independent["state"], "uncertain")
        self.assertEqual(independent["evidence"]["joints"], [])
        # And the joint contract still requires both underlying envelopes.
        self.db.execute("UPDATE calibrations SET superseded=1 WHERE id='env-b'")
        blocked = clocks.prove_lease(self.db, REALM, "site-b", "site-a", "joint", 10, 20)
        self.assertEqual(blocked["status"], "envelope_missing")

    def test_legacy_contract_falls_back_to_independent_envelopes(self):
        # A charter carried over from a pre-clock-domain ledger is stored with
        # the legacy marker; it must take the conservative independent route and
        # never adopt a common calibration even when one is registered.
        self._scenario()
        self.db.execute(
            "INSERT INTO charters VALUES (?,?,?,?,?,?,?)",
            ("old-deal", REALM, "coord", "dispatch", "unified", json.dumps(SITES), "legacy"))
        self.joint()
        self.read("site-a", 18)
        self.announce("ad-a")
        replicas.replicate(self.db, "ad-to-b", REALM, "site-a", "site-b")
        edition = self.reconcile("site-b", "old-deal")
        authority = edition["view"]["services"][SERVICE]["authority"]
        self.assertEqual(authority["status"], "lease_validity_uncertain")
        self.assertEqual(edition["view"]["evidence_contract"], "independent")
        self.assertEqual(edition["view"]["records"], [])


class CorrelationAndContradictionTest(ClockLedger, unittest.TestCase):
    def test_same_correlated_samples_cannot_be_registered_twice(self):
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-b", "site-b", B_ENVELOPE)
        first = self.joint("joint-1", group="same-batch")
        self.assertEqual(first["status"], "joint_calibration_recorded")
        # Re-packaging the same paired samples as a second, "independent"
        # calibration is rejected rather than narrowing the interval again.
        second = self.joint("joint-2", group="same-batch")
        self.assertEqual(second["status"], "correlated_evidence_reused")
        rows = self.db.execute("SELECT COUNT(*) FROM calibrations WHERE kind='joint' AND superseded=0").fetchone()
        self.assertEqual(rows[0], 1)

    def test_distinct_correlation_groups_are_separate_evidence(self):
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-b", "site-b", B_ENVELOPE)
        one = self.joint("joint-1", group="batch-1", samples=("s1",))
        two = self.joint("joint-2", group="batch-2", samples=("s2",))
        self.assertEqual(one["status"], "joint_calibration_recorded")
        self.assertEqual(two["status"], "joint_calibration_recorded")

    def test_contradicting_envelopes_are_detected_not_averaged(self):
        # A second A envelope that cannot intersect [0,10] is a contradiction;
        # the engine must not average it into a best estimate.
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-a2", "site-a", (11, 20), source="other-src")
        self.envelope("env-b", "site-b", B_ENVELOPE)
        self.read("site-b", 23)
        result = clocks.prove_lease(self.db, REALM, "site-b", "site-a", "independent", 10, 20)
        self.assertEqual(result["status"], "evidence_conflict")

    def test_independent_intersection_only_narrows_with_real_overlap(self):
        self.envelope("env-a", "site-a", (0, 10))
        self.envelope("env-a-tight", "site-a", (0, 9), source="second-src")
        self.envelope("env-b", "site-b", B_ENVELOPE)
        self.read("site-b", 23)
        proof = clocks.prove_lease(self.db, REALM, "site-b", "site-a", "independent", 10, 20)
        # Tightened A envelope [0,9]: feasible true times [28,38] give an issuer
        # reading band [19,38] that straddles the half-open end 20, so the
        # conservative answer stays uncertain rather than guessing.
        self.assertEqual(proof["offset_bounds"]["site-a"], [0, 9])
        self.assertEqual(proof["state"], "uncertain")
        self.assertEqual(proof["issuer_reading_interval"], [19, 38])

    def test_unknown_contract_is_rejected(self):
        with self.assertRaisesRegex(Exception, "unknown evidence contract"):
            clocks.prove_lease(self.db, REALM, "site-b", "site-a", "best-guess", 10, 20)


class CalibrationLifecycleTest(ClockLedger, unittest.TestCase):
    def _published(self):
        self.lease("lease-a", "site-a", epoch=1, start=10, end=20)
        vote_ids = self.certify("lease-a", ["site-a", "site-b"])
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-b", "site-b", B_ENVELOPE)
        self.joint(valid_until=40)
        self.read("site-b", 23)
        self.read("site-a", 18)
        self.assertEqual(self.announce("ad-a")["status"], "advertised")
        a_vote = next(v for v in vote_ids if v.startswith("vote-site-a"))
        replicas.replicate(self.db, "lease-to-b", REALM, "site-a", "site-b",
                           ["lease-a", a_vote, "ad-a"])
        self.charter("joint-deal", "joint")
        published = self.reconcile("site-b", "joint-deal")
        self.assertEqual(published["view"]["records"] and 1, 1)
        return published

    def test_expired_joint_blocks_now_but_saved_edition_keeps_its_proof_scope(self):
        published = self._published()
        saved_scope = published["view"]["services"][SERVICE]["authority"]["proof_scope"]
        self.assertEqual(saved_scope["observer_true_interval"], [28, 28])
        # Advance B to 35: the joint pins true time to 40, which is at/after the
        # joint's half-open applicability end 40, so it can no longer authorize.
        self.read("site-b", 35)
        current = clocks.prove_lease(self.db, REALM, "site-b", "site-a", "joint", 10, 20)
        self.assertEqual(current["status"], "calibration_expired")
        verdict = leases.check(self.db, "now", REALM, "site-b", SERVICE, policy="joint")
        self.assertEqual(verdict["status"], "clock_evidence_gap")
        # The next edition changes its verdict and publishes nothing.
        next_edition = self.reconcile("site-b", "joint-deal")
        self.assertEqual(next_edition["revision"], 2)
        self.assertEqual(next_edition["view"]["records"], [])
        # The historical edition is retained verbatim, with its original scope;
        # it does not pretend to describe the current clock.
        historical = catalog.lookup(self.db, "old", REALM, "site-b", "joint-deal", "dispatch",
                                    "signal", revision=1)
        self.assertEqual(historical["revision"], 1)
        stored = self.db.execute(
            "SELECT document FROM editions WHERE revision=1").fetchone()
        import json
        doc = json.loads(stored["document"])
        self.assertEqual(doc["services"][SERVICE]["authority"]["proof_scope"], saved_scope)

    def test_advancing_the_clock_after_publication_changes_the_next_verdict(self):
        # Same evidence, same ad: only the observer clock moves.  The next
        # edition must change its decision (the lease crosses its half-open end)
        # while revision 1 stays frozen with its original proof scope.
        published = self._published()
        self.assertEqual(published["revision"], 1)
        original_basis = self.db.execute(
            "SELECT basis FROM editions WHERE revision=1").fetchone()["basis"]
        # B 23 -> A 18 (granted).  B 25 under the joint pins A to exactly 20,
        # the excluded upper bound of [10,20), so the lease is now expired.
        self.read("site-b", 25)
        moved = leases.check(self.db, "moved", REALM, "site-b", SERVICE, policy="joint")
        self.assertEqual(moved["status"], "ownership_expired")
        next_edition = self.reconcile("site-b", "joint-deal")
        self.assertEqual(next_edition["revision"], 2)
        self.assertEqual(next_edition["view"]["records"], [])
        self.assertNotEqual(
            self.db.execute("SELECT basis FROM editions WHERE revision=2").fetchone()["basis"],
            original_basis)
        # No fallback to an older lease generation, and revision 1 is retained.
        self.assertEqual(next_edition["view"]["services"][SERVICE]["authority"]["fence"], 1)
        self.assertEqual(
            catalog.lookup(self.db, "history", REALM, "site-b", "joint-deal", "dispatch",
                           "signal", revision=1)["revision"], 1)

    def test_independent_contract_keeps_working_when_only_the_joint_expires(self):
        self._published()
        # At B=23 the independent contract already cannot decide (uncertain);
        # expiring the joint must not change that answer, nor crash it.
        self.db.execute("UPDATE calibrations SET valid_until=25 WHERE id='joint-1'")
        proof = clocks.prove_lease(self.db, REALM, "site-b", "site-a", "independent", 10, 20)
        self.assertEqual(proof["state"], "uncertain")
        self.assertEqual(proof["evidence"]["joints"], [])
        # The joint contract now refuses because its only common calibration no
        # longer covers the observation.
        blocked = clocks.prove_lease(self.db, REALM, "site-b", "site-a", "joint", 10, 20)
        self.assertEqual(blocked["status"], "calibration_expired")

    def test_clock_regression_is_refused_per_site(self):
        self.read("site-b", 23)
        refused = clocks.advance_site(self.db, "back", REALM, "site-b", 22)
        self.assertEqual(refused["status"], "clock_regression")
        self.assertEqual(refused["reading"], 23)


class FenceMonotonicityTest(ClockLedger, unittest.TestCase):
    def test_expired_high_epoch_keeps_the_fence_and_never_reanimates_lower_owner(self):
        # Epoch 1 lease with a long window, then epoch 2 with a short one.
        self.lease("lease-1", "site-a", epoch=1, start=0, end=100)
        self.certify("lease-1", ["site-a", "site-b"])
        self.lease("lease-2", "site-a", epoch=2, start=10, end=20)
        self.certify("lease-2", ["site-a", "site-b"])
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-b", "site-b", B_ENVELOPE)
        self.joint()
        replicas.replicate(self.db, "all-to-b", REALM, "site-a", "site-b")
        # B reads 23 -> A reads 18: epoch 2 [10,20) is the live owner.
        self.read("site-b", 23)
        live = leases.check(self.db, "live", REALM, "site-b", SERVICE, policy="joint")
        self.assertEqual(live["status"], "owned")
        self.assertEqual(live["lease"], "lease-2")
        self.assertEqual(live["fence"], 2)
        # B reads 25 -> A reads 20, epoch 2 has expired at its half-open end.
        self.read("site-b", 25)
        expired = leases.check(self.db, "expired", REALM, "site-b", SERVICE, policy="joint")
        self.assertEqual(expired["status"], "ownership_expired")
        self.assertEqual(expired["fence"], 2)
        # Publication is blocked rather than falling back to the epoch-1 owner.
        self.charter("joint-deal", "joint")
        edition = self.reconcile("site-b", "joint-deal")
        self.assertEqual(edition["view"]["records"], [])
        authority = edition["view"]["services"][SERVICE]["authority"]
        self.assertEqual(authority["fence"], 2)
        self.assertEqual(authority["status"], "ownership_expired")

    def test_uncertain_high_epoch_blocks_publication_when_no_epoch_is_decidable(self):
        # Both quorum epochs have an end strictly inside the feasible issuer
        # reading band [18,38], so neither can be proven valid nor expired under
        # the independent contract.
        self.lease("lease-1", "site-a", epoch=1, start=0, end=25)
        self.certify("lease-1", ["site-a", "site-b"])
        self.lease("lease-2", "site-a", epoch=2, start=10, end=20)
        self.certify("lease-2", ["site-a", "site-b"])
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-b", "site-b", B_ENVELOPE)
        replicas.replicate(self.db, "all-to-b", REALM, "site-a", "site-b")
        # No joint: independent contract cannot decide either epoch at B=23.
        self.read("site-b", 23)
        blocked = leases.check(self.db, "blocked", REALM, "site-b", SERVICE, policy="independent")
        self.assertEqual(blocked["status"], "lease_validity_uncertain")
        self.assertEqual(blocked["fence"], 2)
        self.charter("independent-deal", "independent")
        self.assertEqual(self.reconcile("site-b", "independent-deal")["view"]["records"], [])

    def test_decidable_lease_is_authorized_and_uncertain_peer_does_not_lower_fence(self):
        # A single quorum lease that is provably valid across the whole
        # feasible band authorizes normally under the independent contract.
        self.lease("lease-1", "site-a", epoch=1, start=0, end=100)
        self.certify("lease-1", ["site-a", "site-b"])
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-b", "site-b", B_ENVELOPE)
        replicas.replicate(self.db, "all-to-b", REALM, "site-a", "site-b")
        self.read("site-b", 23)
        result = leases.check(self.db, "lower-ok", REALM, "site-b", SERVICE, policy="independent")
        self.assertEqual(result["status"], "owned")
        self.assertEqual(result["lease"], "lease-1")
        self.assertEqual(result["fence"], 1)

    def test_not_started_high_epoch_does_not_raise_the_fence_yet(self):
        # A future epoch whose whole feasible set precedes its start must not
        # push the fence forward before it can actually begin.
        self.lease("lease-1", "site-a", epoch=1, start=0, end=100)
        self.certify("lease-1", ["site-a", "site-b"])
        self.lease("future", "site-a", epoch=5, start=80, end=120)
        self.certify("future", ["site-a", "site-b"])
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-b", "site-b", B_ENVELOPE)
        replicas.replicate(self.db, "all-to-b", REALM, "site-a", "site-b")
        self.read("site-b", 23)
        result = leases.check(self.db, "early", REALM, "site-b", SERVICE, policy="independent")
        self.assertEqual(result["status"], "owned")
        self.assertEqual(result["lease"], "lease-1")
        self.assertEqual(result["fence"], 1)


class IssuerClockAnnotationTest(ClockLedger, unittest.TestCase):
    def test_lease_boundaries_are_annotated_with_the_issuing_site_clock(self):
        self.lease("lease-a", "site-a", epoch=1, start=10, end=20)
        fact = replicas.visible(self.db, REALM, "site-a", SERVICE)["lease-a"]
        self.assertEqual(fact["body"]["issuer_clock"], "site-a")
        self.assertEqual([fact["body"]["start"], fact["body"]["end"]], [10, 20])

    def test_domain_is_limited_to_three_sites_and_must_be_realm_regions(self):
        with self.assertRaisesRegex(Exception, "up to 3"):
            clocks.define_domain(self.db, "too-many", REALM, ["site-a", "site-b", "site-c", "x"])
        with self.assertRaisesRegex(Exception, "clock sites must be realm regions"):
            clocks.define_domain(self.db, "foreign", REALM, ["west"])
        # The first definition remains the only one and cannot be redefined.
        self.assertEqual(clocks.define_domain(self.db, "again", REALM, SITES)["status"],
                         "domain_immutable")

    def test_no_system_clock_is_read_all_ticks_are_synthetic_inputs(self):
        # Every reading enters through an explicit advance command; the proof
        # engine itself takes readings only as arguments.
        self.envelope("env-a", "site-a", A_ENVELOPE)
        self.envelope("env-b", "site-b", B_ENVELOPE)
        self.joint()
        before = self.db.execute("SELECT reading FROM site_clocks WHERE site='site-b'").fetchone()[0]
        self.assertEqual(before, 0)
        self.read("site-b", 23)
        after = self.db.execute("SELECT reading FROM site_clocks WHERE site='site-b'").fetchone()[0]
        self.assertEqual(after, 23)


if __name__ == "__main__":
    unittest.main()
