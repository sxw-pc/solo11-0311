import json
import tempfile
import unittest
from pathlib import Path

from service_merge.journal import audit, ingest
from service_merge.store import open_ledger

from support import command

REALM = "harbors"
REGIONS = ["east", "north", "west"]
SLOT = "beacon"


def call(db, uid, lane, verb, **data):
    return ingest(db, json.dumps({"receipt": uid, "lane": lane, "verb": verb,
                                  "data": {"realm": REALM} | data}))


class CoalescenceDesk:
    """Builds two independently-owned services inside one offline realm."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "coalescence.sqlite"
        self.db = open_ledger(self.path)
        self.addCleanup(lambda: self.db.close())
        call(self.db, "realm", "leases", "realm", regions=REGIONS)
        call(self.db, "clock", "leases", "advance", moment=1)
        call(self.db, "charter", "catalog", "charter", contract="national", publisher="coordinator",
             consumer="dispatch", agreed_consumer="dispatch", mode="unified")
        # Service alpha is owned by owner-a, service bravo by owner-b. Each has
        # its own lawful majority collected only from its own tickets.
        self.activate("alpha", "lease-a", "owner-a", region_a="east", other="north")
        self.activate("bravo", "lease-b", "owner-b", region_a="west", other="north")

    def do(self, uid, lane, verb, **data):
        return call(self.db, uid, lane, verb, **data)

    def activate(self, service, lease, owner, region_a, other):
        self.do(f"{lease}-proposal", "leases", "propose", region=region_a, service=service,
                owner=owner, epoch=1, start=0, end=90)
        self.do(f"{lease}-seed", "regional", "exchange", source=region_a, destination=other,
                facts=[f"{lease}-proposal"])
        self.do(f"{lease}-vote-{region_a}", "leases", "vote", region=region_a, proposal=f"{lease}-proposal")
        self.do(f"{lease}-vote-{other}", "leases", "vote", region=other, proposal=f"{lease}-proposal")
        self.do(f"{lease}-feed", "regional", "exchange", source=other, destination=region_a,
                facts=[f"{lease}-vote-{other}"])

    def announce(self, uid, service, lease, owner, region, address, aliases=("signal",)):
        return self.do(uid, "regional", "announce", region=region, service=service, slot=SLOT,
                       lease=f"{lease}-proposal", owner=owner, address=address,
                       aliases=list(aliases), weight=50)

    def withdraw(self, uid, service, lease, owner, region, targets):
        return self.do(uid, "regional", "withdraw", region=region, service=service, slot=SLOT,
                       lease=f"{lease}-proposal", owner=owner, targets=targets)

    def confirm_tomb(self, service, tomb, home, witness_region):
        self.do(f"{tomb}-ship", "regional", "exchange", source=home, destination=witness_region)
        self.do(f"{tomb}-w-{home}", "regional", "witness", region=home, tomb=tomb)
        self.do(f"{tomb}-w-{witness_region}", "regional", "witness", region=witness_region, tomb=tomb)
        self.do(f"{tomb}-proof", "regional", "exchange", source=witness_region, destination=home,
                facts=[f"{tomb}-w-{witness_region}"])

    def gather(self, tag="base"):
        # Make east (the coalescing observer) know every fact from the other
        # regions without changing the underlying evidence. Repeated anti-entropy
        # exchanges simply import nothing new.
        self.do(f"gather-{tag}-north", "regional", "exchange", source="north", destination="east")
        self.do(f"gather-{tag}-west", "regional", "exchange", source="west", destination="east")

    def plan(self, uid, sources, target, mode, consumers=("dispatch",)):
        return self.do(uid, "coalesce", "plan", region="east", plan=uid, sources=sources,
                       target=target, mode=mode, consumers=list(consumers))

    def approve_owners(self, plan, pairs):
        for service, lease, owner in pairs:
            self.do(f"{plan}-owner-{service}", "coalesce", "owner", region="east", plan=plan,
                    service=service, lease=f"{lease}-proposal", owner=owner)

    def approve_consumers(self, plan, consumers=("dispatch",), contract="national"):
        for consumer in consumers:
            self.do(f"{plan}-consumer-{consumer}", "coalesce", "consumer", region="east", plan=plan,
                    consumer=consumer, contract=contract)

    def attest(self, plan, service, lease, owner, uid=None):
        return self.do(uid or f"{plan}-attest-{service}", "coalesce", "attest", region="east",
                       plan=plan, source=service, slot=SLOT, lease=f"{lease}-proposal", owner=owner)

    def publish(self, plan, target_lease, target_owner, address="merged-dock", uid=None):
        return self.do(uid or f"{plan}-publish", "coalesce", "publish", region="east", plan=plan,
                       target_lease=f"{target_lease}-proposal", target_owner=target_owner, slot=SLOT,
                       address=address, aliases=["signal"], weight=50)

    def reconcile(self, uid, contract="national"):
        return self.do(uid, "catalog", "reconcile", observer="east", contract=contract,
                       consumer="dispatch")

    def grant(self, plan, lease, owner, uid=None):
        return self.do(uid or f"{plan}-grant", "coalesce", "grant", observer="east", plan=plan,
                       target_lease=f"{lease}-proposal", target_owner=owner)

    def route(self, uid, identity, revision=None):
        kwargs = {} if revision is None else {"revision": revision}
        return self.do(uid, "catalog", "route", observer="east", contract="national",
                       consumer="dispatch", identity=identity, slot=SLOT, alias="signal", **kwargs)


def build_assume(desk):
    """Full happy-path assume coalescence: target keeps alpha's identity."""
    desk.announce("ad-a", "alpha", "lease-a", "owner-a", "east", "dock-a")
    desk.announce("ad-b", "bravo", "lease-b", "owner-b", "west", "dock-b")
    desk.gather()
    desk.plan("p-assume", ["alpha", "bravo"], "alpha", "assume")
    desk.approve_owners("p-assume", [("alpha", "lease-a", "owner-a"),
                                     ("bravo", "lease-b", "owner-b")])
    desk.approve_consumers("p-assume")
    desk.attest("p-assume", "alpha", "lease-a", "owner-a")
    desk.attest("p-assume", "bravo", "lease-b", "owner-b")
    return desk.publish("p-assume", "lease-a", "owner-a")


class ServiceCoalescenceTest(CoalescenceDesk, unittest.TestCase):

    def test_verdict_collects_tickets_per_service_and_never_pools_them(self):
        self.gather()
        # Each service has exactly two of three endorsements; neither set is a
        # valid vote set for the other service or for a would-be target.
        va = self.do("va", "leases", "check", observer="east", service="alpha")
        vb = self.do("vb", "leases", "check", observer="east", service="bravo")
        self.assertEqual((va["status"], va["lease"]), ("owned", "lease-a-proposal"))
        self.assertEqual((vb["status"], vb["lease"]), ("owned", "lease-b-proposal"))
        # A target service with no target-specific tickets has no authority even
        # though four valid source tickets exist in total.
        self.plan("p", ["alpha", "bravo"], "charlie", "new")
        self.assertEqual(self.do("target-no-tickets", "leases", "check", observer="east",
                                 service="charlie")["status"], "no_quorum")
        # The guard rejects any attempt to present a foreign-service ticket.
        from service_merge import leases
        from service_merge.replicas import visible
        from service_merge.store import window
        view = visible(self.db, REALM, "east")
        charter = window(self.db, REALM, "east")
        self.assertEqual(
            leases.coalescence_grant(view, charter, "p", "lease-a-proposal", "owner-a")["status"],
            "owner_approval_missing")
        # Even with both source owner approvals, the target still cannot borrow
        # either source's majority: it must earn its own exclusive lease.
        self.do("app-a", "coalesce", "owner", region="east", plan="p", service="alpha",
                lease="lease-a-proposal", owner="owner-a")
        self.do("app-b", "coalesce", "owner", region="east", plan="p", service="bravo",
                lease="lease-b-proposal", owner="owner-b")
        self.do("app-c", "coalesce", "consumer", region="east", plan="p",
                consumer="dispatch", contract="national")
        view = visible(self.db, REALM, "east")
        self.assertEqual(
            leases.coalescence_grant(view, charter, "p", "lease-a-proposal", "owner-a")["status"],
            "target_authority_missing")

    def test_grant_requires_both_owners_and_every_affected_consumer(self):
        self.gather()
        self.plan("p", ["alpha", "bravo"], "charlie", "new")
        # No approvals yet.
        self.assertEqual(self.grant("p", "lease-a", "owner-a", "g0")["status"],
                         "owner_approval_missing")
        self.approve_owners("p", [("alpha", "lease-a", "owner-a")])
        self.assertEqual(self.grant("p", "lease-a", "owner-a", "g1")["status"],
                         "owner_approval_missing")
        # B cannot approve on A's behalf.
        rogue = self.do("rogue-b-for-a", "coalesce", "owner", region="east", plan="p",
                        service="alpha", lease="lease-b-proposal", owner="owner-b")
        self.assertEqual(rogue["status"], "lease_not_authorized")
        self.approve_owners("p", [("bravo", "lease-b", "owner-b")])
        self.assertEqual(self.grant("p", "lease-a", "owner-a", "g2")["status"],
                         "consumer_approval_missing")
        self.approve_consumers("p")
        # Target still needs its OWN exclusive lease; source majorities do not
        # authorize charlie.
        self.assertEqual(self.grant("p", "lease-a", "owner-a", "g3")["status"],
                         "target_authority_missing")
        self.activate("charlie", "lease-c", "owner-c", region_a="east", other="west")
        granted = self.grant("p", "lease-c", "owner-c", "g4")
        self.assertEqual(granted["status"], "granted")
        self.assertEqual(granted["target_verdict"]["lease"], "lease-c-proposal")
        # Per-service verdicts are carried separately, never summed.
        self.assertEqual(set(granted["source_verdicts"]), {"alpha", "bravo"})

    def test_tombstoned_source_ad_cannot_revive_through_new_identity(self):
        self.announce("ad-a", "alpha", "lease-a", "owner-a", "east", "dock-a")
        self.announce("ad-b", "bravo", "lease-b", "owner-b", "west", "dock-b")
        # B withdraws its advertisement and the tomb reaches quorum witnesses.
        self.withdraw("tomb-b", "bravo", "lease-b", "owner-b", "west", ["ad-b"])
        self.confirm_tomb("bravo", "tomb-b", "west", "north")
        self.gather()
        self.plan("p", ["alpha", "bravo"], "charlie", "new")
        self.approve_owners("p", [("alpha", "lease-a", "owner-a"),
                                  ("bravo", "lease-b", "owner-b")])
        self.approve_consumers("p")
        self.attest("p", "alpha", "lease-a", "owner-a")
        b_attest = self.attest("p", "bravo", "lease-b", "owner-b")
        # The closure truthfully reports the retired slot with no live head.
        self.assertEqual(b_attest["status"], "source_attested")
        self.activate("charlie", "lease-c", "owner-c", region_a="east", other="west")
        blocked = self.publish("p", "lease-c", "owner-c", uid="pub-blocked")
        self.assertEqual(blocked["status"], "source_slot_retired")
        self.assertEqual(blocked["source"], "bravo")

    def test_evidence_gap_when_observer_sees_ad_but_not_the_tombstone(self):
        # The withdrawal and its quorum witnesses happen in west/north. East
        # receives a witness that cites the tomb but not the tomb itself, so its
        # source closure has a dangling causal dependency rather than a clean view.
        self.announce("ad-a", "alpha", "lease-a", "owner-a", "east", "dock-a")
        self.announce("ad-b", "bravo", "lease-b", "owner-b", "west", "dock-b")
        self.withdraw("tomb-b", "bravo", "lease-b", "owner-b", "west", ["ad-b"])
        self.do("tomb-to-north", "regional", "exchange", source="west", destination="north")
        self.do("tomb-w-west", "regional", "witness", region="west", tomb="tomb-b")
        self.do("tomb-w-north", "regional", "witness", region="north", tomb="tomb-b")
        # East learns B's ownership and the advertisement, plus a witness whose
        # tomb ancestor is withheld -- a genuine causal hole, not a clean view.
        self.do("b-lease-feed", "regional", "exchange", source="west", destination="east",
                facts=["lease-b-proposal"])
        self.do("b-vote-feed", "regional", "exchange", source="north", destination="east",
                facts=["lease-b-vote-north"])
        self.do("b-west-vote", "regional", "exchange", source="west", destination="east",
                facts=["lease-b-vote-west"])
        self.do("only-ad", "regional", "exchange", source="west", destination="east",
                facts=["ad-b"])
        self.do("dangling-witness", "regional", "exchange", source="north", destination="east",
                facts=["tomb-w-north"])
        self.plan("p", ["alpha", "bravo"], "charlie", "new")
        self.approve_owners("p", [("alpha", "lease-a", "owner-a"),
                                  ("bravo", "lease-b", "owner-b")])
        self.approve_consumers("p")
        # The closure cannot be proven because the tomb ancestor is missing.
        b_attest = self.attest("p", "bravo", "lease-b", "owner-b")
        self.assertIn(b_attest["status"], ("causal_gap", "retirement_unconfirmed"))
        self.activate("charlie", "lease-c", "owner-c", region_a="east", other="west")
        self.assertNotEqual(self.publish("p", "lease-c", "owner-c",
                                         uid="pub")["status"], "coalesced_advertised")

    def test_uncovered_parallel_head_blocks_publication(self):
        self.announce("ad-a1", "alpha", "lease-a", "owner-a", "east", "dock-a")
        # A second, independent parallel head in alpha (no parent linkage).
        self.announce("ad-a2", "alpha", "lease-a", "owner-a", "east", "dock-a-alt")
        self.announce("ad-b", "bravo", "lease-b", "owner-b", "west", "dock-b")
        self.gather()
        self.plan("p", ["alpha", "bravo"], "charlie", "new")
        self.approve_owners("p", [("alpha", "lease-a", "owner-a"),
                                  ("bravo", "lease-b", "owner-b")])
        self.approve_consumers("p")
        attestation = self.attest("p", "alpha", "lease-a", "owner-a")
        # The closure enumerates both parallel heads; folding just one is unsafe.
        self.assertEqual(attestation["status"], "source_attested")
        closure = self.db.execute(
            "SELECT body FROM facts WHERE id=?", ("p-attest-alpha",)).fetchone()
        import json as _json
        heads = _json.loads(closure["body"])["closure"]["heads"]
        self.assertEqual(sorted(heads), ["ad-a1", "ad-a2"])
        self.attest("p", "bravo", "lease-b", "owner-b")
        self.activate("charlie", "lease-c", "owner-c", region_a="east", other="west")
        # Both heads are live, so publication can proceed but must carry both
        # into provenance rather than dropping one branch.
        published = self.publish("p", "lease-c", "owner-c")
        self.assertEqual(published["status"], "coalesced_advertised")
        body = self.db.execute("SELECT body FROM facts WHERE id=?", ("p-publish",)).fetchone()
        self.assertEqual(set(_json.loads(body["body"])["provenance"]),
                         {"ad-a1", "ad-a2", "ad-b"})

    def test_late_source_tombstone_quarantines_the_next_target_edition(self):
        result = build_assume(self)
        self.assertEqual(result["status"], "coalesced_advertised")
        first = self.reconcile("ed-1")
        self.assertEqual(first["view"]["records"][0]["canonical"], "harbors/alpha/beacon")
        self.assertEqual(first["view"]["records"][0]["sources"], ["ad-a", "ad-b"])
        # A lawful, late tombstone for B arrives at the coalescing observer.
        self.withdraw("late-tomb", "bravo", "lease-b", "owner-b", "west", ["ad-b"])
        self.confirm_tomb("bravo", "late-tomb", "west", "north")
        self.do("late-ship", "regional", "exchange", source="west", destination="east")
        self.do("late-w-feed", "regional", "exchange", source="north", destination="east")
        decision = self.reconcile("ed-2")["view"]["services"]["alpha"]["slots"]["coalesced:beacon"]
        self.assertEqual(decision["status"], "quarantined")
        # The whole canonical key stops being published; no stale alias leaks.
        self.assertEqual(self.reconcile("ed-2b")["view"]["records"], [])
        current = self.do("current-lookup", "catalog", "lookup", observer="east",
                          contract="national", consumer="dispatch", alias="signal")
        self.assertEqual(current["status"], "alias_missing")
        # B's counter-evidence is the recorded reason, not just a B-directory note.
        reasons = {r["source"] for item in decision["blocked"] for r in item["reasons"]}
        self.assertIn("bravo", reasons)
        # The already published edition remains exactly as it was.
        self.assertEqual(self.reconcile("ed-1-again")["status"], "unchanged")
        historical = self.do("history", "catalog", "lookup", observer="east", contract="national",
                             consumer="dispatch", alias="signal", revision=1)
        self.assertEqual(historical["canonical"], "harbors/alpha/beacon")

    def test_late_parallel_head_also_quarantines_the_next_target_edition(self):
        build_assume(self)
        self.reconcile("ed-1")
        # A new independent parallel head appears on source B after publication.
        self.announce("ad-b-fork", "bravo", "lease-b", "owner-b", "west", "dock-b-fork")
        self.do("fork-ship", "regional", "exchange", source="west", destination="east")
        slot = self.reconcile("ed-2")["view"]["services"]["alpha"]["slots"]["coalesced:beacon"]
        self.assertEqual(slot["status"], "quarantined")
        reasons = [r for item in slot["blocked"] for r in item["reasons"]]
        self.assertTrue(any(r["source"] == "bravo" and r["status"] == "source_counter_evidence"
                            for r in reasons))
        # The already published first edition is preserved verbatim.
        self.assertEqual(self.reconcile("ed-1-recheck")["status"], "unchanged")

    def test_restore_only_checks_the_current_service_tombstone_frontier(self):
        # Within one service, restore requires exactly that service's frontier;
        # the other service's tombs are invisible to this restore frame.
        self.announce("ad-a", "alpha", "lease-a", "owner-a", "east", "dock-a")
        self.announce("ad-b", "bravo", "lease-b", "owner-b", "west", "dock-b")
        self.withdraw("tomb-b", "bravo", "lease-b", "owner-b", "west", ["ad-b"])
        self.confirm_tomb("bravo", "tomb-b", "west", "north")
        self.gather()
        # Alpha, which has no tomb, must not be asked to restore B's frontier.
        wrong = self.do("wrong-restore", "regional", "announce", region="east", service="alpha",
                        slot=SLOT, lease="lease-a-proposal", owner="owner-a", address="dock-a2",
                        aliases=["signal"], weight=50, restore=["tomb-b"])
        self.assertEqual(wrong["status"], "wrong_tombstone_frontier")
        # B itself accepts only its own frontier.
        good = self.do("b-restore", "regional", "announce", region="west", service="bravo",
                       slot=SLOT, lease="lease-b-proposal", owner="owner-b", address="dock-b2",
                       aliases=["signal"], weight=50, restore=["tomb-b"])
        self.assertEqual(good["status"], "reinstated")

    def test_assume_route_preserves_contract_continuity_after_consumer_agreement(self):
        build_assume(self)
        self.reconcile("ed")
        # A consumer that approved the coalesced content keeps calling the
        # surviving alpha identity and reaches the merged publication.
        routed = self.route("via-alpha", "alpha")
        self.assertEqual(routed["status"], "alias_resolved")
        self.assertEqual(routed["routed_identity"], "alpha")
        # The retired source identity is not silently redirected.
        retired = self.route("via-bravo", "bravo")
        self.assertEqual(retired["status"], "identity_retired")
        self.assertEqual(retired["target"], "alpha")
        self.assertEqual(retired["continuity"], "assume")
        # A consumer that never approved cannot be carried along.
        call(self.db, "charter-2", "catalog", "charter", contract="other-deal",
             publisher="coordinator", consumer="rider", agreed_consumer="rider", mode="unified")
        stranger = self.do("stranger", "catalog", "route", observer="east", contract="other-deal",
                           consumer="rider", identity="alpha", slot=SLOT, alias="signal")
        self.assertEqual(stranger["status"], "consumer_approval_missing")

    def test_new_identity_requires_explicit_adoption_and_never_fakes_redirect(self):
        self.announce("ad-a", "alpha", "lease-a", "owner-a", "east", "dock-a")
        self.announce("ad-b", "bravo", "lease-b", "owner-b", "west", "dock-b")
        self.gather()
        self.plan("p-new", ["alpha", "bravo"], "charlie", "new")
        self.approve_owners("p-new", [("alpha", "lease-a", "owner-a"),
                                      ("bravo", "lease-b", "owner-b")])
        self.approve_consumers("p-new")
        self.attest("p-new", "alpha", "lease-a", "owner-a")
        self.attest("p-new", "bravo", "lease-b", "owner-b")
        self.activate("charlie", "lease-c", "owner-c", region_a="east", other="west")
        self.assertEqual(self.publish("p-new", "lease-c", "owner-c")["status"],
                         "coalesced_advertised")
        self.reconcile("ed")
        # Before adoption, calls to the new identity are refused, not auto-routed.
        before = self.route("charlie-blocked", "charlie")
        self.assertEqual(before["status"], "identity_adoption_required")
        # Old identities report retirement with an adoption requirement; no
        # legacy-version redirect is fabricated.
        old = self.route("alpha-retired", "alpha")
        self.assertEqual(old["status"], "identity_retired")
        self.assertTrue(old["adoption_required"])
        adopt = self.do("adopt", "catalog", "adopt", region="east", plan="p-new",
                        consumer="dispatch", contract="national")
        self.assertEqual(adopt["status"], "identity_adopted")
        after = self.route("charlie-ok", "charlie")
        self.assertEqual(after["status"], "alias_resolved")
        self.assertEqual(after["routed_identity"], "charlie")
        # Adoption cannot precede consumer approval.
        self.plan("p2", ["alpha", "bravo"], "delta", "new")
        no_approval = self.do("adopt-early", "catalog", "adopt", region="east", plan="p2",
                              consumer="dispatch", contract="national")
        self.assertEqual(no_approval["status"], "consumer_approval_missing")

    def test_historical_identity_queries_return_original_service_unchanged(self):
        # Publish an alpha-only edition before any coalescence exists.
        self.announce("ad-a", "alpha", "lease-a", "owner-a", "east", "dock-a")
        self.gather("pre")
        self.reconcile("pre-merge")
        # Now coalesce on top and publish again.
        self.announce("ad-b", "bravo", "lease-b", "owner-b", "west", "dock-b")
        self.gather("post")
        self.plan("p-hist", ["alpha", "bravo"], "alpha", "assume")
        self.approve_owners("p-hist", [("alpha", "lease-a", "owner-a"),
                                       ("bravo", "lease-b", "owner-b")])
        self.approve_consumers("p-hist")
        self.attest("p-hist", "alpha", "lease-a", "owner-a")
        self.attest("p-hist", "bravo", "lease-b", "owner-b")
        self.assertEqual(self.publish("p-hist", "lease-a", "owner-a")["status"],
                         "coalesced_advertised")
        self.reconcile("post-merge")
        # The historical revision still resolves the original alpha record and
        # is never rewritten to point at the coalesced content.
        hist = self.route("old-revision", "alpha", revision=1)
        self.assertEqual(hist["status"], "alias_resolved")
        self.assertEqual(hist["canonical"], "harbors/alpha/beacon")
        self.assertEqual(hist["routed_identity"], "alpha")

    def test_plan_is_immutable_and_governance_evidence_is_replayable(self):
        self.plan("p", ["alpha", "bravo"], "charlie", "new")
        # Re-sending the exact same command returns the stored decision.
        again = self.plan("p", ["alpha", "bravo"], "charlie", "new")
        self.assertEqual(again["status"], "merge_planned")
        # A different receipt reusing the same plan id cannot overwrite it.
        tamper = self.do("p-tamper", "coalesce", "plan", region="east", plan="p",
                         sources=["alpha", "bravo"], target="delta", mode="new",
                         consumers=["dispatch"])
        self.assertEqual(tamper["status"], "plan_immutable")
        self.assertTrue(audit(self.db)["verified"])

    def test_full_assume_coalescence_audit_replays_identically(self):
        build_assume(self)
        self.reconcile("ed")
        result = audit(self.db)
        self.assertTrue(result["verified"], result)
        self.reopen = getattr(self, "reopen", None)
        self.db.close()
        self.db = open_ledger(self.path)
        self.assertTrue(audit(self.db)["verified"])


if __name__ == "__main__":
    unittest.main()
