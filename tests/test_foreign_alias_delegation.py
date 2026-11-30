import unittest

from service_merge.journal import audit
from service_merge.store import open_ledger

from support import command


class ForeignDesk(unittest.TestCase):
    def setUp(self):
        self.db = open_ledger(":memory:")
        self.addCleanup(lambda: self.db.close())
        self.make_realm("alpha", ["a-east", "a-north", "a-west"])
        self.make_realm("beta", ["b-east", "b-north", "b-west"])
        self.make_realm("gamma", ["g-east", "g-north", "g-west"])

    def do(self, uid, lane, verb, **data):
        return command(self.db, uid, lane, verb, **data)

    def make_realm(self, realm, regions):
        result = self.do(f"realm-{realm}", "leases", "realm", realm=realm, regions=regions)
        self.assertEqual(result["status"], "realm_created")

    def activate(self, uid, realm, region, peer, service, owner):
        self.do(f"{uid}-propose", "leases", "propose", realm=realm, region=region, service=service,
                owner=owner, epoch=1, start=0, end=100)
        self.do(f"{uid}-to-{peer}", "regional", "exchange", realm=realm, source=region,
                destination=peer, facts=[f"{uid}-propose"])
        self.do(f"{uid}-v1", "leases", "vote", realm=realm, region=region, proposal=f"{uid}-propose")
        self.do(f"{uid}-v2", "leases", "vote", realm=realm, region=peer, proposal=f"{uid}-propose")
        self.do(f"{uid}-feed", "regional", "exchange", realm=realm, source=peer, destination=region,
                facts=[f"{uid}-v2"])

    def announce(self, uid, realm, region, service, slot, lease, owner, address, aliases):
        result = self.do(uid, "regional", "announce", realm=realm, region=region, service=service,
                         slot=slot, lease=lease, owner=owner, address=address, aliases=aliases, weight=10)
        self.assertEqual(result["status"], "advertised")

    def charter(self, uid, realm="alpha", observer="a-east", contract="catalog-a", consumer="dispatcher"):
        result = self.do(uid, "catalog", "charter", realm=realm, contract=contract,
                         publisher="coordinator", consumer=consumer, agreed_consumer=consumer,
                         mode="unified")
        self.assertEqual(result["status"], "contract_approved")

    def reconcile(self, uid, realm="alpha", observer="a-east", contract="catalog-a", consumer="dispatcher"):
        return self.do(uid, "catalog", "reconcile", realm=realm, observer=observer,
                       contract=contract, consumer=consumer)

    def lookup(self, uid, alias, realm="alpha", observer="a-east", contract="catalog-a",
               consumer="dispatcher", follow="foreign", binding_mode="live", **kwargs):
        return self.do(uid, "catalog", "lookup", realm=realm, observer=observer, contract=contract,
                       consumer=consumer, alias=alias, follow=follow, binding_mode=binding_mode, **kwargs)

    def delegate(self, uid, realm, region, alias, service, slot, lease, owner,
                 target_realm, target_alias, scope=None, not_before=0, not_after=70):
        return self.do(uid, "foreign", "delegate", realm=realm, region=region, alias=alias,
                       service=service, slot=slot, lease=lease, owner=owner,
                       target_realm=target_realm, target_alias=target_alias,
                       scope=["all"] if scope is None else scope,
                       not_before=not_before, not_after=not_after)

    def indorse(self, uid, realm, region, source_realm, source_alias, service, slot, lease, owner,
                scope=None, not_before=0, not_after=80):
        return self.do(uid, "foreign", "indorse", realm=realm, region=region,
                       source_realm=source_realm, source_alias=source_alias, service=service,
                       slot=slot, lease=lease, owner=owner,
                       scope=["all"] if scope is None else scope,
                       not_before=not_before, not_after=not_after)

    def relay(self, uid, kind, realm, region, credential):
        verb = f"relay-{kind}"
        parameter = "guarantee_id" if kind == "guarantee" else kind
        return self.do(uid, "foreign", verb, realm=realm, region=region, **{parameter: credential})

    def approve(self, uid, mode="live", alias="ferry", guarantee=None, realm="alpha",
                observer="a-east", consumer="dispatcher"):
        data = {"realm": realm, "observer": observer, "consumer": consumer, "alias": alias, "mode": mode}
        if guarantee is not None:
            data["guarantee"] = guarantee
        return self.do(uid, "catalog", "approve-binding", **data)

    def build_alpha_service(self):
        # alpha owns local alias "ferry" on service crossing/slot pier.
        self.activate("a-lease", "alpha", "a-east", "a-north", "crossing", "harbormaster")
        self.announce("a-ad", "alpha", "a-east", "crossing", "pier", "a-lease-propose",
                      "harbormaster", "alpha-dock", ["ferry"])

    def build_beta_service(self, slot="wharf", address="beta-dock", aliases=("ferry",)):
        self.activate("b-lease", "beta", "b-east", "b-north", "moorage", "dockmaster")
        self.announce("b-ad", "beta", "b-east", "moorage", slot, "b-lease-propose",
                      "dockmaster", address, list(aliases))

    def bilateral_pair(self, delegation="d1", indorsement="i1"):
        """Standard alpha -> beta delegation with both halves approved and relayed."""
        result = self.delegate(delegation, "alpha", "a-east", "ferry", "crossing", "pier",
                               "a-lease-propose", "harbormaster", "beta", "ferry")
        self.assertEqual(result["status"], "delegation_recorded")
        result = self.indorse(indorsement, "beta", "b-east", "alpha", "ferry", "moorage", "wharf",
                              "b-lease-propose", "dockmaster")
        self.assertEqual(result["status"], "indorsement_recorded")
        self.assertEqual(self.relay("r-i", "indorsement", "alpha", "a-east", indorsement)["status"],
                         "indorsement_relayed")


class BilateralAuthorizationTest(ForeignDesk):
    def test_local_advertisement_alone_never_yields_a_foreign_callable_address(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        # Both realms carry legitimate advertisements, but no delegation exists at all.
        edition = self.reconcile("ed1")
        self.assertEqual(edition["view"]["foreign_aliases"], [])
        # The local alias still resolves locally; the foreign path has nothing callable.
        local = self.lookup("q-local", "ferry", follow="local")
        self.assertEqual(local["status"], "alias_resolved")
        foreign = self.lookup("q-foreign", "ferry")
        self.assertEqual(foreign["status"], "alias_missing")

    def test_delegation_without_target_indorsement_is_unprovable(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.assertEqual(self.delegate("d1", "alpha", "a-east", "ferry", "crossing", "pier",
                                       "a-lease-propose", "harbormaster", "beta", "ferry")["status"],
                         "delegation_recorded")
        self.reconcile("ed1")
        self.approve("bind", "live")
        result = self.lookup("q1", "ferry")
        self.assertEqual(result["status"], "unprovable")
        self.assertEqual(result["reason"], "target_indorsement_evidence_missing")

    def test_indorsement_without_source_delegation_is_unprovable(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.assertEqual(self.indorse("i1", "beta", "b-east", "alpha", "ferry", "moorage", "wharf",
                                      "b-lease-propose", "dockmaster")["status"],
                         "indorsement_recorded")
        self.relay("r-i", "indorsement", "alpha", "a-east", "i1")
        self.reconcile("ed1")
        # No delegation descriptor means the alias is not even a foreign index entry.
        self.assertEqual(self.lookup("q1", "ferry")["status"], "alias_missing")

    def test_source_lease_ticket_cannot_replace_target_published_authorization(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.delegate("d1", "alpha", "a-east", "ferry", "crossing", "pier",
                      "a-lease-propose", "harbormaster", "beta", "ferry")
        # A second alpha lease is no substitute for beta's own indorsement.
        self.activate("a-extra", "alpha", "a-west", "a-north", "crossing", "harbormaster")
        self.reconcile("ed1")
        self.approve("bind", "live")
        result = self.lookup("q1", "ferry")
        self.assertEqual(result["reason"], "target_indorsement_evidence_missing")

    def test_complete_bilateral_evidence_resolves_to_target_canonical_identity(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()
        edition = self.reconcile("ed1")
        self.assertEqual(edition["view"]["foreign_aliases"], ["ferry"])
        self.approve("bind", "live")
        result = self.lookup("q1", "ferry")
        self.assertEqual(result["status"], "foreign_alias_resolved")
        self.assertEqual(result["binding"], "live")
        self.assertEqual(result["canonical"], "beta/moorage/wharf")
        self.assertEqual(result["hops"], 1)

    def test_delegate_requires_the_alias_owner_and_a_live_local_advertisement(self):
        self.build_alpha_service()
        self.build_beta_service()
        # Wrong owner cannot register the source half.
        self.assertEqual(self.delegate("d-bad", "alpha", "a-east", "ferry", "crossing", "pier",
                                       "a-lease-propose", "impostor", "beta", "ferry")["status"],
                         "lease_not_authorized")
        # A delegation cannot invent an alias that no live advertisement carries.
        self.assertEqual(self.delegate("d-ghost", "alpha", "a-east", "ghost", "crossing", "pier",
                                       "a-lease-propose", "harbormaster", "beta", "ferry")["status"],
                         "alias_not_live")


class ObserverEvidenceTest(ForeignDesk):
    def test_observer_without_relayed_evidence_cannot_use_global_database_facts(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()
        # a-west receives every fact and credential, then loses only the target indorsement.
        self.do("share-all", "regional", "exchange", realm="alpha", source="a-east",
                destination="a-west")
        self.db.execute("DELETE FROM indorsement_knowledge WHERE region='a-west'")
        self.charter("ch-west", observer="a-west", contract="catalog-west")
        self.reconcile("ed-west", observer="a-west", contract="catalog-west")
        self.do("bind-west", "catalog", "approve-binding", realm="alpha", observer="a-west",
                consumer="dispatcher", alias="ferry", mode="live")
        result = self.lookup("q-west", "ferry", observer="a-west", contract="catalog-west")
        self.assertEqual(result["status"], "unprovable")
        self.assertEqual(result["reason"], "target_indorsement_evidence_missing")
        # Once the missing evidence propagates, the same observer can prove the full chain.
        self.do("share-creds", "regional", "exchange", realm="alpha", source="a-east",
                destination="a-west")
        result = self.lookup("q-west-now", "ferry", observer="a-west", contract="catalog-west")
        self.assertEqual(result["canonical"], "beta/moorage/wharf")

    def test_prior_successful_lookup_is_not_a_cache_exit_for_later_evidence_loss(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()
        self.reconcile("ed1")
        self.approve("bind", "live")
        first = self.lookup("q1", "ferry")
        self.assertEqual(first["status"], "foreign_alias_resolved")
        # The observer's evidence set loses the indorsement knowledge (no network, local forget).
        self.db.execute("DELETE FROM indorsement_knowledge WHERE indorsement='i1@alpha'")
        result = self.lookup("q2", "ferry")
        self.assertEqual(result["status"], "unprovable")
        self.assertEqual(result["reason"], "target_indorsement_evidence_missing")

    def test_a_newer_native_indorsement_unknown_to_observer_is_not_used_as_evidence(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()
        self.reconcile("ed1")
        self.approve("bind", "live")
        # Target publishes a fresh indorsement, but alpha never receives it; the only copy the
        # observer holds is the revoked relay of the old one. A global row must not rescue lookup.
        self.do("rev-old", "foreign", "revoke-indorsement", realm="beta", region="b-east",
                indorsement="i1")
        self.relay("r-old-rev", "indorsement", "alpha", "a-east", "i1")
        # A live target advertisement on the new slot carrying the same delegated alias.
        self.announce("b-fresh-ad", "beta", "b-east", "moorage", "jetty", "b-lease-propose",
                      "dockmaster", "beta-jetty", ["ferry"])
        self.indorse("i-fresh", "beta", "b-east", "alpha", "ferry", "moorage", "jetty",
                     "b-lease-propose", "dockmaster")
        result = self.lookup("q-stale", "ferry")
        self.assertEqual(result["status"], "unprovable")
        self.assertEqual(result["reason"], "target_indorsement_revoked")
        # After the fresh evidence actually propagates, the new target becomes provable.
        self.relay("r-fresh", "indorsement", "alpha", "a-east", "i-fresh")
        current = self.lookup("q-fresh", "ferry")
        self.assertEqual(current["status"], "foreign_alias_resolved")
        self.assertEqual(current["canonical"], "beta/moorage/jetty")


class CycleAndNarrowingTest(ForeignDesk):
    def _alpha_beta_pair(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()

    def test_two_realm_mutual_alias_loop_has_no_resolution_exit(self):
        self._alpha_beta_pair()
        # beta delegates the same alias back to alpha, scoped more narrowly and for less time.
        # The window stays active at the current moment so the structural cycle, not expiry, fires.
        back = self.delegate("d-back", "beta", "b-east", "ferry", "moorage", "wharf",
                             "b-lease-propose", "dockmaster", "alpha", "ferry",
                             scope=["cargo"], not_before=0, not_after=60)
        self.assertEqual(back["status"], "delegation_recorded")
        back_indorsement = self.indorse("i-back", "alpha", "a-east", "beta", "ferry",
                                        "crossing", "pier", "a-lease-propose", "harbormaster",
                                        scope=["cargo"], not_before=0, not_after=65)
        self.assertEqual(back_indorsement["status"], "indorsement_recorded")
        self.relay("r-back", "indorsement", "beta", "b-east", "i-back")
        self.relay("r-d-back", "delegation", "alpha", "a-east", "d-back")
        self.reconcile("ed1")
        self.approve("bind", "live")
        result = self.lookup("q1", "ferry")
        self.assertEqual(result["status"], "unprovable")
        self.assertEqual(result["reason"], "delegation_cycle")
        # A historical successful resolution cannot exist before the loop, and the cached
        # descriptor in the edition still re-walks to the same cycle verdict.
        self.assertEqual(self.lookup("q2", "ferry")["reason"], "delegation_cycle")

    def test_redelegation_must_strictly_narrow_scope_and_window_per_hop(self):
        self._alpha_beta_pair()
        # gamma service that beta would point at through a second hop.
        self.activate("g-lease", "gamma", "g-east", "g-north", "terminal", "gatekeeper")
        self.announce("g-ad", "gamma", "g-east", "terminal", "berth", "g-lease-propose",
                      "gatekeeper", "gamma-dock", ["ferry"])
        # Equal scope/window is rejected as non-narrowing.
        wide = self.delegate("d-wide", "beta", "b-east", "ferry", "moorage", "wharf",
                             "b-lease-propose", "dockmaster", "gamma", "ferry",
                             scope=["all"], not_before=0, not_after=90)
        self.assertEqual(wide["status"], "delegation_recorded")
        wide_ind = self.indorse("i-wide", "gamma", "g-east", "beta", "ferry", "terminal", "berth",
                                "g-lease-propose", "gatekeeper", scope=["all"], not_before=0,
                                not_after=90)
        self.assertEqual(wide_ind["status"], "indorsement_recorded")
        self.relay("r-wide-ind", "indorsement", "beta", "b-east", "i-wide")
        self.relay("r-wide-d", "delegation", "alpha", "a-east", "d-wide")
        self.relay("r-wide-ind2", "indorsement", "gamma", "g-east", "i1")
        self.reconcile("ed-bad")
        self.approve("bind-bad", "live")
        result = self.lookup("q-bad", "ferry")
        self.assertEqual(result["status"], "unprovable")
        self.assertEqual(result["reason"], "scope_not_narrowed")

    def test_chain_longer_than_three_hops_is_refused(self):
        # Five realms make a genuinely four-hop chain with no repeated node, so the
        # three-hop depth guard fires on its own rather than being masked by a cycle.
        self.make_realm("delta", ["d-east", "d-north", "d-west"])
        self.make_realm("epsilon", ["e-east", "e-north", "e-west"])
        self._alpha_beta_pair()
        self.activate("g-lease", "gamma", "g-east", "g-north", "terminal", "gatekeeper")
        self.announce("g-ad", "gamma", "g-east", "terminal", "berth", "g-lease-propose",
                      "gatekeeper", "gamma-dock", ["ferry", "launch"])
        hop2 = self.delegate("d2", "beta", "b-east", "ferry", "moorage", "wharf",
                             "b-lease-propose", "dockmaster", "gamma", "ferry",
                             scope=["cargo", "fuel"], not_before=0, not_after=60)
        self.assertEqual(hop2["status"], "delegation_recorded")
        ind2 = self.indorse("i2", "gamma", "g-east", "beta", "ferry", "terminal", "berth",
                            "g-lease-propose", "gatekeeper", scope=["cargo", "fuel"],
                            not_before=0, not_after=65)
        self.assertEqual(ind2["status"], "indorsement_recorded")
        self.relay("r-i2", "indorsement", "beta", "b-east", "i2")
        self.relay("r-d2", "delegation", "alpha", "a-east", "d2")
        self.relay("r-i2-alpha", "indorsement", "alpha", "a-east", "i2")
        # A third hop gamma -> delta, narrowed to a strict label subset and a shorter window.
        self.activate("d-lease", "delta", "d-east", "d-north", "endpoint", "warden")
        self.announce("d-ad", "delta", "d-east", "endpoint", "slip", "d-lease-propose",
                      "warden", "delta-dock", ["ferry"])
        hop3 = self.delegate("d3", "gamma", "g-east", "ferry", "terminal", "berth",
                             "g-lease-propose", "gatekeeper", "delta", "ferry",
                             scope=["cargo"], not_before=0, not_after=50)
        self.assertEqual(hop3["status"], "delegation_recorded")
        ind3 = self.indorse("i3", "delta", "d-east", "gamma", "ferry", "endpoint", "slip",
                            "d-lease-propose", "warden", scope=["cargo", "fuel"],
                            not_before=0, not_after=55)
        self.assertEqual(ind3["status"], "indorsement_recorded")
        self.relay("r-i3", "indorsement", "gamma", "g-east", "i3")
        self.relay("r-d3", "delegation", "alpha", "a-east", "d3")
        self.relay("r-i3-alpha", "indorsement", "alpha", "a-east", "i3")
        # The fourth hop delta -> epsilon is well-formed but past the three-hop ceiling.
        self.activate("e-lease", "epsilon", "e-east", "e-north", "farpoint", "keeper")
        self.announce("e-ad", "epsilon", "e-east", "farpoint", "quay", "e-lease-propose",
                      "keeper", "epsilon-dock", ["ferry"])
        hop4 = self.delegate("d4", "delta", "d-east", "ferry", "endpoint", "slip",
                             "d-lease-propose", "warden", "epsilon", "ferry",
                             scope=["cargo"], not_before=0, not_after=40)
        self.assertEqual(hop4["status"], "delegation_recorded")
        ind4 = self.indorse("i4", "epsilon", "e-east", "delta", "ferry", "farpoint", "quay",
                            "e-lease-propose", "keeper", scope=["cargo"],
                            not_before=0, not_after=45)
        self.assertEqual(ind4["status"], "indorsement_recorded")
        self.relay("r-i4", "indorsement", "delta", "d-east", "i4")
        self.relay("r-d4", "delegation", "alpha", "a-east", "d4")
        self.relay("r-i4-alpha", "indorsement", "alpha", "a-east", "i4")
        self.reconcile("ed1")
        self.approve("bind", "live")
        result = self.lookup("q1", "ferry")
        self.assertEqual(result["status"], "unprovable")
        self.assertEqual(result["reason"], "delegation_depth_exceeded")
        self.assertEqual(result["limit"], 3)

    def test_valid_two_hop_chain_resolves_with_narrowed_scope(self):
        self._alpha_beta_pair()
        self.activate("g-lease", "gamma", "g-east", "g-north", "terminal", "gatekeeper")
        self.announce("g-ad", "gamma", "g-east", "terminal", "berth", "g-lease-propose",
                      "gatekeeper", "gamma-dock", ["ferry"])
        self.assertEqual(self.delegate("d2", "beta", "b-east", "ferry", "moorage", "wharf",
                                       "b-lease-propose", "dockmaster", "gamma", "ferry",
                                       scope=["cargo"], not_before=0, not_after=60)["status"],
                         "delegation_recorded")
        self.assertEqual(self.indorse("i2", "gamma", "g-east", "beta", "ferry", "terminal",
                                      "berth", "g-lease-propose", "gatekeeper",
                                      scope=["cargo", "fuel"], not_before=0,
                                      not_after=65)["status"], "indorsement_recorded")
        self.relay("r-i2", "indorsement", "beta", "b-east", "i2")
        self.relay("r-d2", "delegation", "alpha", "a-east", "d2")
        # The source observer must also hold every hop's target evidence, not just the first.
        self.relay("r-i2-alpha", "indorsement", "alpha", "a-east", "i2")
        self.reconcile("ed1")
        self.approve("bind", "live")
        result = self.lookup("q1", "ferry")
        self.assertEqual(result["status"], "foreign_alias_resolved")
        self.assertEqual(result["canonical"], "gamma/terminal/berth")
        self.assertEqual(result["hops"], 2)


class BindingContractTest(ForeignDesk):
    def _guaranteed_pair(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()
        guarantee = self.do("g1", "foreign", "guarantee", realm="beta", region="b-east",
                            indorsement="i1", scope=["cargo"], not_before=0, not_after=70)
        self.assertEqual(guarantee["status"], "guarantee_recorded")
        self.assertEqual(self.relay("r-g1", "guarantee", "alpha", "a-east", "g1")["status"],
                         "guarantee_relayed")

    def test_live_follows_updated_target_but_fixed_returns_pinned_identity_under_guarantee(self):
        self._guaranteed_pair()
        self.reconcile("ed1")
        self.approve("live-bind", "live")
        self.approve("fixed-bind", "fixed", guarantee="g1@alpha")
        baseline = self.lookup("live-1", "ferry")
        pinned = self.lookup("fixed-1", "ferry", binding_mode="fixed")
        self.assertEqual(baseline["canonical"], "beta/moorage/wharf")
        self.assertEqual(pinned["canonical"], "beta/moorage/wharf")
        self.assertEqual(pinned["binding"], "fixed")
        self.assertEqual(pinned["freshness"], "pinned_for_guarantee_window")

        # Target owner legally updates the advertisement to a new slot and re-indorses.
        self.announce("b-ad-2", "beta", "b-east", "moorage", "jetty", "b-lease-propose",
                      "dockmaster", "beta-dock-2", ["ferry"])
        self.assertEqual(self.do("rev-i1", "foreign", "revoke-indorsement", realm="beta",
                                 region="b-east", indorsement="i1")["status"],
                         "indorsement_revoked")
        self.assertEqual(self.indorse("i2", "beta", "b-east", "alpha", "ferry", "moorage",
                                      "jetty", "b-lease-propose", "dockmaster",
                                      not_before=0, not_after=80)["status"],
                         "indorsement_recorded")
        # Propagate both the revocation fence and the new indorsement.
        self.assertEqual(self.relay("r-i1-rev", "indorsement", "alpha", "a-east", "i1")["status"],
                         "indorsement_relayed")
        self.assertEqual(self.relay("r-i2", "indorsement", "alpha", "a-east", "i2")["status"],
                         "indorsement_relayed")
        self.reconcile("ed2")

        live_now = self.lookup("live-2", "ferry")
        fixed_now = self.lookup("fixed-2", "ferry", binding_mode="fixed")
        self.assertEqual(live_now["status"], "foreign_alias_resolved")
        self.assertEqual(live_now["canonical"], "beta/moorage/jetty")
        self.assertEqual(fixed_now["status"], "foreign_alias_resolved")
        self.assertEqual(fixed_now["canonical"], "beta/moorage/wharf")

    def test_fixed_binding_requires_a_target_owner_guarantee(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()
        self.reconcile("ed1")
        self.assertEqual(self.approve("no-guarantee", "fixed")["status"],
                         "fixed_binding_requires_guarantee")
        missing = self.approve("ghost", "fixed", guarantee="nope@alpha")
        self.assertEqual(missing["status"], "guarantee_evidence_missing")

    def test_guarantee_cannot_exceed_its_indorsement_scope_or_window(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        # Source delegation bounded to cargo; target indorsement grants cargo only until 80.
        self.assertEqual(self.delegate("d1", "alpha", "a-east", "ferry", "crossing", "pier",
                                       "a-lease-propose", "harbormaster", "beta", "ferry",
                                       scope=["cargo"], not_before=0, not_after=80)["status"],
                         "delegation_recorded")
        self.assertEqual(self.indorse("i-narrow", "beta", "b-east", "alpha", "ferry", "moorage",
                                      "wharf", "b-lease-propose", "dockmaster",
                                      scope=["cargo"], not_before=0, not_after=80)["status"],
                         "indorsement_recorded")
        too_wide = self.do("g-wide", "foreign", "guarantee", realm="beta", region="b-east",
                           indorsement="i-narrow", scope=["all"], not_before=0, not_after=70)
        self.assertEqual(too_wide["status"], "guarantee_scope_exceeds_indorsement")
        too_long = self.do("g-long", "foreign", "guarantee", realm="beta", region="b-east",
                           indorsement="i-narrow", scope=["cargo"], not_before=0, not_after=99)
        self.assertEqual(too_long["status"], "guarantee_window_exceeds_indorsement")
        # A guarantee inside both bounds is accepted.
        inside = self.do("g-ok", "foreign", "guarantee", realm="beta", region="b-east",
                         indorsement="i-narrow", scope=["cargo"], not_before=0, not_after=70)
        self.assertEqual(inside["status"], "guarantee_recorded")


class RevocationAndHistoryTest(ForeignDesk):
    def test_target_authorization_revocation_changes_next_lookup_while_history_is_untouched(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()
        self.reconcile("ed1")
        self.approve("bind", "live")
        first = self.lookup("q1", "ferry")
        self.assertEqual(first["status"], "foreign_alias_resolved")
        self.assertEqual(first["revision"], 1)

        # Target-side revocation, synthesized back into the source realm's evidence.
        self.assertEqual(self.do("rev-i1", "foreign", "revoke-indorsement", realm="beta",
                                 region="b-east", indorsement="i1")["status"],
                         "indorsement_revoked")
        relayed = self.relay("r-rev", "indorsement", "alpha", "a-east", "i1")
        self.assertTrue(relayed["revoked"])
        # The local materialized descriptor is unchanged, so no new edition is needed;
        # the revocation changes the lookup result because every call re-walks live evidence.
        self.assertEqual(self.reconcile("ed2")["status"], "unchanged")
        current = self.lookup("q2", "ferry")
        self.assertEqual(current["status"], "unprovable")
        self.assertEqual(current["reason"], "target_indorsement_revoked")
        self.assertEqual(current["revision"], 1)

    def test_source_delegation_revocation_removes_callable_address_even_without_ad_change(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()
        self.reconcile("ed1")
        self.approve("bind", "live")
        self.assertEqual(self.lookup("q1", "ferry")["status"], "foreign_alias_resolved")
        self.assertEqual(self.do("rev-d1", "foreign", "revoke-delegation", realm="alpha",
                                 region="a-east", delegation="d1")["status"],
                         "delegation_revoked")
        edition = self.reconcile("ed2")
        self.assertEqual(edition["view"]["foreign_aliases"], [])
        # The foreign path no longer publishes any callable address, while the local
        # advertisement still owns the alias for local consumers.
        self.assertEqual(self.lookup("q2", "ferry")["status"], "alias_missing")
        local = self.lookup("q2-local", "ferry", follow="local")
        self.assertEqual(local["status"], "alias_resolved")

    def test_guarantee_revocation_fence_propagates_to_fixed_binding(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()
        self.do("g1", "foreign", "guarantee", realm="beta", region="b-east", indorsement="i1",
                scope=["cargo"], not_before=0, not_after=70)
        self.relay("r-g1", "guarantee", "alpha", "a-east", "g1")
        self.reconcile("ed1")
        self.approve("fixed-bind", "fixed", guarantee="g1@alpha")
        self.assertEqual(self.lookup("q1", "ferry", binding_mode="fixed")["status"], "foreign_alias_resolved")
        self.do("rev-g1", "foreign", "revoke-guarantee", realm="beta", region="b-east",
                guarantee_id="g1")
        relayed = self.relay("r-g-rev", "guarantee", "alpha", "a-east", "g1")
        self.assertTrue(relayed["revoked"])
        result = self.lookup("q2", "ferry", binding_mode="fixed")
        self.assertEqual(result["status"], "unprovable")
        self.assertEqual(result["reason"], "guarantee_revoked")

    def test_expired_lease_window_ends_delegation_without_any_revocation_command(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.assertEqual(self.delegate("d-short", "alpha", "a-east", "ferry", "crossing", "pier",
                                       "a-lease-propose", "harbormaster", "beta", "ferry",
                                       not_before=0, not_after=12)["status"],
                         "delegation_recorded")
        self.assertEqual(self.indorse("i-short", "beta", "b-east", "alpha", "ferry", "moorage",
                                      "wharf", "b-lease-propose", "dockmaster",
                                      not_before=0, not_after=12)["status"],
                         "indorsement_recorded")
        self.relay("r-i", "indorsement", "alpha", "a-east", "i-short")
        self.reconcile("ed1")
        self.approve("bind", "live")
        self.assertEqual(self.lookup("q1", "ferry")["canonical"], "beta/moorage/wharf")
        self.do("tick", "leases", "advance", realm="alpha", moment=12)
        result = self.lookup("q2", "ferry")
        self.assertEqual(result["status"], "unprovable")
        self.assertEqual(result["reason"], "delegation_expired")

    def test_historical_edition_keeps_its_basis_but_old_success_is_not_current_authorization(self):
        self.build_alpha_service()
        self.build_beta_service()
        self.charter("ch")
        self.bilateral_pair()
        first_edition = self.reconcile("ed1")
        self.assertEqual(first_edition["revision"], 1)
        self.approve("bind", "live")
        old = self.lookup("old", "ferry", revision=1)
        self.assertEqual(old["status"], "foreign_alias_resolved")
        self.do("rev-i1", "foreign", "revoke-indorsement", realm="beta", region="b-east",
                indorsement="i1")
        self.relay("r-rev", "indorsement", "alpha", "a-east", "i1")
        self.reconcile("ed2")
        # The stored edition document is byte-identical to the original publication basis.
        stored = self.db.execute(
            "SELECT document FROM editions WHERE revision=1").fetchone()["document"]
        self.assertIn('"foreign_aliases":["ferry"]', stored)
        # Asking the historical edition still re-walks *current* evidence: no cached success.
        historical = self.lookup("hist", "ferry", revision=1)
        self.assertEqual(historical["status"], "unprovable")
        self.assertEqual(historical["reason"], "target_indorsement_revoked")
        self.assertEqual(historical["revision"], 1)
        self.assertTrue(audit(self.db)["verified"])


if __name__ == "__main__":
    unittest.main()
