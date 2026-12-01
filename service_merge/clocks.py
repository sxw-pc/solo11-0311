"""Clock-domain proof engine for cross-datacenter lease validity.

A realm may register a synthetic clock domain of up to three *sites* (its own
regions).  Every site only exposes a logical reading; the ledger never reads a
system clock.  Real time is never observed directly, only bounded through
explicitly registered calibration evidence.

Two evidence contracts are supported, and a publication names the one it relies on:

* ``independent``: per-site offset envelopes.  Each envelope is an independent
  source and states ``offset = T - reading`` within ``[lo, hi]`` over its
  applicability interval.  Independent envelopes of the same site may be
  intersected (they can only narrow each other); an empty intersection is a
  contradiction.
* ``joint``: a common calibration pairing the sites' clocks.  A joint bounds the
  reading difference ``reading(b) - reading(a)`` (equivalently
  ``offset(a) - offset(b)``).  Each joint carries a ``correlation_group``: the
  paired samples that produced it are one correlated body of evidence.  A group
  may be registered only once, so one set of related samples can never be
  re-counted as several independent narrowings.

All arithmetic is interval arithmetic over integer ticks.  A result is a
*feasible set* — every real time consistent with the adopted evidence.  No
averages, best estimates or direct subtraction of two sites' readings are used.
A lease can authorize an observation only when **every** feasible true time of
the observer's reading falls inside the lease's half-open issuer-clock window.
"""

import json

from .store import LedgerError, first, label, labels, packed, tick, window

CONTRACTS = ("independent", "joint")
LIMIT = 10**10
SITE_LIMIT = 3


# --------------------------------------------------------------------------- #
# Pure interval engine (no database, no system clock)
# --------------------------------------------------------------------------- #

def tighten(envelopes, joints):
    """Propagate offset interval constraints until a fixed point.

    ``envelopes`` maps site -> [lo, hi] offset bounds.
    ``joints`` is a list of (site_a, site_b, lo, hi) bounding
    ``offset(a) - offset(b) in [lo, hi]``.

    Returns the tightened offset bounds, or ``None`` when the constraints
    contradict each other (a feasible set became empty).
    """
    bounds = {site: list(span) for site, span in envelopes.items()}
    for _ in range(64):
        changed = False
        for a, b, lo, hi in joints:
            if a not in bounds or b not in bounds:
                return None
            alo, ahi = bounds[a]
            blo, bhi = bounds[b]
            # offset(a) - offset(b) in [lo, hi]
            new_a_lo = max(alo, blo + lo)
            new_a_hi = min(ahi, bhi + hi)
            new_b_lo = max(blo, alo - hi)
            new_b_hi = min(bhi, ahi - lo)
            if new_a_lo > new_a_hi or new_b_lo > new_b_hi:
                return None
            if (new_a_lo, new_a_hi) != (alo, ahi):
                bounds[a] = [new_a_lo, new_a_hi]
                changed = True
            if (new_b_lo, new_b_hi) != (blo, bhi):
                bounds[b] = [new_b_lo, new_b_hi]
                changed = True
        if not changed:
            return {site: tuple(span) for site, span in bounds.items()}
    return None


def true_interval(reading, offset_span):
    """Feasible true times T = reading + offset for one site."""
    lo, hi = offset_span
    return (reading + lo, reading + hi)


def evaluate(readings, envelopes, joints, observer, issuer, start, end):
    """Conservative proof of whether an issuer-clock lease covers an observation.

    Returns a structured proof.  ``state`` is one of:

    * ``granted``    — every feasible true time lies in [start, end);
    * ``expired``    — every feasible true time is at/after ``end``;
    * ``not_started``— every feasible true time is before ``start``;
    * ``uncertain``  — the feasible set straddles a boundary, so publication is
      impossible without stronger evidence.
    """
    if observer not in readings or issuer not in readings:
        raise LedgerError("clock proof references an unregistered site reading")
    tight = tighten(envelopes, joints)
    if tight is None:
        return {"state": "evidence_conflict", "conflict": sorted(set(envelopes) | {s for j in joints for s in j[:2]})}
    observer_span = tight[observer]
    issuer_span = tight[issuer]
    observer_true = true_interval(readings[observer], observer_span)
    issuer_true = true_interval(readings[issuer], issuer_span)
    # r_issuer = T - offset_issuer, with T ranging over the observer's feasible
    # true-time interval (the observation's whole feasible set).
    reading_issuer = (observer_true[0] - issuer_span[1], observer_true[1] - issuer_span[0])
    # The lease [start, end) on the issuer clock maps to this true-time window.
    validity = (start + issuer_span[0], end + issuer_span[1])
    if observer_true[0] >= validity[0] and observer_true[1] < validity[1]:
        state = "granted"
    elif observer_true[0] >= validity[1]:
        state = "expired"
    elif observer_true[1] < validity[0]:
        state = "not_started"
    else:
        state = "uncertain"
    return {
        "state": state,
        "observer": observer,
        "issuer": issuer,
        "observer_reading": readings[observer],
        "issuer_reading_interval": list(reading_issuer),
        "observer_true_interval": list(observer_true),
        "issuer_true_interval": list(issuer_true),
        "validity_true_window": list(validity),
        "offset_bounds": {site: list(span) for site, span in sorted(tight.items())},
        "lease_window": [start, end],
    }


# --------------------------------------------------------------------------- #
# Ledger-backed domain and evidence registration
# --------------------------------------------------------------------------- #

def domain_row(db, realm):
    return first(db, "SELECT * FROM clock_domains WHERE realm=?", label(realm))


def define_domain(db, event, realm, sites):
    window(db, realm)
    members = sorted(labels(sites, SITE_LIMIT))
    if not 1 <= len(members) <= SITE_LIMIT:
        raise LedgerError("a clock domain allows 1..3 sites")
    scope = window(db, realm)
    allowed = set(json.loads(scope["regions"]))
    if set(members) - allowed:
        raise LedgerError("clock sites must be realm regions")
    if domain_row(db, realm) is not None:
        return {"status": "domain_immutable"}
    db.execute("INSERT INTO clock_domains VALUES (?,?)", (realm, packed(members)))
    db.executemany("INSERT INTO site_clocks VALUES (?,?,0)", ((realm, site) for site in members))
    return {"status": "clock_domain_defined", "sites": members}


def _require_site(db, realm, site):
    domain = domain_row(db, realm)
    if domain is None:
        raise LedgerError("clock domain is not defined")
    if label(site) not in json.loads(domain["sites"]):
        raise LedgerError(f"unknown clock site {site}")
    return domain


def advance_site(db, event, realm, site, reading):
    _require_site(db, realm, site)
    tick(reading)
    prior = first(db, "SELECT reading FROM site_clocks WHERE realm=? AND site=?", realm, site)["reading"]
    if reading < prior:
        return {"status": "clock_regression", "site": site, "reading": prior}
    db.execute("UPDATE site_clocks SET reading=? WHERE realm=? AND site=?", (reading, realm, site))
    return {"status": "site_clock_advanced", "site": site, "reading": reading}


def add_envelope(db, event, realm, source, site, lo, hi, drift, valid_from, valid_until):
    _require_site(db, realm, site)
    label(source)
    tick(lo, -LIMIT, LIMIT)
    tick(hi, -LIMIT, LIMIT)
    if lo > hi:
        raise LedgerError("envelope lower bound exceeds upper bound")
    tick(drift, 0, LIMIT)
    tick(valid_from)
    tick(valid_until)
    if valid_from >= valid_until:
        raise LedgerError("applicability interval must be half-open and non-empty")
    # A newer envelope from the very same source supersedes the old one instead
    # of double-counting the same measurement chain.
    db.execute("UPDATE calibrations SET superseded=1 WHERE realm=? AND kind='envelope' AND source=? AND site=?",
               (realm, source, site))
    db.execute("""INSERT INTO calibrations
                  (id,realm,kind,source,site,sites,lo,hi,difference,drift,valid_from,valid_until,
                   correlation_group,samples,superseded)
                  VALUES (?,?, 'envelope', ?, ?, NULL, ?, ?, NULL, ?, ?, ?, NULL, NULL, 0)""",
               (event, realm, source, site, lo, hi, drift, valid_from, valid_until))
    return {"status": "envelope_recorded", "calibration": event, "site": site,
            "offset_bounds": [lo, hi], "applicability": [valid_from, valid_until]}


def add_joint(db, event, realm, source, sites, difference, drift, valid_from, valid_until,
              correlation_group, samples=None):
    label(source)
    label(correlation_group)
    pair = labels(sites, 2)
    if len(pair) != 2:
        raise LedgerError("a common calibration pairs exactly two sites")
    _require_site(db, realm, pair[0])
    _require_site(db, realm, pair[1])
    tick(difference, -LIMIT, LIMIT)
    tick(drift, 0, LIMIT)
    tick(valid_from)
    tick(valid_until)
    if valid_from >= valid_until:
        raise LedgerError("applicability interval must be half-open and non-empty")
    chosen = labels([] if samples is None else samples, 8)
    # The paired samples are one correlated body of evidence: the same group may
    # never be admitted twice as if it were independent evidence.
    if first(db, "SELECT 1 FROM calibrations WHERE realm=? AND correlation_group=? AND superseded=0",
             realm, correlation_group) is not None:
        return {"status": "correlated_evidence_reused", "correlation_group": correlation_group}
    db.execute("UPDATE calibrations SET superseded=1 WHERE realm=? AND kind='joint' AND source=?",
               (realm, source))
    db.execute("""INSERT INTO calibrations
                  (id,realm,kind,source,site,sites,lo,hi,difference,drift,valid_from,valid_until,
                   correlation_group,samples,superseded)
                  VALUES (?,?, 'joint', ?, NULL, ?, NULL, NULL, ?, ?, ?, ?, ?, ?, 0)""",
               (event, realm, source, packed(pair), difference, drift, valid_from, valid_until,
                correlation_group, packed(chosen)))
    return {"status": "joint_calibration_recorded", "calibration": event, "sites": pair,
            "reading_difference": difference, "correlation_group": correlation_group,
            "applicability": [valid_from, valid_until]}


# --------------------------------------------------------------------------- #
# Evidence loading and lease evaluation against the ledger
# --------------------------------------------------------------------------- #

def _active(db, realm, kind):
    return [dict(row) for row in db.execute(
        "SELECT * FROM calibrations WHERE realm=? AND kind=? AND superseded=0 ORDER BY id",
        (realm, kind))]


def _applicable(row, observer_true):
    """A calibration is current only over its declared applicability interval.

    The check is interval overlap against the observation's whole feasible
    true-time set: once no feasible time remains inside the interval, the
    calibration has expired and may no longer authorize anything.
    """
    return not (observer_true[1] < row["valid_from"] or observer_true[0] >= row["valid_until"])


def load_context(db, realm, observer, issuer, policy):
    if policy not in CONTRACTS:
        raise LedgerError(f"unknown evidence contract {policy!r}")
    domain = domain_row(db, realm)
    if domain is None:
        raise LedgerError("clock domain is not defined")
    members = set(json.loads(domain["sites"]))
    for site in (observer, issuer):
        if label(site) not in members:
            raise LedgerError(f"unknown clock site {site}")
    rows = first(db, "SELECT reading FROM site_clocks WHERE realm=? AND site=?", realm, observer)
    issuer_rows = first(db, "SELECT reading FROM site_clocks WHERE realm=? AND site=?", realm, issuer)
    readings = {observer: rows["reading"], issuer: issuer_rows["reading"]}

    envelopes_raw = [row for row in _active(db, realm, "envelope") if row["site"] in (observer, issuer)]
    if not envelopes_raw:
        return {"status": "envelope_missing", "sites": sorted({observer, issuer})}
    envelope_spans = {}
    envelope_evidence = []
    expired = []
    for row in envelopes_raw:
        span = (row["lo"], row["hi"])
        provisional_true = true_interval(readings[row["site"]], span)
        if not _applicable(row, provisional_true):
            expired.append(row["id"])
            continue
        envelope_spans.setdefault(row["site"], []).append(span)
        envelope_evidence.append({"id": row["id"], "source": row["source"], "site": row["site"],
                                  "offset_bounds": list(span), "drift": row["drift"],
                                  "applicability": [row["valid_from"], row["valid_until"]]})
    if expired and not envelope_spans:
        return {"status": "calibration_expired", "calibrations": sorted(expired)}
    if observer not in envelope_spans or issuer not in envelope_spans:
        missing = sorted({observer, issuer} - set(envelope_spans))
        return {"status": "envelope_missing", "sites": missing}
    envelopes = {}
    for site, spans in envelope_spans.items():
        lo = max(span[0] for span in spans)
        hi = min(span[1] for span in spans)
        if lo > hi:
            return {"status": "evidence_conflict", "site": site, "bounds": [lo, hi]}
        envelopes[site] = (lo, hi)

    joints = []
    joint_evidence = []
    if policy == "joint":
        observer_true = true_interval(readings[observer], envelopes[observer])
        for row in _active(db, realm, "joint"):
            a, b = json.loads(row["sites"])
            if not {a, b} <= {observer, issuer}:
                continue
            if not _applicable(row, observer_true):
                return {"status": "calibration_expired", "calibrations": [row["id"]]}
            d = row["difference"]
            # reading(b) - reading(a) = d  <=>  offset(a) - offset(b) = d
            joints.append((a, b, d, d))
            joint_evidence.append({"id": row["id"], "source": row["source"], "sites": [a, b],
                                   "reading_difference": d, "drift": row["drift"],
                                   "correlation_group": row["correlation_group"],
                                   "samples": json.loads(row["samples"]),
                                   "applicability": [row["valid_from"], row["valid_until"]]})

    proof = evaluate(readings, envelopes, joints, observer, issuer, 0, 1)
    if proof["state"] == "evidence_conflict":
        return {"status": "evidence_conflict", "conflict": proof["conflict"]}
    return {"status": "ready", "policy": policy, "readings": readings, "envelopes": envelopes,
            "joints": joints, "envelope_evidence": envelope_evidence, "joint_evidence": joint_evidence}


def prove_lease(db, realm, observer, issuer, policy, start, end):
    """Full conservative proof for one lease window from ledger evidence."""
    context = load_context(db, realm, observer, issuer, policy)
    if context["status"] != "ready":
        return context
    proof = evaluate(context["readings"], context["envelopes"], context["joints"],
                     observer, issuer, start, end)
    proof["policy"] = policy
    proof["evidence"] = {"envelopes": context["envelope_evidence"], "joints": context["joint_evidence"]}
    return proof
