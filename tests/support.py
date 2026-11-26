import json
import tempfile
from pathlib import Path

from service_merge.journal import ingest
from service_merge.store import open_ledger


FIXTURES = Path(__file__).parent.parent / "fixtures"
PARTS = ("01-split-ownership.jsonl", "02-split-ads.jsonl", "03-withdrawal.jsonl")


def command(db, uid, lane, verb, **data):
    return ingest(db, json.dumps({"receipt": uid, "lane": lane, "verb": verb, "data": data}))


class Desk:
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "directory.sqlite"
        self.assertFalse(self.path.exists())
        self.db = open_ledger(self.path)
        self.addCleanup(lambda: self.db.close())
        self.fixtures(0, stop=3)

    def do(self, uid, lane, verb, **data):
        return command(self.db, uid, lane, verb, **({"realm": "harbors"} | data))

    def fixtures(self, part, start=0, stop=None):
        lines = (FIXTURES / PARTS[part]).read_text(encoding="utf-8").splitlines()
        return [ingest(self.db, line) for line in lines[start:stop]]

    def reopen(self):
        self.db.close()
        self.db = open_ledger(self.path)

    def transfer(self, uid, source, destination, facts=None, **kwargs):
        return self.do(uid, "regional", "exchange", source=source, destination=destination, facts=facts, **kwargs)

    def inspect(self, uid, observer="east"):
        return self.do(uid, "regional", "inspect", observer=observer, service="lantern", slot="beacon")

    def check(self, uid, observer="east", service="lantern"):
        return self.do(uid, "leases", "check", observer=observer, service=service)

    def reconcile(self, uid, observer="east", contract="national", **kwargs):
        return self.do(uid, "catalog", "reconcile", observer=observer, contract=contract,
                       **({"consumer": "dispatch"} | kwargs))

    def lookup(self, uid, alias="signal", observer="east", contract="national", **kwargs):
        return self.do(uid, "catalog", "lookup", observer=observer, contract=contract, alias=alias,
                       **({"consumer": "dispatch"} | kwargs))

    def propose(self, uid="active", service="lantern", **kwargs):
        result = self.do(uid, "leases", "propose", service=service,
                         **({"region": "east", "owner": "survey", "epoch": 1, "start": 0, "end": 20} | kwargs))
        self.assertEqual(result["status"], "lease_proposed")
        return result

    def vote(self, uid, region, proposal="active"):
        return self.do(uid, "leases", "vote", region=region, proposal=proposal)

    def activate(self, uid="active", **kwargs):
        self.propose(uid, **kwargs)
        self.transfer(f"{uid}-north", "east", "north", [uid])
        self.vote(f"{uid}-east-v", "east", uid)
        self.vote(f"{uid}-north-v", "north", uid)
        self.transfer(f"{uid}-feed", "north", "east", [f"{uid}-north-v"])

    def announce(self, uid, **kwargs):
        values = {"service": "lantern", "slot": "beacon", "region": "east", "lease": "active",
                  "owner": "survey", "address": "east-side", "aliases": ["signal"], "weight": 20}
        return self.do(uid, "regional", "announce", **(values | kwargs))

    def withdraw(self, uid="tomb", targets=None, **kwargs):
        values = {"service": "lantern", "slot": "beacon", "region": "east", "lease": "active",
                  "owner": "survey"}
        return self.do(uid, "regional", "withdraw", targets=targets or ["original"], **(values | kwargs))

    def witness(self, uid, region, tomb="tomb"):
        return self.do(uid, "regional", "witness", region=region, tomb=tomb)

    def confirm_tomb(self, tomb="tomb"):
        self.transfer(f"{tomb}-transfer", "east", "north")
        self.witness(f"{tomb}-east-witness", "east", tomb)
        self.witness(f"{tomb}-north-witness", "north", tomb)
        self.transfer(f"{tomb}-feed", "north", "east", [f"{tomb}-north-witness"])
