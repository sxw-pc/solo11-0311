import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path

from .journal import LANES, audit, ingest, load
from .store import LedgerError, open_ledger, state


def main(argv=None):
    parser = argparse.ArgumentParser(description="Reconcile a partitioned service directory offline")
    parser.add_argument("--db", required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    for lane, verbs in LANES.items():
        sub = commands.add_parser(lane)
        sub.add_argument("verb", choices=verbs)
        sub.add_argument("receipt")
        sub.add_argument("data", help="JSON object")
    commands.add_parser("demo")
    commands.add_parser("audit")
    commands.add_parser("snapshot")
    importer = commands.add_parser("load")
    importer.add_argument("file")
    args = parser.parse_args(argv)
    try:
        with closing(open_ledger(args.db)) as db:
            match args.command:
                case "demo":
                    paths = sorted((Path(__file__).parent.parent / "fixtures").glob("*.jsonl"))
                    output = [verdict for fixture in paths for verdict in load(db, fixture)]
                case "load":
                    output = load(db, args.file)
                case "audit":
                    output = audit(db)
                case "snapshot":
                    output = state(db)
                case _:
                    header = json.dumps({"receipt": args.receipt, "lane": args.command, "verb": args.verb})
                    output = ingest(db, header[:-1] + ',"data":' + args.data + "}")
        print(json.dumps(output, indent=2, ensure_ascii=False, sort_keys=True))
        return 1 if args.command == "audit" and not output["verified"] else 0
    except (LedgerError, OSError, sqlite3.Error, json.JSONDecodeError) as error:
        parser.exit(2, f"service_merge: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
