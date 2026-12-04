from __future__ import annotations

import argparse
import json
import random
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = json.loads((ROOT / "master" / "data" / "scenarios.json").read_text())
SERVICES = sorted(json.loads((ROOT / "master" / "config" / "topology.json").read_text()))
NORMAL = [
    "GET /api/{svc}/health 200 in {ms}ms",
    "request completed status=200 duration={ms}ms",
    "cache hit ratio {pct}%",
    "processed batch of {n} messages",
    "connection pool stats active={n} idle={m}",
]


def post(url: str, lines: list[str]) -> dict:
    body = json.dumps({"lines": lines}).encode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        return json.loads(resp.read())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scenario", default="db-04")
    parser.add_argument("--baseline", type=int, default=45, help="minutes of normal traffic before the incident")
    parser.add_argument("--telemetry", default="http://localhost:8003")
    args = parser.parse_args()

    scenario = next(s for s in DATA["scenarios"] if s["id"] == args.scenario)
    times = [datetime.fromisoformat(f"{DATA['date']}T{row[0]}+00:00") for row in scenario["logs"]]
    shift = datetime.now(timezone.utc) - timedelta(minutes=1) - max(times)
    start = min(times) + shift - timedelta(minutes=args.baseline)

    rng = random.Random(7)
    lines = []
    for minute in range(args.baseline):
        for service in SERVICES:
            for _ in range(rng.randint(3, 8)):
                at = start + timedelta(minutes=minute, seconds=rng.randint(0, 59))
                text = rng.choice(NORMAL).format(svc=service, ms=rng.randint(3, 90), pct=rng.randint(80, 99),
                                                 n=rng.randint(1, 50), m=rng.randint(1, 20))
                lines.append(f"{at.isoformat()} INFO {service} {text}")
    lines.sort()
    lines += [f"{(at + shift).isoformat()} {level} {service} {message}"
              for (_, service, level, message), at in zip(scenario["logs"], times)]

    for i in range(0, len(lines), 2000):
        result = post(f"{args.telemetry}/ingest", lines[i:i + 2000])
    print(f"sent {len(lines)} lines ({len(scenario['logs'])} from incident {scenario['id']}); last batch: {result}")
    print(f'now ask: "{scenario["question"]}"')


if __name__ == "__main__":
    main()
