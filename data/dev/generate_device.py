"""生成 DEV 机器遥测。订单确定洗涤时段，独立模拟器生成能耗、故障、维修与缺采。"""
import argparse
import csv
from datetime import date, datetime, time, timedelta
from pathlib import Path
import random
import tempfile
from bisect import bisect_right
from collections import defaultdict


def order_calendar(path):
    starts, spans, days = {}, defaultdict(list), set()
    with path.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            at = datetime.fromisoformat(row["event_time"])
            if row["event_type"] == "QUEUED":
                days.add(at.date())
            elif row["event_type"] == "STARTED":
                starts[row["order_id"]] = at
            elif row["event_type"] == "COMPLETED":
                spans[row["machine_id"]].append((starts.pop(row["order_id"]), at))
    if not days or starts:
        raise ValueError("expected a complete order batch")
    return sorted(days), {machine: sorted(periods) for machine, periods in spans.items()}


def fault_schedule(running, first_example):
    # Reserve whole, unoccupied sample slots. A repeat MOTOR episode can occur after repair.
    episodes = {}
    targets = [0, 180] if first_example else [180, 900]
    for index, target in enumerate(targets):
        for slot in range(target, len(running) - 8):
            if any(running[slot:slot+8]) or any(s in episodes for s in range(slot, slot+8)):
                continue
            code = "MOTOR" if first_example or index == 0 else "DRAIN"
            for step in range(8):
                episodes[slot+step] = ("FAULT" if step < 3 else "REPAIR", code)
            break
    return episodes


def generate(orders, seed):
    days, spans = order_calendar(orders)
    rng = random.Random(seed)
    for day_index, day in enumerate(days):
        opening = datetime.combine(day, time(8))
        times = [opening + timedelta(seconds=30*i) for i in range(1440)]
        machines = {}
        for site in ("S01", "S02"):
            for number in range(1, 5):
                machine = f"{site}-M{number:02}"
                periods = spans.get(machine, [])
                beginnings = [a for a, _ in periods]
                running, occupied = [], []
                for at in times:
                    k = bisect_right(beginnings, at) - 1
                    active = k >= 0 and at < periods[k][1]
                    running.append(active)
                    occupied.append(active or (k+1 < len(periods) and beginnings[k+1] < at+timedelta(seconds=30)))
                machines[machine] = (site, "A" if number <= 2 else "B", running,
                                     fault_schedule(occupied, day_index == 0 and machine == "S01-M03"))
        for slot, at in enumerate(times):
            for machine, (site, model, running, faults) in machines.items():
                if day_index == 0 and ((machine == "S01-M04" and slot < 2) or
                                       (site == "S02" and slot in (20, 21))):
                    continue
                state, code = faults.get(slot, ("RUN" if running[slot] else "IDLE", "NONE"))
                base = {"IDLE": 6, "RUN": 450 if model == "A" else 540, "FAULT": 18, "REPAIR": 12}[state]
                hundredths = base + rng.randint(0, max(2, base//5))
                yield dict(sample_id=f"{machine}-{at:%Y%m%d%H%M%S}", machine_id=machine, site_id=site,
                           model=model, state=state, fault_code=code,
                           sample_time=at.isoformat(sep=" ", timespec="milliseconds"),
                           interval_wh=f"{hundredths//100}.{hundredths%100:02}")

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path(__file__).with_name("dev_sample.csv"))
    parser.add_argument("--seed", type=int, default=20261116)
    parser.add_argument("--orders", type=Path, default=Path(__file__).resolve().parents[1]/"orders"/"orders.csv")
    args = parser.parse_args()
    rows = generate(args.orders, args.seed)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=args.output.parent, delete=False, mode="w",
                                     encoding="utf-8", newline="") as stream:
        temporary = Path(stream.name)
        try:
            writer = csv.DictWriter(stream, fieldnames="sample_id machine_id site_id model state fault_code sample_time interval_wh".split(), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        except BaseException:
            stream.close()
            temporary.unlink(missing_ok=True)
            raise
    temporary.replace(args.output)
    print(args.output)


if __name__ == "__main__":
    main()
