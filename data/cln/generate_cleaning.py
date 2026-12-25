"""生成 CLN 保洁工单，保留首次领取、各轮完工与验收事件。"""
import argparse
import csv
from datetime import date, datetime, time, timedelta
from pathlib import Path
import random
import tempfile


def stamp(at):
    return at.isoformat(sep=" ", timespec="milliseconds")


def generate(start, days, seed):
    if days < 1:
        raise ValueError("days must be positive")
    rng = random.Random(seed)
    events = []
    for day_index in range(days):
        opening = datetime.combine(start+timedelta(days=day_index), time(8))
        for slot in range(24):
            created = opening + timedelta(minutes=slot*30+rng.randrange(30), seconds=rng.randrange(60))
            ticket = f"C{created:%Y%m%d}-{slot+1:03}"
            priority = rng.choice(("HIGH", "NORMAL", "NORMAL"))
            common = dict(ticket_id=ticket, site_id=rng.choice(("S01", "S02")),
                          zone=rng.choice(("FLOOR", "DRUM", "DESK")),
                          task_type=rng.choice(("MOP", "CLEAN", "DISINFECT")),
                          source=rng.choice(("ROUTINE", "REPORT")), priority=priority,
                          due_at=stamp(created+timedelta(minutes=20 if priority == "HIGH" else 40)))
            def emit(action, when, cycle, inspection=""):
                events.append(dict(common, event_id=f"{ticket}-{cycle}-{action}",
                                   action=action, event_time=stamp(when), inspection=inspection))
            emit("CREATE", created, 0)
            when = created
            rounds = 2 if slot == 0 or rng.random() < 0.12 else 1
            for cycle in range(1, rounds+1):
                when += timedelta(minutes=rng.randint(2, 19))
                emit("CLAIM", when, cycle)
                when += timedelta(minutes=rng.randint(8, 28))
                emit("FINISH", when, cycle)
                when += timedelta(minutes=rng.randint(1, 6))
                emit("INSPECT", when, cycle, "PASS" if cycle == rounds else "FAIL")
    return sorted(events, key=lambda row: (row["event_time"], row["event_id"]))

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path(__file__).with_name("cln_event.csv"))
    parser.add_argument("--seed", type=int, default=20261116)
    parser.add_argument("--start", type=date.fromisoformat, default=date(2026, 11, 16))
    parser.add_argument("--days", type=int, default=7)
    args = parser.parse_args()
    rows = generate(args.start, args.days, args.seed)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=args.output.parent, delete=False, mode="w",
                                     encoding="utf-8", newline="") as stream:
        temporary = Path(stream.name)
        try:
            writer = csv.DictWriter(stream, fieldnames="event_id ticket_id site_id zone task_type source priority action inspection event_time due_at".split(), lineterminator="\n")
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
