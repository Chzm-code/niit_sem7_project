"""Independent baseline calculator for CLN-01..CLN-10 on cln_event.csv (D04/D06/D07)."""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timedelta
from pathlib import Path

FORMAT = "%Y-%m-%d %H:%M:%S.%f"


def load_rows(csv_path):
    with csv_path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def parse_dt(text):
    return datetime.strptime(text, FORMAT)


def summarize(rows, site_id, from_dt, to_dt):
    site_rows = [r for r in rows if r["site_id"] == site_id]
    by_ticket = defaultdict(list)
    for r in site_rows:
        by_ticket[r["ticket_id"]].append(r)

    # CLN-01 final pending count
    pending = 0
    for r in site_rows:
        if r["action"] == "CREATE":
            pending += 1
        elif r["action"] == "CLAIM":
            pending -= 1
        elif r["action"] == "INSPECT" and r["inspection"] == "FAIL":
            pending += 1

    # CLN-02 5-min late finish windows (distinct ticket_id per window)
    late_windows = defaultdict(set)
    for r in site_rows:
        t = parse_dt(r["event_time"])
        if r["action"] == "FINISH" and t > parse_dt(r["due_at"]):
            win = t.replace(minute=t.minute // 5 * 5, second=0, microsecond=0)
            if from_dt <= win < to_dt:
                late_windows[win].add(r["ticket_id"])

    # CLN-03 & CLN-04 & CLN-09 based on CREATE in [from_dt, to_dt)
    creates = [r for r in site_rows if r["action"] == "CREATE" and from_dt <= parse_dt(r["event_time"]) < to_dt]
    sources = Counter(r["source"] for r in creates)
    zones = Counter(r["zone"] for r in creates)
    high_by_day = defaultdict(lambda: [0, 0])
    for r in creates:
        day = r["event_time"][:10]
        high_by_day[day][0] += 1
        if r["priority"] == "HIGH":
            high_by_day[day][1] += 1

    # CLN-05 first CLAIM - CREATE (minutes), filtered by first CLAIM in [from_dt, to_dt)
    claim_mins = []
    # CLN-06 work duration by task_type (minutes), filtered by FINISH in [from_dt, to_dt)
    work_by_type = defaultdict(list)
    # CLN-07 first INSPECT pass rate, filtered by first INSPECT in [from_dt, to_dt)
    first_inspect_total = 0
    first_inspect_pass = 0
    # CLN-08 rework duration (round >= 2), filtered by FINISH in [from_dt, to_dt)
    rework_mins = []

    for tid, evs in by_ticket.items():
        evs.sort(key=lambda r: (r["event_time"], r["event_id"]))
        created_at = parse_dt(evs[0]["event_time"])
        claims = [r for r in evs if r["action"] == "CLAIM"]
        finishes = [r for r in evs if r["action"] == "FINISH"]
        inspects = [r for r in evs if r["action"] == "INSPECT"]

        if claims:
            fc_time = parse_dt(claims[0]["event_time"])
            if from_dt <= fc_time < to_dt:
                claim_mins.append((fc_time - created_at).total_seconds() / 60.0)

        for idx, (c, f) in enumerate(zip(claims, finishes), 1):
            ft = parse_dt(f["event_time"])
            if from_dt <= ft < to_dt:
                dur = (ft - parse_dt(c["event_time"])).total_seconds() / 60.0
                work_by_type[f["task_type"]].append(dur)
                if idx >= 2:
                    rework_mins.append(dur)

        if inspects:
            fi_time = parse_dt(inspects[0]["event_time"])
            if from_dt <= fi_time < to_dt:
                first_inspect_total += 1
                if inspects[0]["inspection"] == "PASS":
                    first_inspect_pass += 1

    # CLN-10 closing unclosed age at 20:00 cutoffs in [from_dt, to_dt)
    unclosed = []
    cutoff = from_dt.replace(hour=20, minute=0, second=0, microsecond=0)
    while cutoff < to_dt:
        if cutoff >= from_dt:
            for tid, evs in sorted(by_ticket.items()):
                up_to = [r for r in evs if parse_dt(r["event_time"]) <= cutoff]
                if not up_to:
                    continue
                last = up_to[-1]
                if not (last["action"] == "INSPECT" and last["inspection"] == "PASS"):
                    created_at = parse_dt(evs[0]["event_time"])
                    age_min = (cutoff - created_at).total_seconds() / 60.0
                    unclosed.append((cutoff, tid, last["action"], age_min))
        cutoff += timedelta(days=1)

    return {
        "site_id": site_id,
        "cln01_pending_final": pending,
        "cln02_late_windows": len(late_windows),
        "cln02_late_tickets_sum": sum(len(v) for v in late_windows.values()),
        "cln03_creates_total": len(creates),
        "cln03_sources": {k: (v, round(100.0 * v / len(creates), 2)) for k, v in sorted(sources.items())},
        "cln04_zones": sorted(zones.items(), key=lambda kv: (-kv[1], kv[0])),
        "cln05_sample_n": len(claim_mins),
        "cln05_claim_min": round(sum(claim_mins) / len(claim_mins), 4) if claim_mins else None,
        "cln06_work_min": {
            k: (len(v), round(sum(v) / len(v), 4)) for k, v in sorted(work_by_type.items())
        },
        "cln07_inspected_n": first_inspect_total,
        "cln07_pass_n": first_inspect_pass,
        "cln07_pass_pct": round(100.0 * first_inspect_pass / first_inspect_total, 2)
        if first_inspect_total
        else None,
        "cln08_rework_rounds": len(rework_mins),
        "cln08_rework_min": round(sum(rework_mins), 4),
        "cln09_high_by_day": {
            d: (tot, hi, round(100.0 * hi / tot, 2)) for d, (tot, hi) in sorted(high_by_day.items())
        },
        "cln10_unclosed_count": len(unclosed),
        "cln10_unclosed": [
            (c.strftime("%Y-%m-%d %H:%M:%S"), tid, act, round(age, 4)) for c, tid, act, age in unclosed
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=Path(__file__).with_name("cln_event.csv"))
    parser.add_argument("--from", dest="from_ts", default="2026-11-16 00:00:00.000")
    parser.add_argument("--to", dest="to_ts", default="2026-11-23 00:00:00.000")
    args = parser.parse_args()
    rows = load_rows(args.csv)
    from_dt = parse_dt(args.from_ts)
    to_dt = parse_dt(args.to_ts)
    for site in ("S01", "S02"):
        res = summarize(rows, site, from_dt, to_dt)
        print(f"=== {site} ===")
        for key, value in res.items():
            if key != "site_id":
                print(f"  {key}: {value}")


if __name__ == "__main__":
    main()
