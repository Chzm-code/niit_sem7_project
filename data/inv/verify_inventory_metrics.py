"""Independent baseline calculator for INV-01..INV-10 on inv_txn.csv (D04/D06/D07)."""
import argparse
from collections import defaultdict
import csv
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

FORMAT = "%Y-%m-%d %H:%M:%S.%f"
SKUS = {
    "DET": {"unit": "瓶", "burst_limit": 5, "batch_qty": 10},
    "BAG": {"unit": "卷", "burst_limit": 8, "batch_qty": 20},
    "PAD": {"unit": "片", "burst_limit": 10, "batch_qty": 30},
}


def load_rows(csv_path):
    with csv_path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def parse_dt(text):
    return datetime.strptime(text, FORMAT)


def summarize(rows, site_id, from_dt, to_dt):
    site_rows = [r for r in rows if r["site_id"] == site_id]
    by_sku = defaultdict(list)
    for r in site_rows:
        by_sku[r["sku"]].append(r)
    for sku in by_sku:
        by_sku[sku].sort(key=lambda r: (r["event_time"], r["txn_id"]))

    # INV-01 final balance
    balances = {}
    for sku, txns in sorted(by_sku.items()):
        balances[sku] = sum(int(t["qty_delta"]) for t in txns)

    # INV-02 5-min burst alerts in [from_dt, to_dt)
    use_win = defaultdict(int)
    for r in site_rows:
        if r["kind"] == "USE":
            t = parse_dt(r["event_time"])
            w = t.replace(minute=t.minute // 5 * 5, second=0, microsecond=0)
            if from_dt <= w < to_dt:
                use_win[(r["sku"], w)] += -int(r["qty_delta"])
    bursts = sorted(
        (w.strftime("%Y-%m-%d %H:%M:%S"), sku, qty)
        for (sku, w), qty in use_win.items()
        if qty > SKUS[sku]["burst_limit"]
    )

    # INV-03 daily USE
    daily_use = defaultdict(int)
    for r in site_rows:
        t = parse_dt(r["event_time"])
        if r["kind"] == "USE" and from_dt <= t < to_dt:
            daily_use[(r["event_time"][:10], r["sku"])] += -int(r["qty_delta"])

    # INV-04 receipt gap days
    gap_days = {}
    for sku, txns in sorted(by_sku.items()):
        rec = [parse_dt(t["event_time"]) for t in txns if t["kind"] == "RECEIPT"]
        gaps = [
            (rec[i] - rec[i - 1]).total_seconds() / 86400.0
            for i in range(1, len(rec))
            if from_dt <= rec[i] < to_dt
        ]
        if gaps:
            gap_days[sku] = (len(gaps), round(sum(gaps) / len(gaps), 4))

    # INV-05 loss rate
    loss_rate = {}
    for sku, txns in sorted(by_sku.items()):
        used = sum(-int(t["qty_delta"]) for t in txns if t["kind"] == "USE" and from_dt <= parse_dt(t["event_time"]) < to_dt)
        loss = sum(-int(t["qty_delta"]) for t in txns if t["kind"] == "LOSS" and from_dt <= parse_dt(t["event_time"]) < to_dt)
        if used + loss > 0:
            loss_rate[sku] = (used, loss, round(100.0 * loss / (used + loss), 2))

    # INV-06 adjust abs delta
    adjusts = {}
    for sku, txns in sorted(by_sku.items()):
        adj = [abs(int(t["qty_delta"])) for t in txns if t["kind"] == "ADJUST" and from_dt <= parse_dt(t["event_time"]) < to_dt]
        if adj:
            adjusts[sku] = (len(adj), sum(adj))

    # INV-07 stockout minutes
    stockouts = {}
    for sku, txns in sorted(by_sku.items()):
        before = [t for t in txns if parse_dt(t["event_time"]) < to_dt]
        bal = 0
        total_sec = 0.0
        cnt = 0
        unrec = 0
        for idx, t in enumerate(before):
            bal += int(t["qty_delta"])
            if bal == 0:
                s = parse_dt(t["event_time"])
                nxt = parse_dt(before[idx + 1]["event_time"]) if idx + 1 < len(before) else None
                seg_s = max(s, from_dt)
                seg_e = min(nxt if nxt is not None else to_dt, to_dt)
                if seg_e > seg_s:
                    cnt += 1
                    total_sec += (seg_e - seg_s).total_seconds()
                    if nxt is None or nxt >= to_dt:
                        unrec = 1
        if cnt:
            stockouts[sku] = (cnt, round(total_sec / 60.0, 4), unrec)

    # INV-08 cover days
    end_bound = to_dt.replace(hour=0, minute=0, second=0, microsecond=0)
    win_start = end_bound - timedelta(days=7)
    cover = {}
    for sku, txns in sorted(by_sku.items()):
        before = [t for t in txns if parse_dt(t["event_time"]) < to_dt]
        if not before:
            continue
        first_day = parse_dt(before[0]["event_time"]).date()
        ending_qty = sum(int(t["qty_delta"]) for t in before)
        use_7d = sum(
            -int(t["qty_delta"])
            for t in before
            if t["kind"] == "USE" and win_start <= parse_dt(t["event_time"]) < end_bound
        )
        avg_daily = use_7d / 7.0
        if first_day > win_start.date() or use_7d == 0:
            cover[sku] = (ending_qty, round(avg_daily, 4), None)
        else:
            cover[sku] = (ending_qty, round(avg_daily, 4), round(ending_qty / avg_daily, 4))

    # INV-09 USE cost
    costs = {}
    for sku, txns in sorted(by_sku.items()):
        uses = [t for t in txns if t["kind"] == "USE" and from_dt <= parse_dt(t["event_time"]) < to_dt]
        if uses:
            qty = sum(-int(t["qty_delta"]) for t in uses)
            cost = sum(Decimal(-int(t["qty_delta"])) * Decimal(t["unit_cost"]) for t in uses)
            costs[sku] = (qty, float(round(cost, 2)))

    # INV-10 small receipts
    small_rec = {}
    for sku, txns in sorted(by_sku.items()):
        recs = [int(t["qty_delta"]) for t in txns if t["kind"] == "RECEIPT" and from_dt <= parse_dt(t["event_time"]) < to_dt]
        if recs:
            small = sum(1 for q in recs if q < SKUS[sku]["batch_qty"])
            small_rec[sku] = (len(recs), small)

    return {
        "inv01_balance_final": balances,
        "inv02_burst_count": len(bursts),
        "inv02_bursts_sample": bursts[:4],
        "inv03_daily_use_rows": len(daily_use),
        "inv03_total_use_by_sku": {
            sku: sum(v for (_, s), v in daily_use.items() if s == sku) for sku in sorted(SKUS)
        },
        "inv04_gap_days": gap_days,
        "inv05_loss_rate": loss_rate,
        "inv06_adjust_abs": adjusts,
        "inv07_stockout_min": stockouts,
        "inv08_cover_days": cover,
        "inv09_cost": costs,
        "inv10_small_receipts": small_rec,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=Path(__file__).with_name("inv_txn.csv"))
    parser.add_argument("--from", dest="from_ts", default="2026-11-16 00:00:00.000")
    parser.add_argument("--to", dest="to_ts", default="2026-11-23 00:00:00.000")
    args = parser.parse_args()
    rows = load_rows(args.csv)
    from_dt = parse_dt(args.from_ts)
    to_dt = parse_dt(args.to_ts)
    for site in ("S01", "S02"):
        print(f"=== {site} ===")
        for key, value in summarize(rows, site, from_dt, to_dt).items():
            print(f"  {key}: {value}")


if __name__ == "__main__":
    main()
