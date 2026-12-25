"""生成 INV 收发流水。数量始终按站点和 SKU 单独记账，所有日期均沿用期初余额。"""
import argparse
import csv
from datetime import date, datetime, time, timedelta
from pathlib import Path
import random
import tempfile

# D07: unit, 5-minute limit, standard receipt, cost in yuan.
SKUS = {"DET": ("瓶", 5, 10, "2.00"), "BAG": ("卷", 8, 20, "1.50"), "PAD": ("片", 10, 30, "0.80")}


def generate(start, days, seed):
    if days < 1:
        raise ValueError("days must be positive")
    rng = random.Random(seed)
    rows = []
    for site_number, site in enumerate(("S01", "S02")):
        for sku_number, (sku, (_, limit, batch, cost)) in enumerate(SKUS.items()):
            balance = 0
            def post(at, kind, qty):
                nonlocal balance
                balance += qty
                if balance < 0:
                    raise ValueError("negative inventory")
                rows.append(dict(txn_id=f"{site}-{sku}-{at:%Y%m%d%H%M%S}", site_id=site, sku=sku,
                                 kind=kind, event_time=at.isoformat(sep=" ", timespec="milliseconds"),
                                 qty_delta=qty, unit_cost=cost))
            post(datetime.combine(start, time(8)), "OPEN", limit+1)
            for day_index in range(days):
                opening = datetime.combine(start+timedelta(days=day_index), time(8))
                shift = 5*(3*site_number+sku_number)
                # The first two issues share a five-minute bucket; day one's balance reaches zero.
                for step, minute in enumerate((15, 16, 61, 155, 230, 340, 480, 625)):
                    at = opening+timedelta(minutes=minute+shift, seconds=rng.randrange(60))
                    if step == 0:
                        kind, qty = "USE", -2
                    elif step == 1:
                        kind, qty = "USE", -(limit-1)
                    elif step == 2:
                        kind, qty = "RECEIPT", batch
                    elif step == 4:
                        kind, qty = "LOSS", -1
                    elif step == 5:
                        kind, qty = "ADJUST", rng.choice((-1, 1, 2))
                    elif step == 6 and balance < batch:
                        kind, qty = "RECEIPT", rng.randint(2, batch-1)
                    else:
                        kind, qty = "USE", -rng.randint(1, max(2,batch//3))
                    if qty < 0 and balance == 0:
                        kind, qty = "RECEIPT", batch
                    elif qty < 0:
                        qty = -min(-qty, balance)
                    post(at, kind, qty)
    return sorted(rows, key=lambda row: (row["event_time"], row["txn_id"]))

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path(__file__).with_name("inv_txn.csv"))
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
            writer = csv.DictWriter(stream, fieldnames="txn_id site_id sku kind event_time qty_delta unit_cost".split(), lineterminator="\n")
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
