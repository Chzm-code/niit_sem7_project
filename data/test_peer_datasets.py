"""Check the three shipped seven-day batches against D01, D04, D06 and D07."""
import csv
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

DATA = Path(__file__).resolve().parent
FILES = {"dev": "dev_sample", "cln": "cln_event", "inv": "inv_txn"}
HEADERS = {
    "dev": "sample_id machine_id site_id model state fault_code sample_time interval_wh",
    "cln": "event_id ticket_id site_id zone task_type source priority action inspection event_time due_at",
    "inv": "txn_id site_id sku kind event_time qty_delta unit_cost",
}


class PeerDatasetTest(unittest.TestCase):
    def read(self, domain):
        with (DATA/domain/(FILES[domain]+".csv")).open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream)
            self.assertEqual(reader.fieldnames, HEADERS[domain].split())
            rows = list(reader)
        field = "sample_time" if domain == "dev" else "event_time"
        ids = set()
        last = ""
        for row in rows:
            self.assertIn(row["site_id"], ("S01", "S02"))
            key = row[HEADERS[domain].split()[0]]
            self.assertTrue(0 < len(key) <= 64 and key not in ids)
            ids.add(key)
            stamp = row[field]
            self.assertEqual(datetime.fromisoformat(stamp).isoformat(" ", timespec="milliseconds"), stamp)
            self.assertGreaterEqual(stamp, last)
            last = stamp
        return rows

    def test_device_slots_and_meters(self):
        rows = self.read("dev")
        slots = set()
        self.assertEqual(len(rows), 80640-10)
        for row in rows:
            machine, at = row["machine_id"], datetime.fromisoformat(row["sample_time"])
            self.assertIn(machine, [row["site_id"]+f"-M{i:02}" for i in range(1,5)])
            self.assertEqual(row["model"], "A" if machine[-2:] in ("01","02") else "B")
            self.assertIn(at.second, (0, 30))
            self.assertTrue(datetime(2026,11,16) <= at < datetime(2026,11,23) and 8 <= at.hour < 20 and at.microsecond == 0)
            self.assertNotIn((machine,at), slots)
            slots.add((machine,at))
            self.assertIn(row["state"], ("IDLE","RUN","FAULT","REPAIR"))
            self.assertIn(row["fault_code"], ("NONE",) if row["state"] in ("IDLE","RUN") else ("MOTOR","DRAIN"))
            self.assertRegex(row["interval_wh"], r"^[0-9]{1,6}\.[0-9]{2}$")
        missing = {(m,datetime(2026,11,16,8,minute,sec)) for m,minute in
                   [("S01-M04",0)]+[(f"S02-M{i:02}",10) for i in range(1,5)] for sec in (0,30)}
        self.assertTrue(missing.isdisjoint(slots))
        first = [r for r in rows if r["site_id"]=="S01" and r["sample_time"]=="2026-11-16 08:00:30.000"]
        self.assertEqual(Counter(r["state"] for r in first), {"IDLE":2,"FAULT":1})
        fault = [r for r in rows if r["machine_id"]=="S01-M03" and r["sample_time"]<"2026-11-16 08:05" and r["state"]=="FAULT"]
        self.assertEqual(len(fault),3)

    def test_cleaning_rounds(self):
        tickets = defaultdict(list)
        for r in self.read("cln"):
            self.assertIn(r["zone"], ("FLOOR","DRUM","DESK"))
            self.assertIn(r["task_type"], ("MOP","CLEAN","DISINFECT"))
            self.assertIn(r["priority"], ("HIGH","NORMAL"))
            self.assertIn(r["source"], ("REPORT","ROUTINE"))
            self.assertTrue(0<len(r["ticket_id"])<=32)
            tickets[r["ticket_id"]].append(r)
        self.assertEqual(len(tickets),168)
        creates = Counter()
        failures = late = 0
        for rows in tickets.values():
            first = rows[0]
            creates[first["event_time"][:10]] += 1
            self.assertGreaterEqual(datetime.fromisoformat(first["due_at"]),datetime.fromisoformat(first["event_time"]))
            self.assertEqual(first["action"],"CREATE")
            self.assertEqual(len(rows)%3,1)
            self.assertEqual(rows[-1]["inspection"],"PASS")
            last = ""
            for i,r in enumerate(rows):
                self.assertGreater(r["event_time"],last)
                last = r["event_time"]
                for field in ("site_id","zone","task_type","source","priority","due_at"):
                    self.assertEqual(first[field],r[field])
                action = ("CLAIM","FINISH","INSPECT")[(i-1)%3] if i else "CREATE"
                self.assertEqual(r["action"],action)
                result = ("PASS" if i==len(rows)-1 else "FAIL") if action=="INSPECT" else ""
                self.assertEqual(r["inspection"],result)
                failures += result=="FAIL"
                late += action=="FINISH" and r["event_time"]>r["due_at"]
        self.assertEqual(sorted(creates.values()), [24]*7)
        self.assertTrue(failures and late)

    def test_inventory_ledger(self):
        rows = self.read("inv")
        self.assertEqual(len(rows),342)
        cost = {"DET":"2.00","BAG":"1.50","PAD":"0.80"}
        balances, last = {}, {}
        daily = Counter()
        kinds = Counter()
        amounts = defaultdict(int)
        for r in rows:
            key = (r["site_id"],r["sku"])
            kind, at, q = r["kind"],r["event_time"],int(r["qty_delta"])
            self.assertIn(r["sku"],cost)
            self.assertEqual(r["unit_cost"],cost[r["sku"]])
            self.assertGreater(at,last.get(key,""))
            self.assertEqual(key not in balances,kind=="OPEN")
            self.assertIn(kind,("OPEN","RECEIPT","USE","LOSS","ADJUST"))
            self.assertTrue({"OPEN":q>=0,"RECEIPT":q>0,"USE":q<0,"LOSS":q<0,"ADJUST":q!=0}[kind])
            balances[key]=balances.get(key,0)+q
            self.assertGreaterEqual(balances[key],0)
            last[key]=at
            kinds[kind]+=1
            if kind!="OPEN":
                daily[at[:10]]+=1
            if kind=="USE":
                t=datetime.fromisoformat(at)
                bucket=t.replace(minute=t.minute//5*5,second=0,microsecond=0)
                amounts[key,bucket]-=q
        self.assertEqual(kinds["OPEN"],6)
        self.assertEqual(len(kinds),5)
        self.assertEqual(sorted(daily.values()),[48]*7)
        self.assertEqual(amounts[("S01","DET"),datetime(2026,11,16,8,15)],6)

    def test_reproduce_all_three_files(self):
        with tempfile.TemporaryDirectory() as directory:
            for domain, name in FILES.items():
                target = Path(directory)/(name+".csv")
                script, = (DATA/domain).glob("generate_*.py")
                subprocess.run([sys.executable,str(script),"--output",str(target)],check=True,capture_output=True)
                self.assertEqual(target.read_bytes(),(DATA/domain/target.name).read_bytes())


if __name__ == "__main__":
    unittest.main()
