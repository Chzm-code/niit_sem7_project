"""Replay the project's sorted device sample CSV into Kafka. Record progress only after broker ACK."""
import argparse
import csv
from datetime import datetime, timedelta
import hashlib
import json
import math
from pathlib import Path
import sys
import time

from kafka import KafkaProducer


def encode(message):
    return json.dumps(message, ensure_ascii=False).encode("utf-8")


FORMAT = "%Y-%m-%d %H:%M:%S.%f"
FIELDS = "sample_id machine_id site_id model state fault_code sample_time interval_wh".split()
SESSION_GAP = timedelta(minutes=10)


def stamp(value):
    return value.isoformat(sep=" ", timespec="milliseconds")


def heartbeat(producer, topic, partitions, clock):
    message = {"kind": "HEARTBEAT", "clock_time": stamp(clock)}
    for partition in partitions:
        producer.send(topic, partition=partition, value=encode(message)).get(timeout=30)


def checkpoint(path, identity, line):
    if path:
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps({"input": identity, "line": line}), encoding="utf-8")
        tmp.replace(path)


def replay(args):
    # A cursor belongs to one immutable input and one Kafka destination.
    with args.csv.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    identity = [digest, args.broker, args.topic]
    last_line = 1
    if args.cursor and args.cursor.exists():
        saved = json.loads(args.cursor.read_text(encoding="utf-8"))
        if saved["input"] != identity:
            raise ValueError("cursor belongs to another CSV, broker or topic")
        last_line = saved["line"]
    producer = KafkaProducer(bootstrap_servers=args.broker.split(","), acks="all", retries=4,
                             max_in_flight_requests_per_connection=1)
    line = 1
    sent = 0
    previous = None
    last_time = None
    clock_origin = None
    wall_start = None
    next_tick = None
    try:
        partitions = sorted(producer.partitions_for(args.topic) or [])
        if not partitions:
            raise ValueError("no partitions available for topic")

        def emit_ticks(limit):
            nonlocal next_tick
            while next_tick is not None and next_tick <= limit:
                heartbeat(producer, args.topic, partitions, next_tick)
                next_tick += timedelta(minutes=1)

        with args.csv.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            if reader.fieldnames != FIELDS:
                raise ValueError("CSV header differs from D07")
            for line, row in enumerate(reader, 2):
                sample_time = datetime.strptime(row["sample_time"], FORMAT)
                if previous is not None and sample_time < previous:
                    raise ValueError("CSV must be sorted by sample_time")
                if line <= last_line:
                    previous = sample_time
                    continue
                if clock_origin is None:
                    clock_origin, wall_start = sample_time, time.monotonic()
                if previous is not None and sample_time - previous > SESSION_GAP:
                    # Close the previous operating day before jumping over the night.
                    if next_tick is not None:
                        session_end = previous.replace(second=0, microsecond=0) + timedelta(minutes=1, seconds=11)
                        emit_ticks(session_end)
                        heartbeat(producer, args.topic, partitions, session_end)
                    next_tick = None
                if next_tick is None:
                    next_tick = sample_time.replace(second=0, microsecond=0)
                if args.speed:
                    due = wall_start + (sample_time - clock_origin).total_seconds() / args.speed
                    while due > time.monotonic():
                        simulated = clock_origin + timedelta(seconds=(time.monotonic() - wall_start) * args.speed)
                        emit_ticks(min(sample_time, simulated))
                        time.sleep(max(0, min(0.5, due - time.monotonic())))
                emit_ticks(sample_time)
                ack = producer.send(args.topic, key=row["machine_id"].encode("utf-8"),
                                    value=encode(row)).get(timeout=30)
                checkpoint(args.cursor, identity, line)
                sent += 1
                previous = sample_time
                last_time = sample_time
                if sent == 1 or sent % 2000 == 0:
                    print(f"ACK line={line} sample_id={row['sample_id']} partition={ack.partition} offset={ack.offset}", flush=True)
        if last_time is not None:
            if next_tick is not None:
                session_end = last_time.replace(second=0, microsecond=0) + timedelta(minutes=1, seconds=11)
                emit_ticks(session_end)
                heartbeat(producer, args.topic, partitions, session_end)
        print(f"ACK business_events={sent} last_csv_line={line} partitions={partitions}", flush=True)
    except Exception as error:
        raise RuntimeError(f"replay failed at CSV line {line}: {error}") from error
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", required=True, type=Path)
    parser.add_argument("--broker", default="192.168.211.128:9092")
    parser.add_argument("--topic", default="laundry_machine_samples")
    parser.add_argument("--speed", type=float, default=120, help="business seconds per wall second, 0 for immediate backfill")
    parser.add_argument("--cursor", type=Path, help="optional ACK cursor, unique per run and destination")
    args = parser.parse_args()
    if not math.isfinite(args.speed) or args.speed < 0:
        parser.error("--speed must be finite and nonnegative")
    try:
        replay(args)
    except Exception as exc:
        sys.exit(str(exc))