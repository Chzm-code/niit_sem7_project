"""Replay the cleaning ticket CSV into Kafka. Record progress only after broker ACK."""
import argparse
import csv
from datetime import datetime, timedelta
import hashlib
import json
import math
from pathlib import Path
import sys
import time

FORMAT = "%Y-%m-%d %H:%M:%S.%f"
FIELDS = "event_id ticket_id site_id zone task_type source priority action inspection event_time due_at".split()


def encode(message):
    return json.dumps(message, ensure_ascii=False).encode("utf-8")


def stamp(value):
    return value.isoformat(sep=" ", timespec="milliseconds")


def to_payload(row):
    payload = {field: row[field] for field in FIELDS}
    payload["inspection"] = payload["inspection"] or None
    return payload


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
    from kafka import KafkaProducer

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
    producer = KafkaProducer(
        bootstrap_servers=args.broker.split(","),
        acks="all",
        retries=4,
        max_in_flight_requests_per_connection=1,
    )
    line = 1
    sent = 0
    try:
        partitions = sorted(producer.partitions_for(args.topic) or [])
        if not partitions:
            raise ValueError("no partitions available for topic")
        previous = None
        clock_origin = None
        last_pulse = None
        with args.csv.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            if reader.fieldnames != FIELDS:
                raise ValueError("CSV header differs from D07")
            for line, row in enumerate(reader, 2):
                event_time = datetime.strptime(row["event_time"], FORMAT)
                if previous is not None and event_time < previous:
                    raise ValueError("CSV must be sorted by event_time")
                previous = event_time
                if line <= last_line:
                    continue
                if clock_origin is None:
                    clock_origin, wall_start = event_time, time.monotonic()
                if args.speed:
                    due = wall_start + (event_time - clock_origin).total_seconds() / args.speed
                    while due > time.monotonic():
                        clock = min(
                            event_time,
                            clock_origin + timedelta(seconds=(time.monotonic() - wall_start) * args.speed),
                        )
                        heartbeat(producer, args.topic, partitions, clock)
                        time.sleep(max(0, min(1, due - time.monotonic())))
                if last_pulse is None or event_time - last_pulse >= timedelta(minutes=1):
                    heartbeat(producer, args.topic, partitions, event_time)
                    last_pulse = event_time
                payload = to_payload(row)
                ack = producer.send(
                    args.topic,
                    key=payload["ticket_id"].encode("utf-8"),
                    value=encode(payload),
                ).get(timeout=30)
                checkpoint(args.cursor, identity, line)
                sent += 1
                if sent == 1 or sent % 100 == 0:
                    print(
                        f"ACK line={line} event_id={payload['event_id']} "
                        f"partition={ack.partition} offset={ack.offset}",
                        flush=True,
                    )
        if previous is not None:
            window = previous.replace(minute=previous.minute // 5 * 5, second=0, microsecond=0)
            heartbeat(producer, args.topic, partitions, window + timedelta(minutes=5, seconds=11))
        print(f"ACK business_events={sent} last_csv_line={line} partitions={partitions}", flush=True)
    except Exception as error:
        raise RuntimeError(f"replay failed at CSV line {line}: {error}") from error
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", required=True, type=Path)
    parser.add_argument("--broker", default="192.168.211.128:9092")
    parser.add_argument("--topic", default="laundry_clean_events")
    parser.add_argument(
        "--speed",
        type=float,
        default=120,
        help="business seconds per wall second, 0 for immediate backfill",
    )
    parser.add_argument("--cursor", type=Path, help="optional ACK cursor, unique per run and destination")
    args = parser.parse_args()
    if not math.isfinite(args.speed) or args.speed < 0:
        parser.error("--speed must be finite and nonnegative")
    try:
        replay(args)
    except Exception as exc:
        sys.exit(str(exc))
