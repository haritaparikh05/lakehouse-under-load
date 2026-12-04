"""
Step 9: same Nexmark-style person/auction/bid stream as generator.producer,
plus a thin trickle of late-arriving BidCorrection events on a separate
"bid_correction" topic, each one targeting a real, previously-sent bid.

This replaces generator.producer ONLY for Step 9's stress test --
Steps 4-8 keep using the plain producer unchanged.

Usage:
    python -m generator.producer_with_corrections --rate 200 --duration 60
"""
import argparse
import json
import time

from confluent_kafka import Producer

from generator.correction_generator import CorrectionNexmarkGenerator

CORRECTION_TOPIC = "bid_correction"


def delivery_report(err, msg):
    if err is not None:
        print(f"[producer-with-corrections] delivery failed for {msg.topic()}: {err}")


def run(bootstrap_servers: str, rate: float, duration: float, seed, correction_probability: float):
    producer = Producer({"bootstrap.servers": bootstrap_servers})
    generator = CorrectionNexmarkGenerator(seed=seed, correction_probability=correction_probability)

    interval = 1.0 / rate
    start = time.monotonic()
    next_send = start
    sent = 0
    corrections_sent = 0

    while time.monotonic() - start < duration:
        topic, event = generator.next_event()
        producer.produce(topic, value=json.dumps(event).encode("utf-8"), callback=delivery_report)
        sent += 1

        correction = generator.maybe_generate_correction()
        if correction is not None:
            producer.produce(
                CORRECTION_TOPIC,
                value=json.dumps(correction.to_dict()).encode("utf-8"),
                callback=delivery_report,
            )
            corrections_sent += 1

        producer.poll(0)

        next_send += interval
        sleep_for = next_send - time.monotonic()
        if sleep_for > 0:
            time.sleep(sleep_for)

        if sent % 1000 == 0:
            elapsed = time.monotonic() - start
            print(
                f"[producer-with-corrections] sent {sent} events "
                f"({corrections_sent} corrections) in {elapsed:.1f}s ({sent / elapsed:.1f}/s)"
            )

    producer.flush(10)
    elapsed = time.monotonic() - start
    print(
        f"[producer-with-corrections] done: {sent} events, {corrections_sent} corrections "
        f"in {elapsed:.1f}s ({sent / elapsed:.1f}/s average)"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Nexmark-style producer with late-arriving bid corrections")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--rate", type=float, default=100.0, help="events per second (base stream, excludes corrections)")
    parser.add_argument("--duration", type=float, default=30.0, help="seconds to run")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--correction-probability", type=float, default=0.05)
    args = parser.parse_args()

    run(args.bootstrap_servers, args.rate, args.duration, args.seed, args.correction_probability)
