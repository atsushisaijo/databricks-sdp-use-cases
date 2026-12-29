"""Deterministic business events and delivery anomalies; Python standard library only."""
import argparse
import csv
import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

# Single explicit contract shared by DDL, PySpark and CSV output.
COLUMNS = (
    ("event_id", "STRING"), ("order_id", "STRING"), ("event_sequence", "LONG"),
    ("event_timestamp", "TIMESTAMP"), ("ingestion_timestamp", "TIMESTAMP"),
    ("market", "STRING"), ("delivery_start", "TIMESTAMP"), ("delivery_end", "TIMESTAMP"),
    ("side", "STRING"), ("status", "STRING"), ("order_quantity_mwh", "DECIMAL(18,3)"),
    ("filled_quantity_mwh", "DECIMAL(18,3)"), ("remaining_quantity_mwh", "DECIMAL(18,3)"),
    ("open_quantity_mwh", "DECIMAL(18,3)"), ("limit_price_eur_mwh", "DECIMAL(18,2)"),
    ("scenario_id", "STRING"), ("arrival_batch_id", "LONG"),
)
TERMINAL = {"Filled", "Cancelled", "Rejected"}
BASE_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)
LIFECYCLES = (
    (("Submitted", 0), ("Accepted", 0), ("PartiallyFilled", 30),
     ("PartiallyFilled", 60), ("Filled", 100)),
    (("Submitted", 0), ("Accepted", 0), ("PartiallyFilled", 40), ("Filled", 100)),
    (("Submitted", 0), ("Accepted", 0), ("PartiallyFilled", 40), ("Cancelled", 40)),
    (("Submitted", 0), ("Rejected", 0)),
)


def _lifecycle(number, states, scenario, quantity=100, price="85.50"):
    quantity = Decimal(str(quantity)).quantize(Decimal("0.001"))
    result = []
    for seq, (status, percent) in enumerate(states, 1):
        filled = (quantity * Decimal(percent) / 100).quantize(Decimal("0.001"))
        result.append(dict(
            event_id=f"ORD-{number:03d}-EVT-{seq:03d}", order_id=f"ORD-{number:03d}",
            event_sequence=seq, event_timestamp=BASE_TIME + timedelta(minutes=seq),
            ingestion_timestamp=BASE_TIME, market=f"SYNTHETIC_ZONE_{number % 3 + 1}",
            delivery_start=BASE_TIME + timedelta(days=2),
            delivery_end=BASE_TIME + timedelta(days=2, hours=1),
            side="BUY" if number % 2 else "SELL", status=status,
            order_quantity_mwh=quantity, filled_quantity_mwh=filled,
            remaining_quantity_mwh=quantity - filled,
            open_quantity_mwh=Decimal("0.000") if status in TERMINAL else quantity - filled,
            limit_price_eur_mwh=Decimal(price).quantize(Decimal("0.01")),
            scenario_id=scenario, arrival_batch_id=0,
        ))
    return result


def _stamp(waves):
    result = []
    for wave_id, wave in enumerate(waves, 1):
        for position, event in enumerate(wave):
            result.append(dict(event, arrival_batch_id=wave_id,
                               ingestion_timestamp=BASE_TIME + timedelta(
                                   days=1, seconds=wave_id, microseconds=position)))
    return result


def generate_demo():
    """34 deliveries, 8 orders, 8 waves, including all mandatory scenarios."""
    plans = (
        (LIFECYCLES[0], "a_normal", (1, 2, 2, 4, 5)),
        (LIFECYCLES[1], "b_late", (1, 2, 6, 3)),
        (LIFECYCLES[0], "c_duplicate", (1, 2, 3, 4, 5)),
        (LIFECYCLES[2], "d_cancel", (1, 2, 4, 6)),
        (LIFECYCLES[3], "e_rejected", (1, 3)),
        (LIFECYCLES[0], "f_interleaved", (1, 2, 3, 6, 8)),
        (LIFECYCLES[1], "f_interleaved", (1, 3, 4, 7)),
        (LIFECYCLES[2], "f_interleaved", (1, 2, 5, 8)),
    )
    waves = [[] for _ in range(8)]
    for number, (states, scenario, arrivals) in enumerate(plans, 1):
        for event, wave in zip(_lifecycle(number, states, scenario), arrivals):
            waves[wave - 1].append(event)
            if number == 3 and event["event_sequence"] == 3:
                waves[6].append(event.copy())
    # Multiple same-key events are deliberately not physically sorted in wave 2.
    waves[1].reverse()
    return _stamp(waves)


def generate_volume(num_orders=1000, seed=42, duplicate_ratio=0.05,
                    out_of_order_ratio=0.10, wave_size=500):
    """Delay penultimate events in selected non-rejected orders; duplicate later."""
    for name, value in (("num_orders", num_orders), ("wave_size", wave_size)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{name} must be a positive integer")
    if not 0 <= duplicate_ratio <= 1 or not 0 <= out_of_order_ratio <= 1:
        raise ValueError("Anomaly ratios must be between zero and one")
    rng = random.Random(seed)
    orders = [_lifecycle(i, rng.choice(LIFECYCLES), "volume",
                         rng.randint(10, 500), f"{rng.randint(20, 200)}.{rng.randrange(100):02d}")
              for i in range(1, num_orders + 1)]
    eligible = [i for i, order in enumerate(orders) if len(order) >= 4]
    selected = set(rng.sample(eligible, int(len(eligible) * out_of_order_ratio)))
    delayed_ids = {orders[i][-2]["event_id"] for i in selected}
    logical = [order[seq] for seq in range(5) for order in orders if seq < len(order)]
    normal = [e for e in logical if e["event_id"] not in delayed_ids]
    late = [e for e in logical if e["event_id"] in delayed_ids]
    duplicates = rng.sample(logical, int(len(logical) * duplicate_ratio))
    # Separate phases guarantee delayed and duplicate deliveries occur in later waves.
    waves = [phase[start:start + wave_size] for phase in (normal, late, duplicates)
             for start in range(0, len(phase), wave_size)]
    return _stamp(waves)


def canonical_arrivals(events):
    """Reference convention: sort within a wave by order and business sequence."""
    return sorted(events, key=lambda e: (e["arrival_batch_id"], e["order_id"],
                                         e["event_sequence"], e["ingestion_timestamp"]))


def expected_results(events):
    """Reference oracle only; no streaming processor or historical reconstruction."""
    state, seen, result = {}, set(), []
    for event in canonical_arrivals(events):
        order = event["order_id"]
        previous = state.get(order)
        if event["event_id"] in seen:
            decision, reason = "DUPLICATE", "event_id_already_seen"
        elif previous and event["event_sequence"] <= previous["event_sequence"]:
            decision, reason = "STALE_EVENT", "sequence_not_newer_than_accepted"
        else:
            decision, reason = "ACCEPTED", "first_event" if previous is None else "newer_sequence"
            state[order] = event
        seen.add(event["event_id"])
        current = state[order]
        result.append(dict(
            event_id=event["event_id"], order_id=order,
            arrival_batch_id=event["arrival_batch_id"], event_sequence=event["event_sequence"],
            previous_accepted_status=previous["status"] if previous else "",
            current_accepted_status=current["status"],
            cumulative_filled_quantity_mwh=current["filled_quantity_mwh"],
            open_quantity_mwh=current["open_quantity_mwh"],
            processing_decision=decision, decision_reason=reason,
        ))
    return result


def write_csv(rows, stream):
    writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows({k: v.isoformat() if isinstance(v, datetime) else v
                     for k, v in row.items()} for row in rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("demo", "volume"), default="demo")
    parser.add_argument("--num-orders", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--duplicate-ratio", type=float, default=0.05)
    parser.add_argument("--out-of-order-ratio", type=float, default=0.10)
    parser.add_argument("--wave-size", type=int, default=500)
    parser.add_argument("--output-dir", type=Path, help="Write both fixtures; otherwise preview CSV")
    args = parser.parse_args()
    events = generate_demo() if args.mode == "demo" else generate_volume(
        args.num_orders, args.seed, args.duplicate_ratio, args.out_of_order_ratio, args.wave_size)
    if args.output_dir:
        args.output_dir.mkdir(parents=True, exist_ok=True)
        for name, rows in (("order_events.csv", events), ("expected_results.csv", expected_results(events))):
            with (args.output_dir / name).open("w", newline="", encoding="utf-8") as stream:
                write_csv(rows, stream)
    else:
        import sys
        write_csv(events, sys.stdout)


if __name__ == "__main__":
    main()
