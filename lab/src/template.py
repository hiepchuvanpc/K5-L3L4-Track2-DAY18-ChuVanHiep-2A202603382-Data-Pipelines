"""LAB 18 — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Implementation of the 7 functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    seed_file = seed_path if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    shipments = json.loads(seed_file.read_text(encoding="utf-8"))
    db = SourceDatabase()
    try:
        db.create_replication_slot("logix_m1_slot", start_lsn=0)
        for shipment in shipments:
            db.insert_shipment(shipment)

        # Keep the simulated changes later than every seed row's timestamp.
        latest_ts = max(row["updated_at_ms"] for row in db.get_all_orders())
        statuses = ("IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED")
        for step, status in enumerate(statuses, start=1):
            db.update_shipment_status(hop_shipment_id, status, latest_ts + step)
        db.hard_delete_shipment(delete_shipment_id, latest_ts + len(statuses) + 1)

        batch = db.extract_nightly_batch()
        events = db.read_cdc_events("logix_m1_slot", include_tombstones=True)
        delete_events = []
        tombstones = []
        hop_statuses = []
        for event in events:
            value = event["value"]
            if value is None:
                if event["key"] == delete_shipment_id:
                    tombstones.append(event)
                continue
            if event["key"] == delete_shipment_id and value["op"] == "d":
                delete_events.append(event)
            if event["key"] == hop_shipment_id and value["after"] is not None:
                hop_statuses.append(value["after"]["status"])

        batch_ids = [row["shipment_id"] for row in batch]
        return {
            "batch_shipment_ids": batch_ids,
            "batch_saw_delete": delete_shipment_id in batch_ids,
            "batch_saw_intermediate_failed": any(
                row["shipment_id"] == hop_shipment_id and row["status"] == "DELIVERY_FAILED"
                for row in batch
            ),
            "cdc_delete_events": delete_events,
            "tombstone_events": tombstones,
            "cdc_hop_statuses": hop_statuses,
        }
    finally:
        db.conn.close()


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Simulated failure between shipment and outbox writes")
        db.insert_outbox_event({
            "id": event_id,
            "aggregatetype": "Shipment",
            "aggregateid": str(order["shipment_id"]),
            "type": event_type,
            "payload": dict(order),
        })
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    payload = outbox_record["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    return broker.produce(
        f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}",
        key=str(outbox_record["aggregateid"]),
        value=payload,
        headers={"event_id": outbox_record["id"], "event_type": outbox_record["type"]},
    )


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    processed_count = 0
    max_offsets: Dict[int, int] = {}
    for msg in broker.poll_ordered_by_lsn(topic, group_id):
        value = msg.value
        if value is not None:
            op = value["op"]
            lsn = value["lsn"]
            if op in ("c", "u", "r"):
                after = value["after"]
                write_shipment = (
                    sink.upsert_shipment if sink.mode == "merge" else sink.append_shipment
                )
                write_shipment(
                    after["shipment_id"], after["depot_id"],
                    after["cod_amount_vnd"], after["status"], lsn,
                )
            elif op == "d" and sink.mode == "merge":
                sink.delete_shipment(msg.key, lsn)

        # Tombstones count toward crash injection and offset advancement too.
        processed_count += 1
        max_offsets[msg.partition] = max(max_offsets.get(msg.partition, -1), msg.offset)
        if crash_after_n is not None and processed_count == crash_after_n:
            raise SimulatedCrashError(f"Consumer crashed after {processed_count} messages")

    # LSN ordering can visit offsets out of order within a partition. Commit its
    # maximum only after the entire batch succeeds, including all sink writes.
    for partition, max_offset in max_offsets.items():
        broker.commit_offset(topic, group_id, partition, max_offset + 1)
    return processed_count


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    events_file = events_path if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"
    events = [
        json.loads(line) for line in events_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]

    def run_control(mode: str, inject_crash: bool) -> tuple[int, int, str]:
        # Each control owns its broker and sink; a replay reuses that same state.
        broker = LocalKafkaBroker()
        topic = "logix.public.cod_shipments"
        group_id = "logix_cod_proof"
        broker.create_topic(topic, num_partitions=6)
        for event in events:
            broker.produce(topic, key=event["key"], value=event["value"])
        sink = CodSinkTable(mode=mode)
        try:
            if inject_crash:
                try:
                    consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n)
                except SimulatedCrashError:
                    pass
            consume_batch_with_sink(broker, topic, group_id, sink)
            return sink.row_count(), sink.total_cod_vnd(), sink.sha256_checksum()
        finally:
            sink.conn.close()

    golden = run_control("merge", inject_crash=False)
    merge = run_control("merge", inject_crash=True)
    append_baseline = run_control("append", inject_crash=False)
    append = run_control("append", inject_crash=True)
    return {
        "golden_count": golden[0],
        "golden_total_cod_vnd": golden[1],
        "golden_sha256": golden[2],
        "merge_count": merge[0],
        "merge_total_cod_vnd": merge[1],
        "merge_sha256": merge[2],
        "merge_matches_golden": merge == golden,
        "append_count": append[0],
        "append_total_cod_vnd": append[1],
        "append_sha256": append[2],
        "append_corrupted": append != golden,
        "append_baseline_count": append_baseline[0],
        "append_baseline_total_cod_vnd": append_baseline[1],
        "append_baseline_sha256": append_baseline[2],
        "replay_extra_rows": append[0] - append_baseline[0],
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    db = SourceDatabase()
    slot_name = "logix_cod_slot"
    try:
        db.create_replication_slot(slot_name, start_lsn=0)
        db.pause_connector(slot_name)
        db.write_noise_events(noise_writes, bytes_each=4096)
        lag_while_paused = db.get_slot_lag_bytes(slot_name)

        db.resume_connector(slot_name)
        db.emit_heartbeat(slot_name)
        lag_after_heartbeat = db.get_slot_lag_bytes(slot_name)

        db.drop_replication_slot(slot_name)
        db.reclaim_wal()
        return {
            "lag_while_paused_bytes": lag_while_paused,
            "alert_triggered": lag_while_paused > wal_alert_threshold_bytes,
            "lag_after_heartbeat_bytes": lag_after_heartbeat,
            "retained_wal_after_drop_bytes": db.total_retained_wal_bytes(),
        }
    finally:
        db.conn.close()


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    previous = registry.get_latest_schema(subject)
    breaking_fields: List[str] = []
    reasons: List[str] = []
    if previous is not None:
        previous_fields = {field["name"]: field for field in previous["fields"]}
        for field in candidate_schema["fields"]:
            name = field["name"]
            if name in previous_fields:
                old_type = previous_fields[name]["type"]
                if field["type"] != old_type:
                    breaking_fields.append(name)
                    reasons.append(f"{name}: type changed from {old_type!r} to {field['type']!r}")
            elif field.get("required", True) and "default" not in field:
                breaking_fields.append(name)
                reasons.append(f"{name}: new required field has no default for old data")

    compatible = not breaking_fields
    version = registry.register_raw(subject, candidate_schema) if compatible else None
    return {
        "compatible": compatible,
        "registered_version": version,
        "breaking_fields": breaking_fields,
        "reasons": reasons,
    }


def main() -> None:
    """Run a smoke check of the five completed milestones."""
    print("=== LAB 18 Smoke Run ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")
    db.conn.close()

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("LAB 18 smoke run completed.")


if __name__ == "__main__":
    main()
