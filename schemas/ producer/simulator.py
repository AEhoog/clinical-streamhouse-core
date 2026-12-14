import json
import time
import uuid
from datetime import datetime, timezone
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from confluent_kafka import Producer
import psycopg2

app = FastAPI(title="Real-Time Clinical Streamhouse Core")

KAFKA_BROKER = "localhost:19092"
TOPIC = "fhir.patient.events"
RW_DSN = "host=localhost port=4566 dbname=dev user=root"

producer = Producer({"bootstrap.servers": KAFKA_BROKER})


def get_rw_conn():
    return psycopg2.connect(RW_DSN)


def init_risingwave():
    with open("schemas/fhir-events.sql", "r") as f:
        sql_script = f.read()
    conn = get_rw_conn()
    conn.autocommit = True
    with conn.cursor() as cur:
        for statement in sql_script.split(";"):
            stmt = statement.strip()
            if stmt:
                cur.execute(stmt)
    conn.close()


def publish_event(payload: dict):
    producer.produce(TOPIC, key=payload["patient_id"], value=json.dumps(payload))
    producer.flush()


@app.on_event("startup")
def startup_event():
    for _ in range(15):
        try:
            init_risingwave()
            break
        except Exception:
            time.sleep(2)


@app.get("/", response_class=HTMLResponse)
def serve_ui():
    with open("frontend/index.html", "r") as f:
        return f.read()


@app.post("/api/demo/dod-to-va")
def demo_dod_to_va():
    t0 = time.perf_counter()
    now = datetime.now(timezone.utc).isoformat()
    events = [
        {
            "event_id": str(uuid.uuid4()),
            "patient_id": "VET-90412",
            "facility": "DoD Landstuhl Regional Medical Center",
            "source_system": "MHS_GENESIS",
            "event_type": "Condition",
            "code": "SNOMED:38341003",
            "display_name": "Mechanical Valve Replacement / Anticoagulation Protocol",
            "dose_or_value": "Active",
            "event_ts": now,
        },
        {
            "event_id": str(uuid.uuid4()),
            "patient_id": "VET-90412",
            "facility": "VA Oklahoma City Medical Center",
            "source_system": "VISTA_CPRS",
            "event_type": "MedicationRequest",
            "code": "RxNorm:11289",
            "display_name": "Warfarin Sodium 5 MG Oral Tablet",
            "dose_or_value": "5mg Daily",
            "event_ts": now,
        },
        {
            "event_id": str(uuid.uuid4()),
            "patient_id": "VET-90412",
            "facility": "Tulsa Community Care Clinic",
            "source_system": "EXT_FHIR_BRIDGE",
            "event_type": "Observation",
            "code": "LOINC:6301-6",
            "display_name": "INR Coagulation Lab",
            "dose_or_value": "3.1 INR (Therapeutic)",
            "event_ts": now,
        },
    ]
    for ev in events:
        publish_event(ev)
    time.sleep(0.03)
    latency_ms = round((time.perf_counter() - t0) * 1000, 2)
    return {
        "status": "STREAMED_AND_MATERIALIZED",
        "latency_ms": latency_ms,
        "clicks_saved": 14,
        "ledger_hook": "APPROVED_AT_POINT_OF_CARE | OBLIGATED_IN_REALTIME_LEDGER",
    }


@app.post("/api/demo/drug-collision")
def demo_drug_collision():
    t0 = time.perf_counter()
    now = datetime.now(timezone.utc).isoformat()
    collision_order = {
        "event_id": str(uuid.uuid4()),
        "patient_id": "VET-90412",
        "facility": "VA Tulsa Urgent Care (Oracle Health)",
        "source_system": "ORACLE_HEALTH_EHRM",
        "event_type": "MedicationRequest",
        "code": "RxNorm:1191",
        "display_name": "Aspirin 325 MG Oral Tablet",
        "dose_or_value": "325mg STAT",
        "event_ts": now,
    }
    publish_event(collision_order)
    time.sleep(0.015)

    conn = get_rw_conn()
    with conn.cursor() as cur:
        cur.execute("SELECT active_med, active_facility, incoming_med, ordering_facility, safety_status FROM drug_collision_alerts LIMIT 5;")
        alerts = cur.fetchall()
    conn.close()
    latency_ms = round((time.perf_counter() - t0) * 1000, 2)
    return {
        "status": "COLLISION_INTERCEPTED",
        "latency_ms": latency_ms,
        "alerts": [
            {
                "active_med": r[0],
                "active_facility": r[1],
                "incoming_med": r[2],
                "ordering_facility": r[3],
                "safety_status": r[4],
            }
            for r in alerts
        ],
    }


@app.post("/api/demo/ransomware-replay")
def demo_ransomware_replay():
    t0 = time.perf_counter()
    conn = get_rw_conn()
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("DROP MATERIALIZED VIEW IF EXISTS drug_collision_alerts;")
        cur.execute("DROP MATERIALIZED VIEW IF EXISTS veteran_unified_timeline;")
        cur.execute("DROP SOURCE IF EXISTS fhir_event_stream;")
    conn.close()

    init_risingwave()
    time.sleep(0.25)

    conn = get_rw_conn()
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM veteran_unified_timeline;")
        recovered_count = cur.fetchone()[0]
    conn.close()

    recovery_sec = round(time.perf_counter() - t0, 3)
    return {
        "status": "OFFSET_0_REPLAY_COMPLETE",
        "recovery_seconds": recovery_sec,
        "recovered_events": recovered_count,
    }


@app.get("/api/timeline")
def get_timeline():
    conn = get_rw_conn()
    with conn.cursor() as cur:
        cur.execute(
            "SELECT patient_id, facility, source_system, event_type, display_name, dose_or_value, event_ts "
            "FROM veteran_unified_timeline ORDER BY event_ts DESC LIMIT 25;"
        )
        rows = cur.fetchall()
    conn.close()
    return [
        {
            "patient_id": r[0],
            "facility": r[1],
            "source_system": r[2],
            "event_type": r[3],
            "display_name": r[4],
            "dose_or_value": r[5],
            "event_ts": str(r[6]),
        }
        for r in rows
    ]
