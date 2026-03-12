"""
Core Workflow Engine
Handles: state management, rule evaluation, audit logging, idempotency
"""

import sqlite3
import json
import uuid
import time
import hashlib
import random
import logging
from datetime import datetime, timezone
from typing import Any, Optional
from pathlib import Path
import yaml

logger = logging.getLogger(__name__)

DB_PATH = Path(__file__).parent.parent / "workflow_state.db"


# ─────────────────────────────────────────────
# DATABASE / STATE LAYER
# ─────────────────────────────────────────────

def _dict_row_factory(cursor, row):
    return {col[0]: row[idx] for idx, col in enumerate(cursor.description)}


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = _dict_row_factory
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def init_db():
    conn = get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS requests (
            id TEXT PRIMARY KEY,
            idempotency_key TEXT UNIQUE,
            workflow_id TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            input_data TEXT NOT NULL,
            result TEXT,
            current_stage TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            completed_at TEXT
        );

        CREATE TABLE IF NOT EXISTS audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id TEXT NOT NULL,
            stage_id TEXT NOT NULL,
            stage_name TEXT NOT NULL,
            event_type TEXT NOT NULL,
            outcome TEXT,
            score INTEGER,
            rule_traces TEXT,
            details TEXT,
            timestamp TEXT NOT NULL,
            duration_ms INTEGER,
            FOREIGN KEY (request_id) REFERENCES requests(id)
        );

        CREATE TABLE IF NOT EXISTS stage_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id TEXT NOT NULL,
            stage_id TEXT NOT NULL,
            attempt INTEGER NOT NULL DEFAULT 1,
            status TEXT NOT NULL,
            input_snapshot TEXT,
            output_snapshot TEXT,
            error_message TEXT,
            started_at TEXT NOT NULL,
            ended_at TEXT,
            FOREIGN KEY (request_id) REFERENCES requests(id)
        );

        CREATE INDEX IF NOT EXISTS idx_requests_idempotency ON requests(idempotency_key);
        CREATE INDEX IF NOT EXISTS idx_audit_request ON audit_log(request_id);
        CREATE INDEX IF NOT EXISTS idx_stage_history_request ON stage_history(request_id);
    """)
    conn.commit()
    conn.close()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def create_request(workflow_id: str, input_data: dict, idempotency_key: str) -> dict:
    request_id = str(uuid.uuid4())
    conn = get_db()
    try:
        conn.execute(
            """INSERT INTO requests (id, idempotency_key, workflow_id, status, input_data, created_at, updated_at)
               VALUES (?, ?, ?, 'pending', ?, ?, ?)""",
            (request_id, idempotency_key, workflow_id, json.dumps(input_data), now_iso(), now_iso())
        )
        conn.commit()
        return {"id": request_id, "idempotency_key": idempotency_key, "status": "pending"}
    finally:
        conn.close()


def get_request(request_id: str) -> Optional[dict]:
    conn = get_db()
    try:
        row = conn.execute("SELECT * FROM requests WHERE id = ?", (request_id,)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def get_request_by_idempotency_key(key: str) -> Optional[dict]:
    conn = get_db()
    try:
        row = conn.execute("SELECT * FROM requests WHERE idempotency_key = ?", (key,)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def update_request_status(request_id: str, status: str, result: dict = None, current_stage: str = None):
    conn = get_db()
    try:
        completed_at = now_iso() if status in ("approved", "rejected", "manual_review", "failed") else None
        conn.execute(
            """UPDATE requests SET status=?, result=?, current_stage=?, updated_at=?, completed_at=?
               WHERE id=?""",
            (status, json.dumps(result) if result else None, current_stage, now_iso(), completed_at, request_id)
        )
        conn.commit()
    finally:
        conn.close()


def write_audit(request_id: str, stage_id: str, stage_name: str, event_type: str,
                outcome: str = None, score: int = None, rule_traces: list = None,
                details: dict = None, duration_ms: int = None):
    conn = get_db()
    try:
        conn.execute(
            """INSERT INTO audit_log (request_id, stage_id, stage_name, event_type, outcome,
               score, rule_traces, details, timestamp, duration_ms)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (request_id, stage_id, stage_name, event_type, outcome, score,
             json.dumps(rule_traces or []), json.dumps(details or {}), now_iso(), duration_ms)
        )
        conn.commit()
    finally:
        conn.close()


def get_audit_trail(request_id: str) -> list:
    conn = get_db()
    try:
        rows = conn.execute(
            "SELECT * FROM audit_log WHERE request_id = ? ORDER BY timestamp", (request_id,)
        ).fetchall()
        result = []
        for row in rows:
            r = dict(row)
            r["rule_traces"] = json.loads(r["rule_traces"] or "[]")
            r["details"] = json.loads(r["details"] or "{}")
            result.append(r)
        return result
    finally:
        conn.close()


def list_requests(workflow_id: str = None, status: str = None, limit: int = 50) -> list:
    conn = get_db()
    try:
        query = "SELECT * FROM requests WHERE 1=1"
        params = []
        if workflow_id:
            query += " AND workflow_id = ?"
            params.append(workflow_id)
        if status:
            query += " AND status = ?"
            params.append(status)
        query += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)
        rows = conn.execute(query, params).fetchall()
        results = []
        for row in rows:
            r = dict(row)
            r["input_data"] = json.loads(r["input_data"])
            r["result"] = json.loads(r["result"]) if r["result"] else None
            results.append(r)
        return results
    finally:
        conn.close()


# ─────────────────────────────────────────────
# CONFIGURATION LOADER
# ─────────────────────────────────────────────

CONFIG_DIR = Path(__file__).parent.parent / "config"
_workflow_cache: dict = {}


def load_workflow_config(workflow_id: str) -> dict:
    if workflow_id in _workflow_cache:
        return _workflow_cache[workflow_id]

    config_file = CONFIG_DIR / f"{workflow_id}.yaml"
    if not config_file.exists():
        raise ValueError(f"Workflow '{workflow_id}' not found")

    with open(config_file) as f:
        config = yaml.safe_load(f)

    _workflow_cache[workflow_id] = config["workflow"]
    return config["workflow"]


def list_workflows() -> list:
    configs = []
    for f in CONFIG_DIR.glob("*.yaml"):
        try:
            with open(f) as fh:
                c = yaml.safe_load(fh)["workflow"]
                configs.append({
                    "id": c["id"],
                    "name": c["name"],
                    "description": c.get("description", ""),
                    "version": c.get("version", "1.0")
                })
        except Exception:
            pass
    return configs


def reload_workflow_cache():
    _workflow_cache.clear()


# ─────────────────────────────────────────────
# RULES ENGINE
# ─────────────────────────────────────────────

def evaluate_condition(data: dict, rule: dict) -> tuple[bool, Any]:
    operator = rule.get("operator")

    if "expression" in rule:
        allowed_names = {k: v for k, v in data.items() if isinstance(v, (int, float, str, bool, type(None)))}
        try:
            actual = eval(rule["expression"], {"__builtins__": {"None": None}}, allowed_names)
        except NameError as e:
            missing = str(e).split("'")[1] if "'" in str(e) else None
            if missing:
                allowed_names[missing] = None
                try:
                    actual = eval(rule["expression"], {"__builtins__": {"None": None}}, allowed_names)
                except Exception:
                    return False, None
            else:
                return False, None
        except Exception as e:
            logger.warning(f"Expression eval failed: {rule['expression']}: {e}")
            return False, None
    else:
        actual = data.get(rule["field"])

    target = rule.get("value")

    if operator == "gte":
        return (actual is not None and actual >= target), actual
    elif operator == "lte":
        return (actual is not None and actual <= target), actual
    elif operator == "gt":
        return (actual is not None and actual > target), actual
    elif operator == "lt":
        return (actual is not None and actual < target), actual
    elif operator == "eq":
        return actual == target, actual
    elif operator == "neq":
        return actual != target, actual
    elif operator == "in":
        return actual in target, actual
    elif operator == "not_in":
        return actual not in target, actual
    elif operator == "between":
        lo, hi = target
        return (actual is not None and lo <= actual <= hi), actual
    elif operator == "exists":
        return actual is not None, actual
    else:
        raise ValueError(f"Unknown operator: {operator}")


def run_rules_stage(data: dict, stage: dict) -> dict:
    traces = []
    failed_mandatory = []

    for rule in stage.get("rules", []):
        matched, actual = evaluate_condition(data, rule)
        weight = rule.get("weight", "mandatory")
        on_match = rule.get("on_match")

        trace = {
            "rule_id": rule["id"],
            "rule_name": rule["name"],
            "matched": matched,
            "actual_value": actual,
            "expected": rule.get("value"),
            "operator": rule.get("operator"),
            "weight": weight,
            "message": rule.get("message", ""),
        }
        traces.append(trace)

        if weight == "mandatory" and not matched:
            failed_mandatory.append(rule["id"])
        elif matched and on_match:
            return {"outcome": on_match, "traces": traces, "failed_rules": []}

    if failed_mandatory:
        return {
            "outcome": stage.get("on_failure", "reject"),
            "traces": traces,
            "failed_rules": failed_mandatory
        }

    return {"outcome": "pass", "traces": traces, "failed_rules": []}


def run_scoring_stage(data: dict, stage: dict) -> dict:
    total_score = 0
    traces = []

    for rule in stage.get("rules", []):
        matched, actual = evaluate_condition(data, rule)
        score_delta = rule.get("score", 0) if matched else 0
        total_score += score_delta

        traces.append({
            "rule_id": rule["id"],
            "rule_name": rule["name"],
            "matched": matched,
            "actual_value": actual,
            "score_awarded": score_delta,
            "operator": rule.get("operator"),
        })

    thresholds = stage.get("thresholds", {})
    auto_approve = thresholds.get("auto_approve", 70)
    manual_review = thresholds.get("manual_review", 40)

    if total_score >= auto_approve:
        outcome = stage.get("on_high", "approve")
        tier = "high"
    elif total_score >= manual_review:
        outcome = stage.get("on_medium", "manual_review")
        tier = "medium"
    else:
        outcome = stage.get("on_low", "reject")
        tier = "low"

    return {
        "outcome": outcome,
        "score": total_score,
        "tier": tier,
        "traces": traces,
        "thresholds": thresholds,
    }


# ─────────────────────────────────────────────
# SIMULATED EXTERNAL DEPENDENCY
# ─────────────────────────────────────────────

def call_external_service(service_name: str, data: dict) -> dict:
    time.sleep(random.uniform(0.05, 0.3))

    if random.random() < 0.15:
        raise ConnectionError(f"External service '{service_name}' temporarily unavailable (simulated)")

    if service_name == "credit_bureau":
        credit_score = data.get("credit_score", 600)
        return {
            "verified": True,
            "bureau_score": credit_score + random.randint(-10, 10),
            "derogatory_marks": 0 if credit_score > 680 else random.randint(0, 2),
            "verification_id": str(uuid.uuid4())[:8].upper(),
        }

    elif service_name == "background_check":
        return {
            "status": "clear",
            "criminal_record": False,
            "identity_verified": True,
            "verification_id": str(uuid.uuid4())[:8].upper(),
        }

    return {"status": "ok", "verification_id": str(uuid.uuid4())[:8].upper()}


def run_external_stage(data: dict, stage: dict) -> dict:
    service = stage["service"]
    retry_config = stage.get("retry", {"max_attempts": 1, "backoff_seconds": 1})
    max_attempts = retry_config.get("max_attempts", 1)
    backoff = retry_config.get("backoff_seconds", 1)

    last_error = None
    for attempt in range(1, max_attempts + 1):
        try:
            result = call_external_service(service, data)
            return {
                "outcome": "pass",
                "service_result": result,
                "attempts": attempt,
            }
        except Exception as e:
            last_error = str(e)
            logger.warning(f"External call attempt {attempt}/{max_attempts} failed: {e}")
            if attempt < max_attempts:
                time.sleep(backoff * attempt)

    return {
        "outcome": stage.get("on_failure", "manual_review"),
        "error": last_error,
        "attempts": max_attempts,
    }


# ─────────────────────────────────────────────
# IDEMPOTENCY
# ─────────────────────────────────────────────

def generate_idempotency_key(workflow_id: str, data: dict) -> str:
    payload = json.dumps({"workflow_id": workflow_id, "data": data}, sort_keys=True)
    return hashlib.sha256(payload.encode()).hexdigest()[:32]


# ─────────────────────────────────────────────
# WORKFLOW EXECUTOR
# ─────────────────────────────────────────────

def execute_workflow(request_id: str, workflow_id: str, input_data: dict) -> dict:
    config = load_workflow_config(workflow_id)
    stages = config.get("stages", [])

    update_request_status(request_id, "processing", current_stage="start")
    final_outcome = None
    accumulated_data = dict(input_data)

    for stage in stages:
        stage_id = stage["id"]
        stage_name = stage.get("name", stage_id)
        stage_type = stage["type"]
        t_start = time.time()

        update_request_status(request_id, "processing", current_stage=stage_id)
        write_audit(request_id, stage_id, stage_name, "stage_start",
                    details={"input_keys": list(accumulated_data.keys())})

        try:
            if stage_type == "validation":
                outcome, traces = _run_validation(accumulated_data, config)
                duration_ms = int((time.time() - t_start) * 1000)
                write_audit(request_id, stage_id, stage_name, "stage_complete",
                            outcome=outcome, rule_traces=traces, duration_ms=duration_ms)
                if outcome != "pass":
                    final_outcome = stage.get("on_failure", "reject")
                    break

            elif stage_type == "idempotency":
                duration_ms = int((time.time() - t_start) * 1000)
                write_audit(request_id, stage_id, stage_name, "stage_complete",
                            outcome="pass", duration_ms=duration_ms,
                            details={"message": "Idempotency verified - new request"})

            elif stage_type == "rules":
                result = run_rules_stage(accumulated_data, stage)
                duration_ms = int((time.time() - t_start) * 1000)
                write_audit(request_id, stage_id, stage_name, "stage_complete",
                            outcome=result["outcome"], rule_traces=result["traces"],
                            duration_ms=duration_ms,
                            details={"failed_rules": result.get("failed_rules", [])})
                if result["outcome"] not in ("pass", "approve"):
                    final_outcome = result["outcome"]
                    break

            elif stage_type == "scoring":
                result = run_scoring_stage(accumulated_data, stage)
                duration_ms = int((time.time() - t_start) * 1000)
                write_audit(request_id, stage_id, stage_name, "stage_complete",
                            outcome=result["outcome"], score=result["score"],
                            rule_traces=result["traces"], duration_ms=duration_ms,
                            details={"tier": result["tier"], "thresholds": result["thresholds"]})
                if result["outcome"] in ("reject", "manual_review"):
                    final_outcome = result["outcome"]
                    break
                accumulated_data["_risk_score"] = result["score"]
                accumulated_data["_risk_tier"] = result["tier"]

            elif stage_type == "external":
                result = run_external_stage(accumulated_data, stage)
                duration_ms = int((time.time() - t_start) * 1000)
                write_audit(request_id, stage_id, stage_name, "stage_complete",
                            outcome=result["outcome"], duration_ms=duration_ms,
                            details={"service": stage["service"],
                                     "attempts": result.get("attempts", 1),
                                     "service_result": result.get("service_result"),
                                     "error": result.get("error")})
                if result["outcome"] not in ("pass",):
                    final_outcome = result["outcome"]
                    break
                if "service_result" in result:
                    accumulated_data[f"_ext_{stage['service']}"] = result["service_result"]

            elif stage_type == "decision":
                pass

        except Exception as e:
            duration_ms = int((time.time() - t_start) * 1000)
            logger.exception(f"Stage {stage_id} raised unexpected error")
            write_audit(request_id, stage_id, stage_name, "stage_error",
                        outcome="error", duration_ms=duration_ms,
                        details={"error": str(e)})
            final_outcome = "failed"
            break

    if final_outcome is None:
        final_outcome = "approve"

    status_map = {
        "approve": "approved",
        "reject": "rejected",
        "manual_review": "manual_review",
        "failed": "failed",
    }
    terminal_status = status_map.get(final_outcome, final_outcome)

    result_payload = {
        "decision": terminal_status,
        "workflow_id": workflow_id,
        "completed_at": now_iso(),
    }

    update_request_status(request_id, terminal_status, result=result_payload)
    write_audit(request_id, "final", "Final Decision", "workflow_complete",
                outcome=terminal_status,
                details={"decision": terminal_status, "workflow_version": config.get("version", "1.0")})

    return result_payload


def _run_validation(data: dict, config: dict) -> tuple[str, list]:
    required = config.get("input_schema", {}).get("required", [])
    missing = [f for f in required if data.get(f) is None]
    traces = [{"field": f, "present": f not in missing} for f in required]
    outcome = "reject" if missing else "pass"
    return outcome, traces