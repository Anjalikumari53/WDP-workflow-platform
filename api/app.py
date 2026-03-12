"""
Workflow Decision Platform — REST API
"""

import logging
import threading
from typing import Optional
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
from pathlib import Path

from engine.core import (
    init_db, create_request, get_request, get_request_by_idempotency_key,
    get_audit_trail, list_requests, list_workflows, load_workflow_config,
    reload_workflow_cache, execute_workflow, generate_idempotency_key,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger(__name__)

app = FastAPI(title="Workflow Decision Platform", version="1.0.0")

app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.on_event("startup")
def startup():
    init_db()
    logger.info("Database initialized")


class SubmitRequest(BaseModel):
    workflow_id: str
    data: dict
    idempotency_key: Optional[str] = Field(None)


@app.get("/", response_class=HTMLResponse)
def root():
    ui_path = Path(__file__).parent.parent / "ui" / "index.html"
    if ui_path.exists():
        return HTMLResponse(content=ui_path.read_text(encoding="utf-8"))
    return HTMLResponse("<h1>Workflow Decision Platform</h1><p>Visit <a href='/docs'>/docs</a></p>")


@app.get("/api/workflows")
def get_workflows():
    return {"workflows": list_workflows()}


@app.get("/api/workflows/{workflow_id}")
def get_workflow_config(workflow_id: str):
    try:
        return {"workflow": load_workflow_config(workflow_id)}
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.post("/api/workflows/reload")
def reload_workflows():
    reload_workflow_cache()
    return {"message": "Reloaded", "workflows": list_workflows()}


@app.post("/api/submit")
def submit_async(payload: SubmitRequest):
    try:
        load_workflow_config(payload.workflow_id)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))

    idem_key = payload.idempotency_key or generate_idempotency_key(payload.workflow_id, payload.data)
    existing = get_request_by_idempotency_key(idem_key)
    if existing:
        return {"request_id": existing["id"], "status": existing["status"],
                "duplicate": True, "idempotency_key": idem_key}

    req = create_request(payload.workflow_id, payload.data, idem_key)
    threading.Thread(
        target=execute_workflow,
        args=(req["id"], payload.workflow_id, payload.data),
        daemon=True
    ).start()

    return {"request_id": req["id"], "status": "pending",
            "duplicate": False, "idempotency_key": idem_key}


@app.post("/api/submit/sync")
def submit_sync(payload: SubmitRequest):
    try:
        load_workflow_config(payload.workflow_id)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))

    idem_key = payload.idempotency_key or generate_idempotency_key(payload.workflow_id, payload.data)
    existing = get_request_by_idempotency_key(idem_key)
    if existing:
        import json
        result = existing.get("result")
        if isinstance(result, str):
            result = json.loads(result) if result else {}
        return {"request_id": existing["id"], "status": existing["status"],
                "result": result, "duplicate": True,
                "audit_trail": get_audit_trail(existing["id"])}

    req = create_request(payload.workflow_id, payload.data, idem_key)
    result = execute_workflow(req["id"], payload.workflow_id, payload.data)
    final_req = get_request(req["id"])

    return {"request_id": req["id"], "status": final_req["status"],
            "result": result, "duplicate": False,
            "audit_trail": get_audit_trail(req["id"])}


@app.get("/api/requests/{request_id}")
def get_request_status(request_id: str):
    req = get_request(request_id)
    if not req:
        raise HTTPException(status_code=404, detail=f"Request '{request_id}' not found")
    import json
    input_data = req.get("input_data")
    if isinstance(input_data, str):
        input_data = json.loads(input_data) if input_data else {}
    result = req.get("result")
    if isinstance(result, str):
        result = json.loads(result) if result else None
    return {**req, "input_data": input_data, "result": result}


@app.get("/api/requests/{request_id}/audit")
def get_request_audit(request_id: str):
    req = get_request(request_id)
    if not req:
        raise HTTPException(status_code=404, detail=f"Request '{request_id}' not found")
    return {"request_id": request_id, "workflow_id": req["workflow_id"],
            "status": req["status"], "audit_trail": get_audit_trail(request_id)}


@app.get("/api/requests")
def list_all_requests(
    workflow_id: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    limit: int = Query(50)
):
    requests = list_requests(workflow_id=workflow_id, status=status, limit=limit)
    return {"requests": requests, "count": len(requests)}


@app.get("/api/health")
def health():
    return {"status": "ok"}