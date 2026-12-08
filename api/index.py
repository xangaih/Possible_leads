# api/index.py — Vercel entry point.
#
# Serves the same three endpoints as pipeline/server.py (/leads, /status, /run)
# but stores results and progress in Supabase instead of local memory/disk,
# because Vercel functions don't share memory and can't keep files between
# requests. The pipeline itself (extract -> score -> reply -> enrich) is reused
# unchanged from pipeline/.
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import httpx
from fastapi import APIRouter, FastAPI, HTTPException

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "pipeline"))

import run as pipeline_run  # noqa: E402  (pipeline/run.py)

LEADS_PATH = ROOT / "leads.json"
BUSINESS_PATH = ROOT / "business.json"

# A run that hasn't updated its progress for this long is treated as dead
# (e.g. the function hit its time limit), so a new run can start.
STALE_AFTER_SECONDS = 330

app = FastAPI()
router = APIRouter()


# ── Supabase (PostgREST) helpers ─────────────────────────────────────────────

def _supabase():
    url = os.environ.get("SUPABASE_URL", "").rstrip("/")
    key = os.environ.get("SUPABASE_SECRET_KEY") or os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "")
    if not url or not key:
        raise HTTPException(500, "SUPABASE_URL / SUPABASE_SECRET_KEY are not set on Vercel")
    headers = {"apikey": key, "Content-Type": "application/json"}
    if not key.startswith("sb_"):  # legacy JWT service_role key
        headers["Authorization"] = f"Bearer {key}"
    return f"{url}/rest/v1/pipeline_state", headers


def _get(key: str):
    url, headers = _supabase()
    r = httpx.get(url, headers=headers, params={"key": f"eq.{key}", "select": "value"}, timeout=20)
    r.raise_for_status()
    rows = r.json()
    return rows[0]["value"] if rows else None


def _put(key: str, value) -> None:
    url, headers = _supabase()
    r = httpx.post(
        url,
        headers={**headers, "Prefer": "resolution=merge-duplicates,return=minimal"},
        params={"on_conflict": "key"},
        content=json.dumps({
            "key": key,
            "value": value,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }),
        timeout=20,
    )
    r.raise_for_status()


def _set_status(running: bool, progress: str, done: int, total: int) -> None:
    _put("status", {
        "running": running, "progress": progress, "done": done, "total": total,
        "heartbeat": time.time(),
    })


# ── Endpoints (same shapes as pipeline/server.py) ────────────────────────────

@router.get("/leads")
def get_leads():
    return _get("output") or {}


@router.get("/status")
def get_status():
    s = dict(_get("status") or {"running": False, "progress": "", "done": 0, "total": 0})
    if s.get("running") and time.time() - s.get("heartbeat", 0) > STALE_AFTER_SECONDS:
        s["running"] = False
        s["progress"] = "Error: previous run timed out"
    s.pop("heartbeat", None)
    return s


@router.post("/run")
def run_pipeline():
    if get_status()["running"]:
        raise HTTPException(status_code=409, detail="Pipeline is already running")

    leads = json.loads(LEADS_PATH.read_text())
    business = json.loads(BUSINESS_PATH.read_text())
    total = len(leads)
    _set_status(True, "Starting...", 0, total)

    # Runs inside this request (Vercel can't keep background threads alive after
    # the response). The UI polls /status meanwhile, which reads from Supabase.
    try:
        output = {}
        done = 0
        with ThreadPoolExecutor(max_workers=pipeline_run.MAX_WORKERS) as pool:
            futures = [
                pool.submit(pipeline_run.process_lead, lead, business, i + 1, total)
                for i, lead in enumerate(leads)
            ]
            for future in as_completed(futures):
                username, result = future.result()
                output[username] = result
                done += 1
                _set_status(True, f"[{done}/{total}] {username}", done, total)

        ordered = {lead["username"]: output[lead["username"]] for lead in leads}
        _put("output", ordered)
        _set_status(False, "Done", total, total)
    except Exception as e:
        _set_status(False, f"Error: {e}", 0, total)
        raise HTTPException(500, f"Error: {e}")

    return {"status": "done"}


# Vercel may hand the app either "/api/leads" or "/leads"; accept both.
app.include_router(router, prefix="/api")
app.include_router(router)
