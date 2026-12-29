"""Small execution manifests kept alongside, and outside, benchmark identities."""

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shlex
from uuid import uuid4


CURRENT = ContextVar("benchmark_session", default=None)


def stamp():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def manifest_path(results, identifier):
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", identifier):
        raise ValueError(f"Invalid session ID: {identifier}")
    return results / "sessions" / f"{identifier}.json"


class Session:
    def __init__(self, results, action, config):
        self.root = results.resolve()
        identifier = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:12]
        self.path = manifest_path(self.root, identifier)
        self.outcome = "COMPLETED"
        self.data = {"id": identifier, "action": action, "config": str(config.resolve()),
                     "startedAt": stamp(), "status": "RUNNING", "attempts": [],
                     "reused": {}, "calibrations": {}}

    def save(self):
        from orchestrator.bench import json_write
        json_write(self.path, self.data)

    def relative(self, path):
        return str(Path(path).resolve().relative_to(self.root))


@contextmanager
def execution(results, action, config):
    session = Session(results, action, config)
    session.path.parent.mkdir(parents=True, exist_ok=True)
    session.save()
    token = CURRENT.set(session)
    identifier = session.data["id"]
    print(f"Session {identifier} | {action}", flush=True)
    try:
        yield
    except KeyboardInterrupt:
        session.outcome = "INTERRUPTED"
        raise
    except BaseException:
        if session.outcome != "BLOCKED":
            session.outcome = "FAILED"
        raise
    finally:
        session.data["status"] = session.outcome
        session.data["endedAt"] = stamp()
        CURRENT.reset(token)
        session.save()
        command = shlex.join(["python3", "-m", "orchestrator.bench", "export-evidence", "--results", str(results),
                              "--session", identifier, "--output", f"evidence-{identifier}.zip"])
        print(f"Session {identifier} {session.data['status']}\n{command}", flush=True)


def mark(status):
    if session := CURRENT.get():
        session.outcome = status


def record_attempt(path):
    if session := CURRENT.get():
        session.data["attempts"].append(session.relative(path))
        session.save()


def record_reuse(path, verdict=None):
    if session := CURRENT.get():
        reference = session.relative(path)
        if reference in session.data["attempts"]:
            return
        status_file = Path(path) / "status.json"
        status = json.loads(status_file.read_text()) if status_file.is_file() else {}
        entry = session.data["reused"].setdefault(reference, {})
        entry.update({k: status[k] for k in ("status", "correctness") if k in status})
        if verdict:
            entry.update(verdict)
        session.save()


def record_calibration(identity, *, trial=None, **record):
    if session := CURRENT.get():
        entry = session.data["calibrations"].setdefault(identity, {"trials": []})
        entry.update(record)
        if trial:
            if "attempt" in trial:
                trial = dict(trial, attempt=session.relative(trial["attempt"]))
            entry["trials"].append(trial)
        session.save()


def list_sessions(results):
    rows = []
    for path in sorted((results / "sessions").glob("*.json"), reverse=True):
        data = json.loads(path.read_text())
        rows.append({**{key: data.get(key) for key in ("id", "action", "startedAt", "endedAt", "status")},
                     "attempts": len(data["attempts"]), "reused": len(data["reused"]),
                     "calibrations": len(data["calibrations"])})
    return rows
