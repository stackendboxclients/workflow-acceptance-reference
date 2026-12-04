"""Synthetic, local SQLite workflow reference. No LLM, network or real CRM."""
import argparse
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import re
import sqlite3


class Conflict(ValueError):
    pass


class StateError(ValueError):
    pass


class BeforeWrite(Exception):
    pass


class ResponseLost(Exception):
    pass


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def digest(value):
    return hashlib.sha256(encoded(value).encode("utf-8")).hexdigest()


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", value):
        raise ValueError("Use a non-empty synthetic identifier of at most 64 characters")
    return value


def payload(category, summary, revision):
    if category not in ("sales", "support", "unclear") or not isinstance(category, str):
        raise ValueError("Unknown category")
    if type(revision) is not int or not 1 <= revision <= 1000000:
        raise ValueError("Revision must be a positive bounded integer")
    if not isinstance(summary, str) or not summary.strip() or len(summary) > 240 or not summary.isprintable():
        raise ValueError("Use a short, printable synthetic summary")
    return {"category": category, "summary": summary.strip(), "revision": revision}


def connection(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    return db


@contextmanager
def transaction(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
    except BaseException:
        db.rollback()
        raise
    else:
        db.commit()


class SyntheticSystems:
    """Separate durable local tables stand in for a CRM and notification service."""
    def __init__(self, path):
        self.db = connection(path)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS records (request_id TEXT PRIMARY KEY, data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS notifications (request_id TEXT PRIMARY KEY, receipt TEXT NOT NULL);
        """)

    def lookup(self, request_id):
        row = self.db.execute("SELECT data FROM records WHERE request_id=?", (request_id,)).fetchone()
        return None if row is None else json.loads(row["data"])

    def save(self, expected, fault=None):
        if fault == "before_write":
            raise BeforeWrite("Synthetic failure before the destination write")
        record = dict(expected, receipt="crm:" + expected["request_id"])
        with transaction(self.db):
            self.db.execute("INSERT OR IGNORE INTO records VALUES (?,?)", (expected["request_id"], encoded(record)))
            if self.lookup(expected["request_id"]) != record:
                raise Conflict("Destination request ID already holds different content or mapping")
        if fault == "lost_response":
            raise ResponseLost("Destination committed, but its synthetic response was lost")
        return record

    def send(self, request_id, receipt, fail=False):
        if fail:
            raise BeforeWrite("Synthetic notification failure")
        with transaction(self.db):
            self.db.execute("INSERT OR IGNORE INTO notifications VALUES (?,?)", (request_id, receipt))
            existing = self.db.execute("SELECT receipt FROM notifications WHERE request_id=?", (request_id,)).fetchone()[0]
            if existing != receipt:
                raise Conflict("Notification references a different destination record")

    def counts(self):
        return {name: self.db.execute("SELECT COUNT(*) FROM " + name).fetchone()[0] for name in ("records", "notifications")}

    def close(self):
        self.db.close()


class Workflow:
    def __init__(self, path, systems):
        self.db, self.systems = connection(path), systems
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS requests (
                request_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, payload TEXT NOT NULL,
                digest TEXT NOT NULL, state TEXT NOT NULL, approval TEXT, approval_hash TEXT,
                receipt TEXT, error TEXT);
            CREATE TABLE IF NOT EXISTS deliveries (delivery_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, digest TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS events (sequence INTEGER PRIMARY KEY, request_id TEXT, state TEXT, detail TEXT);
        """)

    def _row(self, request_id):
        row = self.db.execute("SELECT * FROM requests WHERE request_id=?", (identifier(request_id),)).fetchone()
        if row is None:
            raise StateError("Unknown business request ID")
        return row

    def _change(self, request_id, state, error=None, receipt=None):
        self.db.execute("UPDATE requests SET state=?,error=?,receipt=COALESCE(?,receipt) WHERE request_id=?", (state, error, receipt, request_id))
        self.db.execute("INSERT INTO events(request_id,state,detail) VALUES (?,?,?)", (request_id, state, error))

    def receive(self, request_id, delivery_id, category, summary, revision=1):
        request_id, delivery_id = identifier(request_id), identifier(delivery_id)
        data = payload(category, summary, revision)
        fingerprint = digest(data)
        with transaction(self.db):
            delivery = self.db.execute("SELECT * FROM deliveries WHERE delivery_id=?", (delivery_id,)).fetchone()
            if delivery and (delivery["request_id"] != request_id or delivery["digest"] != fingerprint):
                raise Conflict("Delivery ID was replayed with different business content")
            current = self.db.execute("SELECT digest FROM requests WHERE request_id=?", (request_id,)).fetchone()
            if current and current["digest"] != fingerprint:
                raise Conflict("Business request ID conflicts with its current revision; use explicit revise")
            if not current:
                self.db.execute("INSERT INTO requests(request_id,revision,payload,digest,state) VALUES (?,?,?,?,?)", (request_id, revision, encoded(data), fingerprint, "review_required"))
                self._change(request_id, "review_required")
            self.db.execute("INSERT OR IGNORE INTO deliveries VALUES (?,?,?)", (delivery_id, request_id, fingerprint))
        return self.snapshot(request_id)

    def revise(self, request_id, category, summary):
        with transaction(self.db):
            row = self._row(request_id)
            if row["state"] not in ("review_required", "approved"):
                raise StateError("Reconcile or finish an existing destination write before changing this request")
            data = payload(category, summary, row["revision"] + 1)
            self.db.execute("UPDATE requests SET revision=?,payload=?,digest=?,approval=NULL,approval_hash=NULL WHERE request_id=?", (data["revision"], encoded(data), digest(data), request_id))
            self._change(request_id, "review_required")
        return self.snapshot(request_id)

    def approve(self, request_id, revision, queue, owner):
        with transaction(self.db):
            row = self._row(request_id)
            category = json.loads(row["payload"])["category"]
            if row["state"] not in ("review_required", "approved") or type(revision) is not int or revision != row["revision"]:
                raise StateError("Approval must name the current reviewable revision")
            if queue not in ("sales", "support") or (category != "unclear" and queue != category):
                raise ValueError("The reviewed queue must match the known category")
            approval = {"revision": revision, "digest": row["digest"], "queue": queue, "owner": identifier(owner)}
            self.db.execute("UPDATE requests SET approval=?,approval_hash=? WHERE request_id=?", (encoded(approval), digest(approval), request_id))
            self._change(request_id, "approved")
        return self.snapshot(request_id)

    def _expected(self, row):
        approval = json.loads(row["approval"] or "null")
        if not isinstance(approval, dict) or digest(approval) != row["approval_hash"] or approval.get("revision") != row["revision"] or approval.get("digest") != row["digest"]:
            raise StateError("Current input and destination mapping have no matching approval")
        data = json.loads(row["payload"])
        if digest(data) != row["digest"]:
            raise StateError("Persisted input digest does not match its content")
        return dict(data, request_id=row["request_id"], payload_digest=row["digest"], queue=approval["queue"], owner=approval["owner"])

    def write(self, request_id, fault=None):
        if fault not in (None, "before_write", "lost_response"):
            raise ValueError("Unknown synthetic write fault")
        with transaction(self.db):
            row = self._row(request_id)
            if row["state"] != "approved":
                raise StateError("A destination write requires current approval, not a retry guess")
            expected = self._expected(row)
            self._change(request_id, "write_pending")
        try:
            saved = self.systems.save(expected, fault)
        except BeforeWrite:
            state, error, receipt = "approved", "injected_before_write", None
        except ResponseLost:
            state, error, receipt = "reconcile_required", "injected_response_lost", None
        else:
            state, error, receipt = "record_saved", None, saved["receipt"]
        with transaction(self.db):
            self._change(request_id, state, error, receipt)
        return self.snapshot(request_id)

    def reconcile(self, request_id):
        with transaction(self.db):
            row = self._row(request_id)
            if row["state"] not in ("write_pending", "reconcile_required"):
                raise StateError("Only an uncertain destination write can be reconciled")
            expected, found = self._expected(row), self.systems.lookup(request_id)
            if found is not None and found != dict(expected, receipt="crm:" + request_id):
                raise Conflict("Looked-up destination does not match the approved revision and mapping")
            self._change(request_id, "approved" if found is None else "record_saved", None, None if found is None else found["receipt"])
        return self.snapshot(request_id)

    def notify(self, request_id, fail=False):
        if type(fail) is not bool:
            raise ValueError("Notification fault must be a boolean")
        with transaction(self.db):
            row = self._row(request_id)
            if row["state"] not in ("record_saved", "notification_pending", "notification_failed"):
                raise StateError("Notification requires a reconciled saved record")
            expected = dict(self._expected(row), receipt=row["receipt"])
            if not row["receipt"] or self.systems.lookup(request_id) != expected:
                raise Conflict("Notification destination is not the approved saved record")
            self._change(request_id, "notification_pending")
        try:
            self.systems.send(request_id, row["receipt"], fail)
        except BeforeWrite:
            state, error = "notification_failed", "injected_notification_failure"
        else:
            state, error = "complete", None
        with transaction(self.db):
            self._change(request_id, state, error)
        return self.snapshot(request_id)

    def snapshot(self, request_id):
        row = self._row(request_id)
        return {key: row[key] for key in ("request_id", "revision", "state", "receipt", "error")}

    def close(self):
        self.db.close()


def demo(directory):
    directory = Path(directory)
    if directory.exists():
        raise ValueError("Choose a new demo directory so earlier evidence is preserved")
    directory.mkdir(parents=True)
    systems = SyntheticSystems(directory / "destination.sqlite")
    flow = Workflow(directory / "workflow.sqlite", systems)
    trace = []
    trace.append(dict(case="intake", **flow.receive("req-001", "delivery-a", "sales", "Synthetic pilot enquiry")))
    flow.approve("req-001", 1, "sales", "reviewer-a")
    flow.receive("req-001", "delivery-b", "sales", "Synthetic pilot enquiry")
    trace.append(dict(case="before_write", **flow.write("req-001", "before_write"), counts=systems.counts()))
    trace.append(dict(case="committed_response_lost", **flow.write("req-001", "lost_response"), counts=systems.counts()))
    flow.close()
    systems.close()
    systems = SyntheticSystems(directory / "destination.sqlite")
    flow = Workflow(directory / "workflow.sqlite", systems)
    trace.append(dict(case="reopened_and_reconciled", **flow.reconcile("req-001"), counts=systems.counts()))
    trace.append(dict(case="notification_failure", **flow.notify("req-001", True), counts=systems.counts()))
    trace.append(dict(case="notification_recovery", **flow.notify("req-001"), counts=systems.counts()))
    flow.receive("req-002", "delivery-c", "unclear", "Synthetic service follow-up")
    flow.approve("req-002", 1, "sales", "reviewer-a")
    flow.revise("req-002", "support", "Synthetic revised service follow-up")
    stale_rejected = False
    try:
        flow.approve("req-002", 1, "sales", "reviewer-a")
    except StateError:
        stale_rejected = True
    flow.approve("req-002", 2, "support", "reviewer-b")
    flow.write("req-002")
    flow.notify("req-002")
    records = [systems.lookup(key) for key in ("req-001", "req-002")]
    checks = {"before_write_created_no_record": trace[1]["counts"]["records"] == 0,
              "lost_response_record_reconciled": trace[2]["counts"]["records"] == trace[3]["counts"]["records"] == 1,
              "notification_retry_kept_one_record": trace[4]["counts"]["records"] == trace[5]["counts"]["records"] == 1,
              "stale_approval_rejected": stale_rejected, "revised_mapping_saved": records[1]["revision"] == 2 and records[1]["queue"] == "support" and records[1]["owner"] == "reviewer-b"}
    report = {"synthetic": True, "network_calls": 0, "trace": trace, "checks": checks, "counts": systems.counts(), "records": records,
              "scope": "Sequential local SQLite model, not a real connector or production delivery guarantee"}
    flow.close()
    systems.close()
    (directory / "evidence.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    if not all(checks.values()):
        raise AssertionError("A demo acceptance check failed")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--demo", action="store_true")
    parser.add_argument("--directory", type=Path)
    args = parser.parse_args()
    if not args.demo or args.directory is None:
        parser.error("Use --demo --directory NEW_DIRECTORY")
    print(json.dumps(demo(args.directory), indent=2))
