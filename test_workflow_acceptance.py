"""Acceptance checks for the synthetic SQLite reference, using no external service."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from workflow_acceptance import Conflict, StateError, SyntheticSystems, Workflow, demo, encoded

HERE = Path(__file__).resolve().parent


class WorkflowAcceptance(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="workflow-test-", dir=HERE)
        self.folder = Path(self.temporary.name).resolve()
        self.assertEqual(self.folder.parent, HERE)
        self.systems = SyntheticSystems(self.folder / "destination.sqlite")
        self.flow = Workflow(self.folder / "workflow.sqlite", self.systems)

    def tearDown(self):
        self.flow.close()
        self.systems.close()
        self.temporary.cleanup()

    def receive(self, **changes):
        values = dict(request_id="req-1", delivery_id="delivery-1", category="sales", summary="Synthetic service enquiry")
        values.update(changes)
        return self.flow.receive(**values)

    def approve(self):
        return self.flow.approve("req-1", 1, "sales", "reviewer-a")

    def reopen(self):
        self.flow.close()
        self.systems.close()
        self.systems = SyntheticSystems(self.folder / "destination.sqlite")
        self.flow = Workflow(self.folder / "workflow.sqlite", self.systems)

    def test_invalid_input_has_no_durable_request_or_delivery(self):
        for change in [dict(request_id=""), dict(delivery_id="../private"), dict(category="other"), dict(category=[]), dict(summary=""), dict(summary="x" * 241), dict(summary="line\nbreak"), dict(revision=True), dict(revision=0), dict(revision="1")]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.receive(**change)
        self.assertEqual(self.flow.db.execute("SELECT COUNT(*) FROM requests").fetchone()[0], 0)
        self.assertEqual(self.flow.db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0], 0)
        self.assertEqual(self.systems.counts(), {"records": 0, "notifications": 0})

    def test_review_and_current_mapping_are_required_before_destination_write(self):
        self.assertEqual(self.receive()["state"], "review_required")
        for action in [lambda: self.flow.write("req-1"), lambda: self.flow.notify("req-1"), lambda: self.flow.approve("req-1", 2, "sales", "reviewer-a"), lambda: self.flow.approve("req-1", True, "sales", "reviewer-a"), lambda: self.flow.approve("req-1", 1, "support", "reviewer-a")]:
            with self.assertRaises(ValueError):
                action()
        self.assertEqual(self.systems.counts()["records"], 0)
        self.assertEqual(self.approve()["state"], "approved")

    def test_delivery_id_and_business_id_conflicts_are_rejected_without_new_rows(self):
        self.receive()
        for change in [dict(summary="Conflicting content"), dict(delivery_id="delivery-2", summary="Different content"), dict(request_id="req-2")]:
            with self.assertRaises(Conflict):
                self.receive(**change)
        self.assertEqual(self.flow.db.execute("SELECT COUNT(*) FROM requests").fetchone()[0], 1)
        self.assertEqual(self.flow.db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0], 1)

    def test_duplicate_deliveries_keep_the_business_state_and_one_destination_record(self):
        self.receive()
        self.receive()
        self.receive(delivery_id="delivery-2")
        self.approve()
        self.assertEqual(self.flow.write("req-1")["receipt"], "crm:req-1")
        self.assertEqual(self.receive(delivery_id="delivery-3")["state"], "record_saved")
        with self.assertRaises(StateError):
            self.flow.write("req-1")
        self.flow.notify("req-1")
        self.assertEqual(self.receive(delivery_id="delivery-4")["state"], "complete")
        self.assertEqual(self.systems.counts(), {"records": 1, "notifications": 1})

    def test_known_before_write_failure_can_retry_from_approved_state(self):
        self.receive()
        self.approve()
        result = self.flow.write("req-1", "before_write")
        self.assertEqual(result["state"], "approved")
        self.assertEqual(result["error"], "injected_before_write")
        self.assertEqual(self.systems.counts()["records"], 0)
        self.assertEqual(self.flow.write("req-1")["state"], "record_saved")
        self.assertEqual(self.systems.counts()["records"], 1)

    def test_lost_response_requires_lookup_not_blind_write_retry(self):
        self.receive()
        self.approve()
        self.assertEqual(self.flow.write("req-1", "lost_response")["state"], "reconcile_required")
        self.assertEqual(self.systems.counts()["records"], 1)
        with self.assertRaises(StateError):
            self.flow.write("req-1")
        self.assertEqual(self.flow.reconcile("req-1")["receipt"], "crm:req-1")
        self.assertEqual(self.systems.counts()["records"], 1)
        states = [row[0] for row in self.flow.db.execute("SELECT state FROM events ORDER BY sequence")]
        self.assertEqual(states[-3:], ["write_pending", "reconcile_required", "record_saved"])

    def test_mismatched_lookup_is_fail_closed(self):
        self.receive()
        self.approve()
        self.flow.write("req-1", "lost_response")
        wrong = self.systems.lookup("req-1")
        wrong["owner"] = "unapproved-owner"
        with self.systems.db:
            self.systems.db.execute("UPDATE records SET data=? WHERE request_id=?", (encoded(wrong), "req-1"))
        with self.assertRaises(Conflict):
            self.flow.reconcile("req-1")
        self.assertEqual(self.flow.snapshot("req-1")["state"], "reconcile_required")
        self.assertEqual(self.systems.counts()["notifications"], 0)

    def test_revision_invalidates_approval_and_uses_only_the_new_mapping(self):
        self.receive(category="unclear")
        self.flow.approve("req-1", 1, "sales", "reviewer-a")
        self.assertEqual(self.flow.revise("req-1", "support", "Revised synthetic service request")["state"], "review_required")
        for action in [lambda: self.flow.write("req-1"), lambda: self.flow.approve("req-1", 1, "sales", "reviewer-a")]:
            with self.assertRaises(StateError):
                action()
        self.flow.approve("req-1", 2, "support", "reviewer-b")
        self.flow.write("req-1")
        saved = self.systems.lookup("req-1")
        self.assertEqual((saved["revision"], saved["queue"], saved["owner"]), (2, "support", "reviewer-b"))
        with self.assertRaises(StateError):
            self.flow.revise("req-1", "sales", "A post-write update is outside this model")

    def test_modified_persisted_approval_is_not_used(self):
        self.receive()
        self.approve()
        with self.flow.db:
            self.flow.db.execute("UPDATE requests SET approval=? WHERE request_id=?", (encoded(dict(revision=1, digest="wrong", queue="sales", owner="other-owner")), "req-1"))
        with self.assertRaises(StateError):
            self.flow.write("req-1")
        self.assertEqual(self.systems.counts()["records"], 0)

    def test_unexpected_stop_preserves_pending_journal_for_explicit_reconciliation(self):
        self.receive()
        self.approve()
        with patch.object(self.systems, "save", side_effect=RuntimeError("Synthetic worker stop")), self.assertRaises(RuntimeError):
            self.flow.write("req-1")
        self.reopen()
        self.assertEqual(self.flow.snapshot("req-1")["state"], "write_pending")
        self.assertEqual(self.flow.reconcile("req-1")["state"], "approved")
        self.assertEqual(self.flow.write("req-1")["state"], "record_saved")

    def test_notification_failure_survives_reopen_and_recovers_without_crm_save(self):
        self.receive()
        self.approve()
        self.flow.write("req-1")
        self.assertEqual(self.flow.notify("req-1", True)["state"], "notification_failed")
        self.reopen()
        with patch.object(self.systems, "save", side_effect=AssertionError("CRM save must not run during notification recovery")):
            self.assertEqual(self.flow.notify("req-1")["state"], "complete")
        self.assertEqual(self.systems.counts(), {"records": 1, "notifications": 1})

    def test_committed_notification_with_lost_response_recovers_one_notice_after_reopen(self):
        self.receive()
        self.approve()
        self.flow.write("req-1")
        original_send = self.systems.send

        def commit_then_stop(request_id, receipt, fail=False):
            original_send(request_id, receipt, fail)
            raise RuntimeError("Synthetic notification response lost after commit")

        with patch.object(self.systems, "send", side_effect=commit_then_stop), self.assertRaises(RuntimeError):
            self.flow.notify("req-1")
        self.assertEqual(self.flow.snapshot("req-1")["state"], "notification_pending")
        self.assertEqual(self.systems.counts(), {"records": 1, "notifications": 1})
        self.reopen()
        with patch.object(self.systems, "save", side_effect=AssertionError("Notification recovery must not save the CRM record")) as crm_save:
            self.assertEqual(self.flow.notify("req-1")["state"], "complete")
            crm_save.assert_not_called()
        self.assertEqual(self.systems.counts(), {"records": 1, "notifications": 1})

    def test_destination_drift_after_save_blocks_notification(self):
        self.receive()
        self.approve()
        self.flow.write("req-1")
        changed = self.systems.lookup("req-1")
        changed["queue"] = "support"
        with self.systems.db:
            self.systems.db.execute("UPDATE records SET data=? WHERE request_id=?", (encoded(changed), "req-1"))
        with self.assertRaises(Conflict):
            self.flow.notify("req-1")
        self.assertEqual(self.flow.snapshot("req-1")["state"], "record_saved")
        self.assertEqual(self.systems.counts(), {"records": 1, "notifications": 0})

    def test_fresh_process_reconciles_committed_result_and_finishes_notification(self):
        self.receive()
        self.approve()
        self.flow.write("req-1", "lost_response")
        self.flow.close()
        self.systems.close()
        code = "import json,os,sys;from pathlib import Path;from workflow_acceptance import Workflow,SyntheticSystems;p=Path(sys.argv[1]);s=SyntheticSystems(p/'destination.sqlite');w=Workflow(p/'workflow.sqlite',s);w.reconcile('req-1');r=w.notify('req-1');print(json.dumps({'pid':os.getpid(),'result':r,'counts':s.counts()}));w.close();s.close()"
        result = subprocess.run([sys.executable, "-c", code, str(self.folder)], cwd=HERE, capture_output=True, text=True, check=True, timeout=20)
        data = json.loads(result.stdout)
        self.assertNotEqual(data["pid"], os.getpid())
        self.assertEqual(data["result"]["state"], "complete")
        self.assertEqual(data["counts"], {"records": 1, "notifications": 1})

    def test_demo_writes_observed_evidence_and_preserves_existing_runs(self):
        target = self.folder / "demo-output"
        with patch("socket.socket", side_effect=AssertionError("Network is forbidden")) as network:
            report = demo(target)
        network.assert_not_called()
        self.assertTrue(all(report["checks"].values()))
        self.assertEqual(report["counts"], {"records": 2, "notifications": 2})
        self.assertEqual(json.loads((target / "evidence.json").read_text(encoding="utf8")), report)
        before = (target / "evidence.json").read_bytes()
        with self.assertRaises(ValueError):
            demo(target)
        self.assertEqual((target / "evidence.json").read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
