import unittest

from scheduler_core import Scheduler


class SchedulerRulesTest(unittest.TestCase):
    def setUp(self):
        self.s = Scheduler(steps_per_tick=1, save_delay_ticks=1)

    def test_backfill_prefers_later_pausable_and_keeps_unpausable_queued(self):
        blocker = self.s.submit_job("single", pausable=False, target_steps=0)
        dual = self.s.submit_job("dual", target_steps=0)
        unpausable = self.s.submit_job("single", pausable=False, target_steps=0)
        pausable = self.s.submit_job("single", pausable=True, target_steps=0)

        self.assertEqual(self.s.nodes["node-1"].job_id, blocker["id"])
        self.assertEqual(self.s.nodes["node-2"].job_id, pausable["id"])
        self.assertEqual(self.s.jobs[unpausable["id"]].status, "queued")
        self.assertEqual(self.s.jobs[pausable["id"]].status, "running")
        self.assertEqual(self.s.jobs[dual["id"]].status, "queued")

    def test_backfilled_pausable_job_can_be_checkpointed_after_blocker_ends(self):
        blocker = self.s.submit_job("single", pausable=False, target_steps=0)
        dual = self.s.submit_job("dual", target_steps=0)
        self.s.submit_job("single", pausable=False, target_steps=0)
        pausable = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(2)

        self.s.end_job(blocker["id"])
        self.assertEqual(self.s.jobs[dual["id"]].status, "preparing")
        self.assertEqual(self.s.nodes["node-2"].state, "checkpointing")

        self.s.tick(1)
        self.assertEqual(self.s.jobs[dual["id"]].status, "running")
        self.assertEqual(self.s.jobs[pausable["id"]].status, "paused")
        self.assertEqual(self.s.jobs[pausable["id"]].checkpoint_step, 3)
        self.assertEqual(self.s.nodes["node-1"].state, "dual")
        self.assertEqual(self.s.nodes["node-2"].state, "dual")

    def test_dual_starts_only_after_both_checkpoint_acks(self):
        a = self.s.submit_job("single", pausable=True, target_steps=0)
        b = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(2)
        dual = self.s.submit_job("dual", target_steps=0)

        self.s.tick(1)

        self.assertEqual(self.s.jobs[dual["id"]].status, "running")
        for node_id in ("node-1", "node-2"):
            node = self.s.nodes[node_id]
            self.assertEqual(node.state, "dual")
            self.assertEqual(node.job_id, dual["id"])

        job_a = self.s.jobs[a["id"]]
        job_b = self.s.jobs[b["id"]]
        self.assertEqual(job_a.status, "paused")
        self.assertEqual(job_b.status, "paused")
        self.assertEqual(job_a.checkpoint_step, 3)  # two ticks + checkpoint tick
        self.assertEqual(job_b.checkpoint_step, 3)

    def test_save_failure_reports_start_failure_and_resumes_stopped_jobs(self):
        a = self.s.submit_job("single", pausable=True, target_steps=0)
        b = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(2)

        self.s.simulate_save_failure("node-2", True)
        dual = self.s.submit_job("dual", target_steps=0)
        self.s.tick(1)

        self.assertEqual(self.s.jobs[dual["id"]].status, "start_failed")
        self.assertIn("node-2", self.s.jobs[dual["id"]].error)

        job_a = self.s.jobs[a["id"]]
        job_b = self.s.jobs[b["id"]]
        self.assertEqual(job_a.status, "running")
        self.assertEqual(job_b.status, "running")
        self.assertEqual(job_a.resume_count, 1)
        self.assertEqual(job_a.step, 3)
        self.assertEqual(job_b.step, 3)

        self.s.tick(1)
        self.assertEqual(job_a.step, 4)
        self.assertEqual(job_b.step, 4)
        self.assertEqual(self.s.nodes["node-1"].job_id, a["id"])
        self.assertEqual(self.s.nodes["node-2"].job_id, b["id"])

    def test_held_old_receipt_does_not_release_resumed_node(self):
        a = self.s.submit_job("single", pausable=True, target_steps=0)
        b = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(1)

        self.s.set_hold_receipts("node-1", True)
        self.s.simulate_save_failure("node-2", True)
        dual = self.s.submit_job("dual", target_steps=0)
        self.s.tick(1)

        self.assertEqual(self.s.jobs[dual["id"]].status, "start_failed")
        held = [r for r in self.s.receipts.values() if r.status == "held"]
        self.assertEqual(len(held), 1)
        old_receipt = held[0]
        self.assertEqual(old_receipt.node_id, "node-1")

        epoch_before = self.s.nodes["node-1"].active_epoch
        self.s.tick(2)
        self.assertEqual(self.s.nodes["node-1"].job_id, a["id"])
        step_before_release = self.s.jobs[a["id"]].step

        released = self.s.release_receipt(old_receipt.id)
        self.assertEqual(released["status"], "stale")
        self.assertEqual(self.s.nodes["node-1"].job_id, a["id"])
        self.assertEqual(self.s.nodes["node-1"].state, "running")
        self.assertGreater(self.s.nodes["node-1"].active_epoch, epoch_before - 1)
        self.assertGreaterEqual(self.s.jobs[a["id"]].step, step_before_release)

    def test_held_checkpoint_receipt_blocks_dual_until_released(self):
        self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(1)
        self.s.set_hold_receipts("node-1", True)
        dual = self.s.submit_job("dual", target_steps=0)

        self.s.tick(1)
        self.assertEqual(self.s.jobs[dual["id"]].status, "preparing")
        self.assertEqual(self.s.nodes["node-1"].state, "checkpointing")
        self.assertEqual(self.s.nodes["node-2"].state, "reserved")

        held_id = next(
            rid for rid, r in self.s.receipts.items()
            if r.node_id == "node-1" and r.status == "held"
        )
        self.s.release_receipt(held_id)
        self.assertEqual(self.s.jobs[dual["id"]].status, "running")
        self.assertEqual(self.s.nodes["node-1"].state, "dual")

    def test_ending_task_fences_late_receipt_and_dual_starts(self):
        single = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.set_hold_receipts("node-1", True)
        dual = self.s.submit_job("dual", target_steps=0)
        self.s.tick(1)

        held_id = next(
            rid for rid, r in self.s.receipts.items()
            if r.node_id == "node-1" and r.status == "held"
        )
        self.s.end_job(single["id"])
        self.assertEqual(self.s.jobs[dual["id"]].status, "running")

        receipt = self.s.release_receipt(held_id)
        self.assertEqual(receipt["status"], "stale")
        self.assertEqual(self.s.nodes["node-1"].job_id, dual["id"])
        self.assertEqual(self.s.nodes["node-1"].state, "dual")

    def test_dual_completion_resumes_paused_singles_from_checkpoint(self):
        a = self.s.submit_job("single", pausable=True, target_steps=0)
        b = self.s.submit_job("single", pausable=True, target_steps=0)
        self.s.tick(2)
        dual = self.s.submit_job("dual", target_steps=2)
        self.s.tick(3)  # checkpoint tick + two dual increments

        self.assertEqual(self.s.jobs[dual["id"]].status, "completed")
        self.assertEqual(self.s.jobs[a["id"]].status, "running")
        self.assertEqual(self.s.jobs[b["id"]].status, "running")
        self.assertEqual(self.s.jobs[a["id"]].checkpoint_step, 3)
        self.s.tick(1)
        self.assertEqual(self.s.jobs[a["id"]].step, 4)
        self.assertEqual(self.s.jobs[b["id"]].step, 4)

    def test_stopping_single_completes_on_target_tick_and_dual_reserves_node(self):
        s = Scheduler(steps_per_tick=1, save_delay_ticks=2)
        a = s.submit_job("single", pausable=True, target_steps=4)
        b = s.submit_job("single", pausable=True, target_steps=0)
        s.tick(2)
        dual = s.submit_job("dual", target_steps=0)
        self.assertEqual(s.jobs[a["id"]].status, "stopping")

        s.tick(1)  # A=3, still saving
        self.assertEqual(s.jobs[a["id"]].status, "stopping")
        s.tick(1)  # A reaches 4 on the same tick its checkpoint was due

        job_a = s.jobs[a["id"]]
        self.assertEqual(job_a.status, "completed")
        self.assertEqual(job_a.step, 4)
        self.assertEqual(job_a.finished_tick, s.tick_count)
        # The same-tick checkpoint request was fenced by the completion: no
        # receipt for the completed job was ever generated.
        self.assertFalse(any(r.job_id == a["id"] for r in s.receipts.values()))
        # The preparing dual reserved the completion-freed node and started
        # once the other node's checkpoint acknowledgement arrived.
        self.assertEqual(s.jobs[dual["id"]].status, "running")
        self.assertEqual(s.nodes["node-1"].job_id, dual["id"])
        self.assertEqual(s.nodes["node-1"].state, "dual")
        self.assertEqual(s.jobs[b["id"]].status, "paused")

        s.tick(1)
        self.assertEqual(s.jobs[a["id"]].step, 4)  # completed jobs never advance

    def test_completion_with_held_save_failure_receipt_then_stale_release(self):
        s = Scheduler(steps_per_tick=1, save_delay_ticks=1)
        a = s.submit_job("single", pausable=True, target_steps=5)
        b = s.submit_job("single", pausable=True, target_steps=0)
        s.tick(2)
        s.set_hold_receipts("node-1", True)
        s.simulate_save_failure("node-1", True)
        dual = s.submit_job("dual", target_steps=0)

        s.tick(1)  # A=3, checkpoint fails -> save_failed held; B acked -> paused
        self.assertEqual(s.jobs[a["id"]].status, "stopping")
        s.tick(2)  # A keeps computing and reaches its target while stopping

        job_a = s.jobs[a["id"]]
        self.assertEqual(job_a.status, "completed")
        self.assertEqual(job_a.step, 5)
        self.assertEqual(s.jobs[dual["id"]].status, "running")

        held = next(r for r in s.receipts.values() if r.status == "held")
        self.assertEqual(held.kind, "save_failed")
        self.assertEqual(held.node_id, "node-1")
        released = s.release_receipt(held.id)

        # Releasing the completed job's old receipt changes nothing.
        self.assertEqual(released["status"], "stale")
        self.assertEqual(s.jobs[a["id"]].status, "completed")
        self.assertEqual(s.jobs[a["id"]].step, 5)
        self.assertEqual(s.jobs[dual["id"]].status, "running")
        self.assertEqual(s.nodes["node-1"].job_id, dual["id"])
        self.assertEqual(s.nodes["node-1"].state, "dual")
        self.assertEqual(s.jobs[b["id"]].status, "paused")

    def test_valid_save_failure_from_other_node_fails_dual_and_releases_reserved_node(self):
        s = Scheduler(steps_per_tick=1, save_delay_ticks=2)
        a = s.submit_job("single", pausable=True, target_steps=2)
        b = s.submit_job("single", pausable=True, target_steps=0)
        s.tick(2)  # A completes; node-1 idles
        self.assertEqual(s.jobs[a["id"]].status, "completed")

        s.set_hold_receipts("node-2", True)
        s.simulate_save_failure("node-2", True)
        dual = s.submit_job("dual", target_steps=0)
        s.tick(2)  # node-1 reserved; node-2 save failure receipt held

        self.assertEqual(s.jobs[dual["id"]].status, "preparing")
        self.assertEqual(s.nodes["node-1"].state, "reserved")
        self.assertEqual(s.nodes["node-1"].job_id, dual["id"])

        held = next(r for r in s.receipts.values() if r.status == "held")
        self.assertEqual(held.kind, "save_failed")
        released = s.release_receipt(held.id)

        # The valid failure receipt from the other node still fails the start.
        self.assertEqual(released["status"], "applied")
        self.assertEqual(s.jobs[dual["id"]].status, "start_failed")
        self.assertIn("node-2", s.jobs[dual["id"]].error)
        # The reserved node is returned to the scheduling queue; the completed
        # single is not resumed; the unfinished single keeps running.
        self.assertEqual(s.nodes["node-1"].state, "idle")
        self.assertIsNone(s.nodes["node-1"].job_id)
        self.assertEqual(s.jobs[a["id"]].status, "completed")
        self.assertEqual(s.jobs[b["id"]].status, "running")

        c = s.submit_job("single", pausable=True, target_steps=0)
        self.assertEqual(s.jobs[c["id"]].status, "running")
        self.assertEqual(s.nodes["node-1"].job_id, c["id"])



if __name__ == "__main__":
    unittest.main()
