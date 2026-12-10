"""tools/ci/stage_wait.py: each answer a late shard's wait can get, on a planted job list."""

import unittest

from stage_wait import STAGE_ABSENT_S, verdict

P = "linux-build /"


def job(name, status="completed", conclusion="success"):
    return {"name": name, "status": status, "conclusion": conclusion if status == "completed" else None}


class Verdict(unittest.TestCase):
    def test_every_job_waited_for_succeeded_goes(self):
        jobs = [job(P + " lane matrix"), job(P + " product (linux)"), job(P + " image_engine (linux)"),
                job(P + " generators_pct_edge (linux)", "in_progress")]
        self.assertTrue(verdict(jobs, P, ["product", "image_engine"], 30).startswith("go:"))

    def test_a_job_waited_for_still_running_waits(self):
        jobs = [job(P + " lane matrix"), job(P + " product (linux)", "in_progress")]
        self.assertTrue(verdict(jobs, P, ["product"], 30).startswith("wait:"))

    def test_a_failed_cancelled_or_skipped_job_fails(self):
        for c in ("failure", "cancelled", "skipped", "timed_out"):
            jobs = [job(P + " lane matrix"), job(P + " product (linux)", conclusion=c)]
            self.assertTrue(verdict(jobs, P, ["product"], 30).startswith("fail:"), c)

    def test_a_job_not_waited_for_that_failed_is_not_this_shards(self):
        jobs = [job(P + " lane matrix"), job(P + " product (linux)"), job(P + " generators_pct_edge (linux)", conclusion="failure")]
        self.assertTrue(verdict(jobs, P, ["product"], 30).startswith("go:"))

    def test_a_key_with_no_job_fails_rather_than_hangs(self):
        jobs = [job(P + " lane matrix"), job(P + " product (linux)")]
        self.assertTrue(verdict(jobs, P, ["product", "renamed_key"], 30).startswith("fail:"))

    def test_a_key_missing_while_the_matrix_runs_waits(self):
        jobs = [job(P + " lane matrix", "in_progress"), job(P + " product (linux)", "queued")]
        self.assertTrue(verdict(jobs, P, ["product", "image_engine"], 30).startswith("wait:"))

    def test_a_failed_matrix_fails(self):
        jobs = [job(P + " lane matrix", conclusion="failure")]
        self.assertTrue(verdict(jobs, P, ["product"], 30).startswith("fail:"))

    def test_no_stage_yet_waits_then_fails(self):
        jobs = [job("linux-early / shard-01 (linux)", "in_progress")]
        self.assertTrue(verdict(jobs, P, ["product"], 30).startswith("wait:"))
        self.assertTrue(verdict(jobs, P, ["product"], STAGE_ABSENT_S).startswith("fail:"))

    def test_no_keys_waits_for_every_job(self):
        jobs = [job(P + " lane matrix"), job(P + " product (linux)"), job(P + " image_engine (linux)", "queued")]
        self.assertTrue(verdict(jobs, P, [], 30).startswith("wait:"))


if __name__ == "__main__":
    unittest.main()
