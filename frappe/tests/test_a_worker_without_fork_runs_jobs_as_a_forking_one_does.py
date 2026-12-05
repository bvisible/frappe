# //// Neoffice — added file (no upstream equivalent): the worker without fork of background_jobs.py (WorkerNoFork,
# //// neoffice-maintenance#3599) runs a job exactly as the forking worker does, and is off unless the bench asks for it.
import contextlib
import os
import signal
import time
import traceback
from unittest.mock import patch

from rq import Queue, Worker
from rq.job import Job, JobStatus

import frappe
import frappe.utils.background_jobs as background_jobs
from frappe.tests.utils import FrappeTestCase
from frappe.utils.background_jobs import (
	FrappeWorker,
	FrappeWorkerNoFork,
	WorkerNoFork,
	execute_job,
	get_redis_conn,
	no_fork_wanted,
)

MODULE = "frappe.tests.test_a_worker_without_fork_runs_jobs_as_a_forking_one_does"
CACHE_KEY = "neoffice_test_worker_without_fork"
WORKER_DEADLINE = 120


def record_job(arg):
	"""The job of the tests: what it saw, kept in Redis where the test reads it whatever process ran it."""
	frappe.cache.set_value(
		f"{CACHE_KEY}:{arg}",
		{"pid": os.getpid(), "site": frappe.local.site, "user": frappe.session.user, "arg": arg},
	)
	return arg * 2


def failing_job():
	return 1 / 0


def slow_job(seconds):
	time.sleep(seconds)
	return "done"


class TestAWorkerWithoutForkRunsJobsAsAForkingOneDoes(FrappeTestCase):
	def setUp(self):
		self.connection = get_redis_conn()
		self.queue = Queue(
			f"{background_jobs.get_bench_id()}:neoffice-nofork-test-{frappe.generate_hash(length=8)}",
			connection=self.connection,
		)
		self.addCleanup(self.queue.delete, delete_jobs=True)
		self.site = frappe.local.site

	def enqueue(self, method, timeout=60, **kwargs):
		return self.queue.enqueue_call(
			execute_job,
			timeout=timeout,
			kwargs={
				"site": self.site,
				"user": "Administrator",
				"method": method,
				"event": None,
				"job_name": method,
				"is_async": True,
				"kwargs": kwargs,
			},
		)

	def run_worker(self, worker_class) -> int:
		"""Run `worker_class` in burst mode in a process of its own, as supervisor runs a worker; its pid.

		The worker's process forgets the test's site without closing its database connection: the socket is shared
		with the test, and closing it would close the test's own."""
		pid = os.fork()
		if pid == 0:
			code = 1
			try:
				frappe.local.db = None
				frappe.destroy()
				worker_class([self.queue], connection=self.connection).work(
					burst=True, logging_level="WARNING"
				)
				code = 0
			except BaseException:
				traceback.print_exc()
			finally:
				os._exit(code)
		deadline = time.monotonic() + WORKER_DEADLINE
		while True:
			done, status = os.waitpid(pid, os.WNOHANG)
			if done:
				self.assertEqual(os.waitstatus_to_exitcode(status), 0)
				return pid
			if time.monotonic() > deadline:
				os.kill(pid, signal.SIGKILL)
				os.waitpid(pid, 0)
				self.fail(f"the worker did not end in {WORKER_DEADLINE} s")
			time.sleep(0.05)

	def status(self, job):
		return Job.fetch(job.id, connection=self.connection).get_status()

	def test_off_by_default_and_on_by_the_bench_key_or_the_upstream_variable(self):
		with patch.dict(os.environ, {}, clear=False):
			os.environ.pop("FRAPPE_BACKGROUND_WORKERS_NOFORK", None)
			with patch.dict(frappe.conf, {"background_workers_nofork": 0}):
				self.assertFalse(no_fork_wanted())
			with patch.dict(frappe.conf, {"background_workers_nofork": 1}):
				self.assertTrue(no_fork_wanted())
			with patch.dict(os.environ, {"FRAPPE_BACKGROUND_WORKERS_NOFORK": "1"}):
				self.assertTrue(no_fork_wanted())

	def test_bench_worker_keeps_the_forking_worker_unless_the_bench_asks(self):
		started = []

		def fake_work(worker, *args, **kwargs):
			started.append(type(worker))

		with (
			patch.object(Worker, "work", fake_work),
			patch.object(background_jobs.frappe, "init_site", contextlib.nullcontext),
			patch.object(background_jobs, "get_redis_conn", return_value=self.connection),
			patch.object(background_jobs, "_start_sentry"),
			patch.object(background_jobs, "_freeze_gc"),
			patch.object(background_jobs, "set_niceness"),
		):
			with patch.object(background_jobs, "no_fork_wanted", return_value=False):
				background_jobs.start_worker(queue="short")
			with patch.object(background_jobs, "no_fork_wanted", return_value=True):
				background_jobs.start_worker(queue="short")
		self.assertEqual(started, [Worker, WorkerNoFork])
		self.assertTrue(issubclass(FrappeWorkerNoFork, FrappeWorker))

	def test_a_job_does_the_same_with_and_without_fork(self):
		seen = {}
		for worker_class, arg in ((Worker, 21), (WorkerNoFork, 22)):
			frappe.cache.delete_value(f"{CACHE_KEY}:{arg}")
			job = self.enqueue(f"{MODULE}.record_job", arg=arg)
			worker_pid = self.run_worker(worker_class)
			self.assertEqual(self.status(job), JobStatus.FINISHED)
			self.assertEqual(Job.fetch(job.id, connection=self.connection).return_value(), arg * 2)
			seen[worker_class] = (worker_pid, frappe.cache.get_value(f"{CACHE_KEY}:{arg}"))
			frappe.cache.delete_value(f"{CACHE_KEY}:{arg}")

		(forking_pid, forked), (not_forking_pid, not_forked) = seen[Worker], seen[WorkerNoFork]
		for what in ("site", "user"):
			self.assertEqual(forked[what], not_forked[what])
		self.assertEqual(forked["site"], self.site)
		self.assertEqual(forked["user"], "Administrator")
		self.assertNotEqual(forked["pid"], forking_pid)  # a process of its own ran the job
		self.assertEqual(not_forked["pid"], not_forking_pid)  # the worker ran it

	def test_a_failing_job_is_logged_and_the_worker_goes_on(self):
		failing = self.enqueue(f"{MODULE}.failing_job")
		after = self.enqueue(f"{MODULE}.record_job", arg=23)
		self.addCleanup(frappe.cache.delete_value, f"{CACHE_KEY}:23")
		self.run_worker(WorkerNoFork)

		self.assertEqual(self.status(failing), JobStatus.FAILED)
		self.assertEqual(self.status(after), JobStatus.FINISHED)
		frappe.db.rollback()  # the job committed its Error Log on its own connection
		logs = frappe.get_all("Error Log", filters={"method": f"{MODULE}.failing_job"}, pluck="name")
		self.assertTrue(logs)
		frappe.db.delete("Error Log", {"name": ("in", logs)})
		frappe.db.commit()

	def test_a_job_over_its_time_stops_the_worker_without_fork(self):
		slow = self.enqueue(f"{MODULE}.slow_job", timeout=1, seconds=3)
		waiting = self.enqueue(f"{MODULE}.record_job", arg=24)
		self.run_worker(WorkerNoFork)

		self.assertEqual(self.status(slow), JobStatus.FAILED)
		self.assertEqual(self.status(waiting), JobStatus.QUEUED)  # left to the worker that replaces this one
		frappe.db.rollback()
		frappe.db.delete("Error Log", {"method": f"{MODULE}.slow_job"})
		frappe.db.commit()

	def test_the_worker_without_fork_stops_after_its_number_of_jobs(self):
		jobs = [self.enqueue(f"{MODULE}.record_job", arg=arg) for arg in (25, 26, 27)]
		for arg in (25, 26, 27):
			self.addCleanup(frappe.cache.delete_value, f"{CACHE_KEY}:{arg}")
		with (
			patch.object(background_jobs, "RQ_MAX_JOBS", 2),
			patch.object(background_jobs, "RQ_MAX_JOBS_JITTER", 0),
		):
			self.run_worker(WorkerNoFork)

		self.assertEqual(
			[self.status(job) for job in jobs], [JobStatus.FINISHED, JobStatus.FINISHED, JobStatus.QUEUED]
		)

	def test_a_job_that_read_a_partial_site_config_does_not_break_the_next_ones(self):
		"""neoffice-maintenance#3804 and #3795: a site_config.json read while it was being rewritten gave a configuration
		without db_name; the job failed in frappe.connect(), BEFORE execute_job's `try`, and left frappe.local
		initialised. `frappe.init` without `force` then returned at once for every next job of the worker, of every site,
		which all failed on `db_name missing` until the worker exited about 5,000 jobs later."""
		real_get_site_config = frappe.get_site_config
		reads = []

		def partial_on_the_first_read(*args, **kwargs):
			conf = real_get_site_config(*args, **kwargs)
			reads.append(1)
			if len(reads) == 1:
				conf.pop("db_name", None)
			return conf

		first = self.enqueue(f"{MODULE}.record_job", arg=28)
		second = self.enqueue(f"{MODULE}.record_job", arg=29)
		third = self.enqueue(f"{MODULE}.record_job", arg=30)
		for arg in (28, 29, 30):
			self.addCleanup(frappe.cache.delete_value, f"{CACHE_KEY}:{arg}")
		with patch.object(frappe, "get_site_config", partial_on_the_first_read):
			self.run_worker(WorkerNoFork)

		self.assertEqual(self.status(first), JobStatus.FAILED)
		self.assertEqual(self.status(second), JobStatus.FINISHED)
		self.assertEqual(self.status(third), JobStatus.FINISHED)
		self.assertEqual(frappe.cache.get_value(f"{CACHE_KEY}:29")["site"], self.site)

	def test_a_job_that_failed_before_running_leaves_nothing_to_the_next_job(self):
		"""neoffice-maintenance#3804: a job whose method does not import fails before execute_job's `try`; the next job
		of the worker ran in the SAME frappe.local (on a multi-site bench, on the failed job's site and database: replayed
		on a throwaway bench on 04.12). The failed job marks its frappe.local; the next job must not see the mark."""
		real_get_attr = frappe.get_attr

		def import_fails_after_marking_the_local(method_string):
			if method_string == f"{MODULE}.method_that_does_not_import":
				frappe.local.flags.neoffice_mark_of_the_failed_job = "left by the failed job"
				raise AttributeError(method_string)
			return real_get_attr(method_string)

		failing = self.enqueue(f"{MODULE}.method_that_does_not_import")
		after = self.enqueue(f"{MODULE}.record_local", arg=31)
		self.addCleanup(frappe.cache.delete_value, f"{CACHE_KEY}:31")
		with patch.object(frappe, "get_attr", import_fails_after_marking_the_local):
			self.run_worker(WorkerNoFork)

		self.assertEqual(self.status(failing), JobStatus.FAILED)
		self.assertEqual(self.status(after), JobStatus.FINISHED)
		seen = frappe.cache.get_value(f"{CACHE_KEY}:31")
		self.assertEqual(seen["site"], self.site)
		self.assertIsNone(seen["mark"])


def record_local(arg):
	"""What the job finds in its frappe.local: the site, and the mark a previous failed job may have left (#3804)."""
	frappe.cache.set_value(
		f"{CACHE_KEY}:{arg}",
		{"site": frappe.local.site, "mark": frappe.local.flags.get("neoffice_mark_of_the_failed_job")},
	)
	return arg
