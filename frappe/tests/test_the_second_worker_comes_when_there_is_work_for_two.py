# //// Neoffice — added file (no upstream equivalent): the second worker of a bench (frappe/utils/worker_on_call.py,
# //// neoffice-maintenance#3599) is a process only while there is work for two, and what it is asked, killed or left with
# //// loses no job.
import contextlib
import os
import signal
import time
import traceback
from unittest.mock import patch

import psutil
from redis.exceptions import ConnectionError
from rq import Queue, Worker
from rq.command import send_stop_job_command
from rq.job import Job, JobStatus

import frappe
import frappe.utils.background_jobs as background_jobs
from frappe.tests.utils import FrappeTestCase
from frappe.utils import worker_on_call
from frappe.utils.background_jobs import WorkerNoFork, execute_job, get_redis_conn
from frappe.utils.worker_on_call import WorkerOnCall

JOBS = "frappe.tests.test_a_worker_without_fork_runs_jobs_as_a_forking_one_does"  # record_job, slow_job…
SEEN = "neoffice_test_worker_without_fork"  # where record_job keeps what it saw
DEADLINE = 60
LEFT_WAITING = 1.5


class TestTheSecondWorkerComesWhenThereIsWorkForTwo(FrappeTestCase):
	def setUp(self):
		self.connection = get_redis_conn()
		self.own, self.shared = self.new_queue("own"), self.new_queue("shared")
		for name, seconds in (("LOOK_EVERY", 0.1), ("LEFT_WAITING", LEFT_WAITING), ("IDLE", 1)):
			self.enterContext(patch.object(worker_on_call, name, seconds))

	def new_queue(self, name) -> Queue:
		name = f"{background_jobs.get_bench_id()}:neoffice-on-call-{name}-{frappe.generate_hash(length=8)}"
		queue = Queue(name, connection=self.connection)
		self.addCleanup(queue.delete, delete_jobs=True)
		return queue

	def enqueue(self, queue, method, timeout=60, **kwargs) -> Job:
		return queue.enqueue_call(
			execute_job,
			timeout=timeout,
			kwargs={
				"site": frappe.local.site,
				"user": "Administrator",
				"method": f"{JOBS}.{method}",
				"event": None,
				"job_name": method,
				"is_async": True,
				"kwargs": kwargs,
			},
		)

	def record(self, queue, arg) -> Job:
		self.addCleanup(frappe.cache.delete_value, f"{SEEN}:{arg}")
		return self.enqueue(queue, "record_job", arg=arg)

	def start(self) -> psutil.Process:
		"""The worker on call in a process of its own, as supervisor starts it, once it listens."""
		pid = os.fork()
		if not pid:
			code = 1
			try:
				frappe.local.db = (
					None  # the test's connection: the socket is shared, closing it here would close it there
				)
				frappe.destroy()
				WorkerOnCall([self.own, self.shared], connection=self.connection).work(
					logging_level="WARNING"
				)
				code = 0
			except BaseException:
				traceback.print_exc()
			finally:
				os._exit(code)
		process = psutil.Process(pid)
		self.addCleanup(self.end, process)
		self.wait_until(lambda: pid in {worker.pid for worker in Worker.all(queue=self.own)})
		return process

	def end(self, process):
		with contextlib.suppress(psutil.NoSuchProcess):
			for one in (*process.children(), process):
				one.kill()
			process.wait()
		for worker in Worker.all(queue=self.own):
			worker.register_death()

	def wait_until(self, condition):
		deadline = time.monotonic() + DEADLINE
		while not condition():
			self.assertLess(time.monotonic(), deadline, "it never happened")
			time.sleep(0.05)

	def wait_for(self, job, status):
		self.wait_until(lambda: self.status(job) == status)

	def status(self, job) -> JobStatus:
		return Job.fetch(job.id, connection=self.connection).get_status()

	def test_a_job_of_its_own_queue_calls_a_worker_that_leaves_once_it_is_done(self):
		on_call = self.start()
		pids = set()
		for arg in (41, 42):
			self.assertEqual(on_call.children(), [])
			self.wait_for(self.record(self.own, arg), JobStatus.FINISHED)
			pids.add(frappe.cache.get_value(f"{SEEN}:{arg}")["pid"])
			self.wait_until(lambda: not on_call.children())
		self.assertEqual(len(pids), 2, "a worker for each job, nothing kept from one to the next")
		self.assertNotIn(on_call.pid, pids)

	def test_jobs_in_a_row_are_for_the_same_worker(self):
		self.start()
		for arg in (43, 44, 45):
			job = self.record(self.own, arg)
		self.wait_for(job, JobStatus.FINISHED)
		self.assertEqual(len({frappe.cache.get_value(f"{SEEN}:{arg}")["pid"] for arg in (43, 44, 45)}), 1)

	def test_a_job_that_the_first_worker_leaves_waiting_calls_one_too(self):
		self.start()
		job = self.record(self.shared, 46)
		self.wait_for(job, JobStatus.FINISHED)
		job.refresh()
		self.assertGreaterEqual((job.started_at - job.enqueued_at).total_seconds(), LEFT_WAITING - 0.2)

	def test_jobs_that_the_first_worker_takes_in_time_call_nobody(self):
		worker = WorkerOnCall([self.own, self.shared], connection=self.connection)
		with patch.object(worker_on_call.time, "monotonic") as clock:
			for now, waiting, called in (
				(0, True, False),
				(1, True, False),
				(1.2, False, False),  # the first worker took it
				(1.9, True, False),
				(3.3, True, False),
				(3.5, True, True),
			):
				clock.return_value = now
				self.shared.empty()
				if waiting:
					self.enqueue(self.shared, "record_job", arg=47)
				self.assertEqual(worker.there_is_work_for_two(), called, f"after {now} s")

	def test_asked_to_stop_it_lets_the_job_end_and_takes_no_other(self):
		on_call = self.start()
		running, waiting = self.enqueue(self.own, "slow_job", seconds=3), self.record(self.own, 48)
		self.wait_for(running, JobStatus.STARTED)
		(called,) = on_call.children()
		on_call.terminate()
		self.assertEqual(on_call.wait(DEADLINE), 0)
		self.assertFalse(called.is_running())
		self.assertEqual(self.status(running), JobStatus.FINISHED)
		self.assertEqual(self.status(waiting), JobStatus.QUEUED)

	def test_asked_to_stop_with_nobody_called_it_stops(self):
		on_call = self.start()
		on_call.terminate()
		self.assertEqual(on_call.wait(5), 0)
		self.assertNotIn(on_call.pid, {worker.pid for worker in Worker.all(queue=self.own)})

	def test_a_job_whose_process_dies_is_said_failed_and_the_next_one_is_done(self):
		on_call = self.start()
		fatal = self.enqueue(self.own, "job_that_kills_its_process", timeout=1500)
		after = self.record(self.own, 49)
		self.wait_for(after, JobStatus.FINISHED)
		self.assertEqual(self.status(fatal), JobStatus.FAILED)
		self.assertTrue(on_call.is_running())

	def test_a_job_stopped_by_hand_is_said_stopped_and_the_next_one_is_done(self):
		"""« Force stop » of the RQ Job list goes to the worker called; the one on call does not listen to it."""
		on_call = self.start()
		slow, after = self.enqueue(self.own, "slow_job", seconds=DEADLINE), self.record(self.own, 52)
		self.wait_for(slow, JobStatus.STARTED)
		send_stop_job_command(self.connection, slow.id)
		self.wait_for(after, JobStatus.FINISHED)
		self.assertEqual(self.status(slow), JobStatus.STOPPED)
		self.assertTrue(on_call.is_running())

	def test_the_worker_called_does_not_outlive_the_one_that_called_it(self):
		on_call = self.start()
		running, waiting = self.enqueue(self.own, "slow_job", seconds=3), self.record(self.own, 50)
		self.wait_for(running, JobStatus.STARTED)
		(called,) = on_call.children()
		on_call.kill()
		on_call.wait()
		self.wait_until(lambda: not called.is_running() or called.status() == psutil.STATUS_ZOMBIE)
		self.assertEqual(self.status(running), JobStatus.FINISHED)
		self.assertEqual(self.status(waiting), JobStatus.QUEUED)  # for the ones supervisor starts

	def test_it_waits_for_a_redis_that_is_away(self):
		answers = iter([ConnectionError("redis restarts")])
		real = WorkerOnCall.there_is_work_for_two

		def away_once(worker):
			for error in answers:
				raise error
			return real(worker)

		with patch.object(WorkerOnCall, "there_is_work_for_two", away_once):
			on_call = self.start()
			self.wait_for(self.record(self.own, 51), JobStatus.FINISHED)
		self.assertTrue(on_call.is_running())

	def test_only_the_second_worker_of_the_bench_is_on_call(self):
		started = []
		with (
			patch.object(Worker, "work", lambda worker, *args, **kwargs: started.append(type(worker))),
			patch.object(background_jobs.frappe, "init_site", contextlib.nullcontext),
			patch.object(background_jobs, "get_redis_conn", return_value=self.connection),
			patch.object(background_jobs, "_start_sentry"),
			patch.object(background_jobs, "set_niceness"),
			patch.object(WorkerNoFork, "settle_jobs_of_dead_workers"),
		):
			background_jobs.start_worker(queue="long,default,short")
			background_jobs.start_worker(queue="short,default")
			background_jobs.start_worker(queue="long")
			background_jobs.start_worker()  # the only one of a developer's bench
			background_jobs.start_worker(queue="long,default,short", burst=True)
		self.assertEqual(started, [WorkerOnCall] + [WorkerNoFork] * 4)
