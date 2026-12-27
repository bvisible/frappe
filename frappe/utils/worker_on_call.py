# //// Neoffice — added file (no upstream equivalent, neoffice-maintenance#3599): the second worker of a bench is a process
# //// only while there is work for two. bench starts two workers for the queues every app shares, `short,default` and
# //// `long,default,short`. Without a process per job (WorkerNoFork) each keeps all that its jobs import, 440 to 480 MB on a
# //// server of 4 GB, and there both were busy 2 % of the time (27.12.2026). Upstream forks a process per job: that gives
# //// the memory back and costs 0.7 s of CPU for every job. Here the one on call holds under 100 MB, and a call costs 0.2 to
# //// 0.4 s of CPU, about once a minute. To keep as long as WorkerNoFork.
"""The second worker of a bench, on call."""

import os
import random
import signal
import sys
import time
import traceback
from typing import TYPE_CHECKING, NoReturn

from redis.exceptions import ConnectionError
from rq.worker import StopRequested, WorkerStatus

from frappe.utils.background_jobs import WorkerNoFork

if TYPE_CHECKING:
	from rq import Queue
	from rq.job import Job

# As bench's supervisor.conf starts it: its own queue, then those of the first worker.
SECOND_WORKER = ["long", "default", "short"]
LOOK_EVERY = 1  # second
LEFT_WAITING = 2  # seconds the first worker may leave jobs in its queues before a second one helps
IDLE = 5  # seconds without a job after which the worker called leaves


def worker_for(queues: list[str] | None, burst: bool = False) -> type[WorkerNoFork]:
	"""The class of worker for `bench worker --queue <queues>`."""
	return WorkerOnCall if queues == SECOND_WORKER and not burst else WorkerNoFork


class WorkerOnCall(WorkerNoFork):
	"""Watches its queues and never takes a job. When the first of them holds one, or when jobs are left waiting in the
	others, it calls a worker: a child that serves all of them and leaves, with all it loaded, once it has nothing to do.
	Nothing is loaded here and no thread runs: the child starts as `bench worker` does."""

	_waiting_since: float | None = None
	_told_to_stop = False

	def work(self, *args, **kwargs):
		self._as_started = args, kwargs.copy()
		return super().work(*args, **kwargs)

	def subscribe(self):
		"""The orders to stop a job go to the worker that runs it. Listening to them takes a thread."""

	def dequeue_job_and_maintain_ttl(self, *args, **kwargs) -> None:
		"""Never a job. With nobody called, a request to stop ends this wait by itself (RQ raises StopRequested)."""
		self.set_state(WorkerStatus.IDLE)
		while self.horse_pid or not self._stop_requested:
			try:
				self.look()
			except ConnectionError as e:  # redis restarts: RQ's own loop waits for it too
				self.log.error("Worker %s: could not connect to Redis: %s", self.key, e)
			time.sleep(LOOK_EVERY)

	def look(self):
		if self.horse_pid:
			self.look_after_the_worker_called()
		elif self.there_is_work_for_two():
			self.call_a_worker()
		elif self.should_run_maintenance_tasks:
			self.run_maintenance_tasks()
		self.heartbeat()

	def there_is_work_for_two(self) -> bool:
		own, *shared = self.queues
		if own.count:
			return True
		if not any(queue.count for queue in shared):
			self._waiting_since = None
			return False
		if self._waiting_since is None:
			self._waiting_since = time.monotonic()
		return time.monotonic() - self._waiting_since >= LEFT_WAITING

	def call_a_worker(self):
		# Before the call: from here on a request to stop waits for whoever is called (see RQ's `_shutdown`).
		self.set_state(WorkerStatus.BUSY)
		self._waiting_since = None
		me = os.getpid()
		self._horse_pid = os.fork()
		if not self._horse_pid:
			self.be_the_worker_called(me)

	def look_after_the_worker_called(self):
		if self._stop_requested and not self._told_to_stop:
			self._told_to_stop = True  # once: a second signal would cut its job
			os.kill(self.horse_pid, signal.SIGTERM)
		left, status = os.waitpid(self.horse_pid, os.WNOHANG)
		if not left:
			return
		self._horse_pid = 0
		if status:  # killed, or ended by a job that nothing interrupts
			self.settle_jobs_of_dead_workers()
		self.set_state(WorkerStatus.IDLE)

	def kill_horse(self, sig=signal.SIGKILL):
		"""A second request to stop. The worker called shares this process's group, which RQ would kill."""
		os.kill(self.horse_pid, sig)

	def be_the_worker_called(self, by: int) -> NoReturn:
		code = 1
		try:
			for signum in (signal.SIGINT, signal.SIGTERM):
				signal.signal(signum, signal.SIG_DFL)  # until the worker sets its own
			random.seed()
			worker = WorkerCalled(self.queues, connection=self.connection)
			worker.called_by = by
			worker.last_cleaned_at = self.last_cleaned_at  # the one on call cleans the registries
			args, kwargs = self._as_started
			worker.work(*args, **kwargs, max_idle_time=IDLE)
			code = 0
		except Exception:
			traceback.print_exc()
		finally:
			try:
				sys.stdout.flush()
				sys.stderr.flush()
			finally:
				os._exit(code)  # never back into the loop of the worker on call


class WorkerCalled(WorkerNoFork):
	"""Leaves after its job when the worker that called it is gone: supervisor starts another, which calls its own."""

	called_by = 0

	def execute_job(self, job: "Job", queue: "Queue"):
		super().execute_job(job, queue)
		if os.getppid() != self.called_by:
			raise StopRequested
