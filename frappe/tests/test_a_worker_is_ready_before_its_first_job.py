# //// Neoffice — added file (no upstream equivalent): what a worker loads before it takes its first job (the hook
# //// `worker_started` and prepare_worker, background_jobs.py): the first message to Nora after a restart waited 16.8 s
# //// and 34.4 s for what the worker's process had not loaded yet (22.12.2026).
import contextlib
import os
import tempfile
import time
import traceback
from unittest.mock import patch

from rq import Worker

import frappe
import frappe.utils.background_jobs as background_jobs
from frappe.tests.utils import FrappeTestCase

MODULE = "frappe.tests.test_a_worker_is_ready_before_its_first_job"
SAID = "NEOFFICE_TEST_WORKER_SAID"  # the file the two processes share: another suite may clear the cache of the site
QUEUE = "neoffice-own-queue"


def record():
	"""What an app calls when its worker starts: here, it writes the site it was called on, and that its database answers."""
	with open(os.environ[SAID], "a") as said:
		said.write(f"{frappe.local.site} {frappe.db.sql('select 1')[0][0]}\n")


def fails():
	raise RuntimeError("the app cannot load (the test)")


def hangs():
	time.sleep(30)


class TestAWorkerIsReadyBeforeItsFirstJob(FrappeTestCase):
	def setUp(self):
		self.site = frappe.local.site
		handle, path = tempfile.mkstemp()
		os.close(handle)
		self.addCleanup(os.unlink, path)
		self.enterContext(patch.dict(os.environ, {SAID: path}))

	def prepare(self, queues, sites=None, seconds=60, **named) -> tuple[list, float]:
		"""prepare_worker in a process of its own, as supervisor starts a worker: it opens and closes its own sites, and
		the test keeps its connection. Returns what `record` wrote, and the seconds it took."""
		started = time.monotonic()
		pid = os.fork()
		if pid == 0:
			code = 1
			try:
				frappe.local.db = None
				frappe.destroy()
				with (
					patch.object(background_jobs.frappe, "get_hooks", return_value=named),
					patch.object(
						background_jobs.frappe.utils, "get_sites", return_value=sites or [self.site]
					),
					patch.object(background_jobs, "PREPARE_SECONDS", seconds),
				):
					background_jobs.prepare_worker(queues)
				code = 0
			except BaseException:
				traceback.print_exc()
			finally:
				os._exit(code)
		_pid, status = os.waitpid(pid, 0)
		self.assertEqual(os.waitstatus_to_exitcode(status), 0, "nothing stops a worker from starting")
		with open(os.environ[SAID]) as said:
			return said.read().splitlines(), time.monotonic() - started

	def test_what_an_app_named_for_the_queue_is_called_on_each_site(self):
		hooks = {QUEUE: [f"{MODULE}.record"], "another": [f"{MODULE}.fails"]}
		self.assertEqual(
			self.prepare([QUEUE], sites=[self.site, self.site], **hooks)[0], [f"{self.site} 1"] * 2
		)

	def test_a_site_or_an_app_that_fails_leaves_the_others_and_the_worker(self):
		hooks = {QUEUE: [f"{MODULE}.record", f"{MODULE}.fails"]}
		said, _took = self.prepare([QUEUE], sites=["no-such-site.local", self.site, self.site], **hooks)
		self.assertEqual(said, [f"{self.site} 1"] * 2)

	def test_an_app_that_hangs_is_stopped_and_the_worker_starts(self):
		hooks = {QUEUE: [f"{MODULE}.record", f"{MODULE}.hangs"]}
		said, took = self.prepare([QUEUE], sites=[self.site, self.site], seconds=2, **hooks)
		self.assertEqual(said, [f"{self.site} 1"], "no other site is prepared after its time")
		self.assertLess(took, 15)

	def test_the_queues_every_app_shares_are_never_prepared(self):
		hooks = {queue: [f"{MODULE}.record"] for queue in ("short", "default", "long")}
		self.assertEqual(self.prepare(["short", "default", "long"], **hooks)[0], [])
		self.assertEqual(self.prepare(None, **hooks)[0], [])

	def test_a_worker_without_fork_is_prepared_before_it_listens_and_a_forking_one_never(self):
		did = []
		with (
			patch.object(Worker, "work", lambda *args, **kwargs: did.append("listens")),
			patch.object(background_jobs, "prepare_worker", lambda queues: did.append(queues)),
			patch.object(background_jobs.frappe, "init_site", contextlib.nullcontext),
			patch.object(background_jobs, "_start_sentry"),
			patch.object(background_jobs, "_freeze_gc", create=True),  # version-16 has none
			patch.object(background_jobs, "set_niceness"),
			patch.object(background_jobs, "get_queue_list", lambda queues, **kwargs: queues),
		):
			for no_fork in (True, False):
				with patch.object(background_jobs, "no_fork_wanted", return_value=no_fork):
					background_jobs.start_worker(queue=QUEUE)
		self.assertEqual(did, [[QUEUE], "listens", "listens"])
