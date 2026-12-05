# //// Neoffice — added file (no upstream equivalent): frappe.logger() keeps at most one file open per bench log,
# //// whatever the number of sites a process serves (neoffice-maintenance#3833).
import os
import shutil
import tempfile

import frappe
import frappe.utils.logger as logger_module
from frappe.tests.utils import FrappeTestCase
from frappe.utils.logger import get_logger

SITES = 40


class TestAWorkerKeepsFewLogFilesOpen(FrappeTestCase):
	def setUp(self):
		# a bench of its own: <bench>/logs and <bench>/sites/<site>/logs, the process working in <bench>/sites
		self.bench = tempfile.mkdtemp(prefix="neoffice-logger-")
		self.addCleanup(shutil.rmtree, self.bench, ignore_errors=True)
		os.makedirs(os.path.join(self.bench, "logs"))
		self.sites = [f"site-{i}.local" for i in range(SITES)]
		for site in self.sites:
			os.makedirs(os.path.join(self.bench, "sites", site, "logs"))
		self.module = f"neoffice_fd_probe_{frappe.generate_hash(length=6)}"
		self.addCleanup(os.chdir, os.getcwd())
		os.chdir(os.path.join(self.bench, "sites"))
		real_site = frappe.local.site
		self.addCleanup(setattr, frappe.local, "site", real_site)
		self.addCleanup(self.forget_loggers)

	def forget_loggers(self):
		for name in [name for name in frappe.loggers if name.startswith(f"{self.module}-")]:
			logger = frappe.loggers.pop(name)
			for handler in list(logger.handlers):
				handler.close()
				logger.removeHandler(handler)
		cache = getattr(logger_module, "_file_handlers", {})
		for key in [key for key in cache if str(key[0]).startswith(self.bench)]:
			cache.pop(key).close()

	def open_files_in_the_bench(self):
		opened = []
		for fd in os.listdir("/proc/self/fd"):
			try:
				target = os.readlink(f"/proc/self/fd/{fd}")
			except OSError:
				continue
			if target.startswith(self.bench):
				opened.append(target)
		return opened

	def log_on_every_site(self, text):
		for site in self.sites:
			frappe.local.site = site
			get_logger(self.module).error(f"{text} {site}")

	def test_one_bench_log_file_open_whatever_the_number_of_sites(self):
		"""A worker that served 150 sites kept a file open per site and per log, in logs/ and in each site's logs/:
		326 descriptors after 9 minutes, past the limit of 1,024 on a multi-site bench (Errno 24, failed jobs)."""
		self.log_on_every_site("first")
		self.log_on_every_site("second")

		self.assertLessEqual(len(self.open_files_in_the_bench()), 2, self.open_files_in_the_bench())
		with open(os.path.join(self.bench, "logs", f"{self.module}.log")) as f:
			bench_log = f.read()
		for site in self.sites:
			self.assertEqual(bench_log.count(f"first {site}\n"), 1)
			self.assertEqual(bench_log.count(f"second {site}\n"), 1)
			with open(os.path.join(self.bench, "sites", site, "logs", f"{self.module}.log")) as f:
				site_log = f.read()
			self.assertIn(f"first {site}", site_log)
			self.assertIn(f"second {site}", site_log)
			self.assertNotIn("site-", site_log.replace(site, ""))  # nothing of another site

	def test_a_logger_built_again_writes_each_line_once(self):
		"""frappe.loggers is emptied by set_log_level; the logger built again got one more handler on the same file,
		and every line was written twice (and one more file opened)."""
		frappe.local.site = self.sites[0]
		get_logger(self.module).error("before")
		frappe.loggers.pop(f"{self.module}-{self.sites[0]}")
		get_logger(self.module).error("after")

		with open(os.path.join(self.bench, "logs", f"{self.module}.log")) as f:
			self.assertEqual(f.read().count("after"), 1)
		with open(os.path.join(self.bench, "sites", self.sites[0], "logs", f"{self.module}.log")) as f:
			self.assertEqual(f.read().count("after"), 1)
