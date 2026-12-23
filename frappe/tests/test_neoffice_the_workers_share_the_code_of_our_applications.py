# //// Neoffice — added file (no upstream equivalent)
"""gunicorn's master loads the code of our applications before its workers are born: the last lines of frappe/app.py."""

import os
import subprocess
import sys
import tempfile
from unittest import TestCase

import frappe


class TestTheWorkersShareTheCodeOfOurApplications(TestCase):
	def loads(self, module):
		"""What importing `frappe.app` prints when the theme's `web_preload` is this text (None: a bench without the theme)."""
		with tempfile.TemporaryDirectory() as folder:
			os.mkdir(os.path.join(folder, "neoffice_theme"))
			open(os.path.join(folder, "neoffice_theme", "__init__.py"), "w").close()
			if module is not None:
				with open(os.path.join(folder, "neoffice_theme", "web_preload.py"), "w") as f:
					f.write(module)
			done = subprocess.run(
				[sys.executable, "-W", "ignore", "-c", "import frappe.app; print('READY')"],
				cwd=frappe.local.sites_path,
				env={**os.environ, "PYTHONPATH": os.pathsep.join([folder, os.environ.get("PYTHONPATH", "")])},
				capture_output=True,
				text=True,
				timeout=120,
			)
		self.assertEqual(done.returncode, 0, done.stderr[-800:])
		return done.stdout.split()

	def test_the_theme_is_asked_once_the_application_is_complete(self):
		said = self.loads(
			"def load_before_the_workers():\n"
			"\timport sys\n"
			"\tapp = sys.modules['frappe.app']\n"
			"\tprint('ASKED', callable(app.application), callable(app.application_with_statics))\n"
		)
		self.assertEqual(said, ["ASKED", "True", "True", "READY"])

	def test_a_bench_without_it_serves_as_before(self):
		self.assertEqual(self.loads(None), ["READY"])
