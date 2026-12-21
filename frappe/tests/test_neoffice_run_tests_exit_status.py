# //// Neoffice — added file (no upstream equivalent)
from unittest.mock import patch

from click.testing import CliRunner

import frappe
from frappe.commands.utils import run_tests
from frappe.tests.utils import FrappeTestCase


class _Result:
	def __init__(self, failures=(), errors=()):
		self.failures = list(failures)
		self.errors = list(errors)


class TestRunTestsExitStatus(FrappeTestCase):
	"""A red run must say so with its exit status, with or without CI set (maintenance#2881)."""

	def _run(self, result):
		context = frappe._dict(sites=["a.test.site"], verbose=False, force=False, profile=False)
		with (
			patch.dict("os.environ", {"CI": ""}),
			patch("frappe.get_conf", return_value=frappe._dict(allow_tests=1)),
			patch("frappe.init"),
			patch("frappe.test_runner.main", return_value=result),
		):
			return CliRunner().invoke(run_tests, [], obj=context)

	def test_a_failed_run_does_not_exit_zero(self):
		self.assertEqual(self._run(_Result(failures=["one"])).exit_code, 1)

	def test_an_error_does_not_exit_zero(self):
		self.assertEqual(self._run(_Result(errors=["one"])).exit_code, 1)

	def test_a_green_run_exits_zero(self):
		self.assertEqual(self._run(_Result()).exit_code, 0)
