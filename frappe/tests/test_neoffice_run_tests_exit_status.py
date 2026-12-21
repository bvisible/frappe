# //// Neoffice — added file (no upstream equivalent)
import unittest
from unittest.mock import patch

import frappe
from frappe.commands import testing
from frappe.tests.utils import FrappeTestCase


class _Runner:
	"""A runner whose only suite ends as it is told."""

	def __init__(self, green):
		self.green = green

	def __call__(self, *args, **kwargs):
		return self

	def iterRun(self):
		return [("frappe", "unit", unittest.TestSuite())]

	def run(self, suite):
		return frappe._dict(wasSuccessful=lambda: self.green)


class TestRunTestsExitStatus(FrappeTestCase):
	"""A red run must say so with its exit status, with or without CI set (maintenance#2881). Frappe 16 does it by itself
	(`main` leaves by sys.exit(1)): kept here so that an upstream change of that is seen at the next merge."""

	def _exit_status(self, green):
		with (
			patch.dict("os.environ", {"CI": ""}),
			patch("frappe.testing.environment._cleanup_after_tests"),
			patch("frappe.tests.utils.generators._clear_test_log"),
			patch("frappe.testing.TestRunner", _Runner(green)),
			patch("frappe.testing.discover_module_tests"),
			patch("frappe.testing.environment._initialize_test_environment"),
			patch.object(testing, "_setup_xml_output", return_value=None),
		):
			try:
				testing.main(site=frappe.local.site, app="frappe", module="any", skip_before_tests=True)
			except SystemExit as stopped:
				return stopped.code
		return 0

	def test_a_red_run_does_not_exit_zero(self):
		self.assertEqual(self._exit_status(green=False), 1)

	def test_a_green_run_exits_zero(self):
		self.assertEqual(self._exit_status(green=True), 0)
