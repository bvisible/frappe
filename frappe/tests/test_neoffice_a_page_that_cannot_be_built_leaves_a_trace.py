# //// Neoffice — added file (no upstream equivalent): a page the server fails to build is written in the error log.
# //// Upstream answers its error page and writes nothing, and that page hides the cause where `allow_error_traceback` is
# //// off: a 500 seen once on the desk (29.12.2026) could not be explained.
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import set_request
from frappe.website import serve


class TestNeofficeAPageThatCannotBeBuiltLeavesATrace(FrappeTestCase):
	def setUp(self):
		self.addCleanup(frappe.set_user, frappe.session.user)
		self.addCleanup(lambda: hasattr(frappe.local, "request") and delattr(frappe.local, "request"))
		frappe.set_user("Guest")
		set_request(method="GET", path="/login")

	def _answer(self, failure):
		"""The page fails with `failure` while it is drawn: its answer, and what was sent to the error log."""
		kept = []

		def keep(title=None, message=None, *args, defer_insert=False, **kwargs):
			kept.append((title, defer_insert, frappe.get_traceback()))

		resolver = patch.object(serve.PathResolver, "resolve", side_effect=failure)
		with resolver, patch("frappe.utils.error.log_error", keep):
			response = serve.get_response("/login")
		return response, kept

	def test_a_failure_is_answered_by_the_error_page_and_written(self):
		response, kept = self._answer(KeyError("zz-the-cause"))
		self.assertEqual(response.status_code, 500)
		self.assertEqual(len(kept), 1)
		title, deferred, traceback = kept[0]
		self.assertIn("zz-the-cause", title)
		self.assertIn("KeyError", traceback)
		# the transaction of a GET is rolled back: written at once, the line would go with it
		self.assertTrue(deferred)

	def test_a_refusal_is_not_an_error(self):
		for failure, status in (
			(frappe.PermissionError("no"), 403),
			(frappe.PageDoesNotExistError("nothing"), 404),
			(frappe.ValidationError("a value is missing"), 417),
		):
			with self.subTest(failure=type(failure).__name__):
				response, kept = self._answer(failure)
				self.assertEqual((response.status_code, kept), (status, []))
