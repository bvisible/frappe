# //// Neoffice — added file (no upstream equivalent): a visitor's call that lacks a mandatory argument is refused, not a
# //// server error (`execute_cmd` in frappe/handler.py, `authorize` in frappe/integrations/oauth2.py).
from unittest.mock import patch

from werkzeug.test import EnvironBuilder
from werkzeug.wrappers import Request

import frappe
from frappe.handler import execute_cmd, missing_arguments
from frappe.integrations import oauth2
from frappe.tests.utils import FrappeTestCase


@frappe.whitelist(allow_guest=True)
def page_of(route, section=None):
	return route


@frappe.whitelist(allow_guest=True)
def with_a_fault_of_ours(route=None):
	return len(None)


PATH = "frappe.tests.test_neoffice_a_visitor_call_without_its_arguments."


class TestAVisitorsCallWithoutItsArguments(FrappeTestCase):
	def setUp(self):
		saved = {k: getattr(frappe.local, k, None) for k in ("request", "form_dict", "response")}

		def restore():
			for key, value in saved.items():
				setattr(frappe.local, key, value)
			frappe.set_user("Administrator")

		self.addCleanup(restore)

	def ask(self, user: str, path: str, **arguments) -> None:
		frappe.set_user(user)
		frappe.local.request = Request(EnvironBuilder(path=path, query_string=arguments).get_environ())
		frappe.local.form_dict = frappe._dict(arguments)
		frappe.local.response = frappe._dict()

	def test_a_visitor_is_told_what_is_missing_and_it_is_no_server_error(self):
		self.ask("Guest", "/api/method/" + PATH + "page_of", section="a")
		with self.assertRaisesRegex(frappe.MandatoryError, "route") as refused:
			execute_cmd(PATH + "page_of")
		self.assertLess(refused.exception.http_status_code, 500)

	def test_a_visitor_who_gives_it_is_answered(self):
		self.ask("Guest", "/api/method/" + PATH + "page_of", route="home", utm_source="x")
		self.assertEqual(execute_cmd(PATH + "page_of"), "home")

	def test_a_signed_in_persons_call_keeps_the_error_that_shows_our_fault(self):
		self.ask("Administrator", "/api/method/" + PATH + "page_of")
		with self.assertRaises(TypeError):
			execute_cmd(PATH + "page_of")

	def test_a_fault_inside_the_method_is_not_hidden(self):
		self.ask("Guest", "/api/method/" + PATH + "with_a_fault_of_ours")
		with self.assertRaises(TypeError):
			execute_cmd(PATH + "with_a_fault_of_ours")

	def test_what_a_method_can_do_without_is_not_missing(self):
		def method(first, second, third=None, *rest, fourth, fifth=1, **others):
			pass

		self.assertEqual(missing_arguments(method, {"first": 1}), ["second", "fourth"])

	def test_the_authorization_page_without_a_redirect_uri_sends_a_visitor_to_sign_in(self):
		path = "/api/method/frappe.integrations.oauth2.authorize"
		self.ask("Guest", path, client_id="x")
		with patch.object(oauth2, "get_oauth_server") as server:
			oauth2.authorize(client_id="x")
		server.assert_not_called()
		self.assertEqual(frappe.local.response["type"], "redirect")
		self.assertTrue(frappe.local.response["location"].startswith("/login?"))
