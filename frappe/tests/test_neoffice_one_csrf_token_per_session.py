# //// Neoffice — added file (no upstream equivalent). neoffice-maintenance#310: the pages of one new session opened
# //// together carry the same CSRF token. Each drew its own, the session kept the last one, and the other page's calls
# //// were all refused.
import frappe
from frappe.sessions import get_csrf_token
from frappe.tests.utils import FrappeTestCase


class TestOneCSRFTokenPerSession(FrappeTestCase):
	def setUp(self):
		session = frappe.local.session
		self.addCleanup(setattr, frappe.local, "session", session)

	def page_of(self, sid, user="Administrator"):
		"""A page that read the session before any token was kept in it, and asks for one."""
		frappe.local.session = frappe._dict(sid=sid, user=user, data=frappe._dict(user=user))
		return get_csrf_token()

	def test_two_pages_opened_together_carry_the_same_token(self):
		sid = frappe.generate_hash()
		first, second, third = (self.page_of(sid) for _ in range(3))
		self.assertEqual(len(first), 56)
		self.assertEqual((second, third), (first, first))

	def test_every_session_has_a_token_of_its_own(self):
		self.assertNotEqual(self.page_of(frappe.generate_hash()), self.page_of(frappe.generate_hash()))

	def test_visitors_share_none(self):
		self.assertNotEqual(self.page_of("Guest", "Guest"), self.page_of("Guest", "Guest"))

	def test_a_token_already_kept_by_the_session_is_the_one_given(self):
		frappe.local.session = frappe._dict(
			sid=frappe.generate_hash(), user="Administrator", data=frappe._dict(csrf_token="kept")
		)
		self.assertEqual(get_csrf_token(), "kept")
