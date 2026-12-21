# //// Neoffice — added file (no upstream equivalent).
"""A child row is permitted on a parent named exactly as it is stored (maintenance#3629)."""

import frappe
from frappe.permissions import has_permission
from frappe.tests.utils import FrappeTestCase

USER = "parent-name-probe@yopmail.com"


class TestAChildRowNamesItsParentExactly(FrappeTestCase):
	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		if not frappe.db.exists("User", USER):
			frappe.get_doc(
				{"doctype": "User", "email": USER, "first_name": "Probe", "send_welcome_email": 0}
			).insert(ignore_permissions=True).add_roles("Sales User")
		cls.note = frappe.get_doc(
			{"doctype": "Contact", "first_name": "Neoffice Parent Probe", "email_ids": [{"email_id": "probe@yopmail.com"}]}
		).insert()

	def _row(self, parent):
		return frappe.get_doc(
			{
				"doctype": "Contact Email",
				"parent": parent,
				"parenttype": "Contact",
				"parentfield": "email_ids",
				"email_id": "other@yopmail.com",
			}
		)

	def _allowed(self, parent):
		# 16 has no `raise_exception`: the function answers, it never raises
		return has_permission("Contact Email", "write", doc=self._row(parent), user=USER)

	def test_the_stored_name_is_allowed(self):
		self.assertTrue(self._allowed(self.note.name))

	def test_another_case_or_a_trailing_space_is_refused(self):
		self.assertFalse(self._allowed(self.note.name.upper()))
		self.assertFalse(self._allowed(self.note.name + " "))
