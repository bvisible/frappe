# //// Neoffice — added file (no upstream equivalent).
"""An app's own account does not count as a first person of the site (maintenance#3490)."""

from unittest.mock import patch

import frappe
from frappe.core.doctype.installed_applications.installed_applications import has_non_admin_user
from frappe.tests.utils import FrappeTestCase


class TestServiceUsersAreNoPeople(FrappeTestCase):
	def test_a_site_whose_only_accounts_are_services_has_no_person(self):
		accounts = frappe.get_all("User", filters={"user_type": "System User"}, pluck="name")
		get_hooks = frappe.get_hooks

		def hooks(hook=None, *args, **kwargs):
			return accounts if hook == "service_users" else get_hooks(hook, *args, **kwargs)

		with patch.object(frappe, "get_hooks", hooks):
			self.assertFalse(has_non_admin_user())

	def test_a_person_still_counts(self):
		if not frappe.db.exists("User", "a-person@yopmail.com"):
			frappe.get_doc(
				{
					"doctype": "User",
					"email": "a-person@yopmail.com",
					"first_name": "Person",
					"send_welcome_email": 0,
				}
			).insert(ignore_permissions=True).add_roles("Sales User")
		self.assertTrue(has_non_admin_user())
