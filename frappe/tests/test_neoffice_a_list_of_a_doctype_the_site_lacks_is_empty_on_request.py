# //// Neoffice — added file (no upstream equivalent): a list asked with `ignore_ddl` answers empty for a doctype that the site
# //// does not have, on Frappe 16 as on Frappe 15.
"""A reader written for a site that may not have an app says `ignore_ddl=True`, and reads nothing where the app is missing.

On Frappe 16 the list asked first whether the doctype is virtual, by its meta, which raises for a doctype that is not there. The
caller that does not say it still gets the error.
"""

import frappe
from frappe.tests import IntegrationTestCase

MISSING = "A Doctype Of An App Nobody Installed"


class TestAListOfADoctypeTheSiteLacksIsEmptyOnRequest(IntegrationTestCase):
	def test_a_caller_that_says_the_table_may_be_missing_reads_nothing(self):
		before = len(frappe.message_log)
		self.assertEqual(
			frappe.get_all(MISSING, filters={"name": "x"}, fields=["name", "owner"], ignore_ddl=True), []
		)
		self.assertEqual(frappe.get_all(MISSING, pluck="name", ignore_ddl=True), [])
		self.assertEqual(len(frappe.message_log), before)  # nothing is left for the person to read

	def test_any_other_caller_still_gets_the_error(self):
		with self.assertRaises(frappe.DoesNotExistError):
			frappe.get_all(MISSING)

	def test_a_doctype_that_is_there_is_read_as_before(self):
		self.assertTrue(frappe.get_all("Role", filters={"name": "Guest"}, ignore_ddl=True))
