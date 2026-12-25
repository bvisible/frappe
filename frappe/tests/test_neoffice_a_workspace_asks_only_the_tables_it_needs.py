# //// Neoffice — added file (no upstream equivalent): upstream counts the rows of every table of the site, at each sign-in and at
# //// the first workspace after a clear-cache, to know whether the document types of a few cards hold a record. MariaDB opens each
# //// table for that: 23 s on a server just started (neoffice-maintenance#3771). A workspace asks the few tables it needs.
from unittest.mock import patch

import frappe
from frappe.auth import LoginManager
from frappe.desk.desktop import Workspace
from frappe.tests.utils import FrappeTestCase

FILLED, EMPTY = "User", "Token Cache"


class TestAWorkspaceAsksOnlyTheTablesItNeeds(FrappeTestCase):
	def setUp(self):
		frappe.set_user("Administrator")
		self.forget()
		self.addCleanup(self.forget)
		self.asked = []

	def forget(self):
		frappe.cache.delete_value(["information_schema:counts", "doctypes_with_a_record"])
		frappe.local.cache = {}

	def listening(self):
		real = frappe.db.sql

		def sql(query, *args, **kwargs):
			self.asked.append(str(query))
			return real(query, *args, **kwargs)

		return patch.object(frappe.db, "sql", side_effect=sql)

	def counting(self):
		"""The queries that count the rows of the tables. Frappe 16 also reads there the columns of one table: no count."""
		asked = [query.lower().replace("`", "") for query in self.asked]
		return [query for query in asked if "information_schema.tables" in query]

	def page(self):
		title = frappe.get_all("Workspace", filters={"public": 1}, pluck="name", limit=1)[0]
		return Workspace({"name": title, "title": title, "public": 1})

	def card(self, *dependencies, onboard=None):
		return frappe._dict(
			label="Card", dependencies=",".join(dependencies), onboard=onboard, type="doctype", name=onboard
		)

	def test_neither_a_workspace_nor_a_sign_in_counts_the_rows_of_the_site(self):
		with self.listening():
			page = self.page()
			page._prepare_item(self.card(FILLED, EMPTY))
			LoginManager.setup_boot_cache(frappe._dict())
		self.assertEqual(self.counting(), [])

	def test_a_card_says_what_it_waits_for(self):
		frappe.db.delete(EMPTY)
		self.assertEqual(self.page()._prepare_item(self.card(FILLED, EMPTY)).incomplete_dependencies, [EMPTY])
		self.assertEqual(self.page()._prepare_item(self.card(FILLED)).incomplete_dependencies, "")
		self.assertTrue(self.page()._prepare_item(self.card(onboard=FILLED))["count"])
		self.assertFalse(self.page()._prepare_item(self.card(onboard=EMPTY))["count"])

	def test_the_first_record_of_a_document_type_is_seen_by_the_next_page(self):
		frappe.db.delete(EMPTY)
		self.assertFalse(self.page()._doctype_contains_a_record(EMPTY))
		frappe.get_doc(doctype=EMPTY, name="neoffice-first-record").db_insert()
		self.assertTrue(self.page()._doctype_contains_a_record(EMPTY))

	def test_a_document_type_known_to_hold_a_record_is_not_asked_again(self):
		self.page()._doctype_contains_a_record(FILLED)
		frappe.local.cache = {}
		page = self.page()
		with self.listening():
			self.assertTrue(page._doctype_contains_a_record(FILLED))
		self.assertEqual(self.asked, [])

	def test_a_single_holds_its_record_and_what_the_site_does_not_have_holds_none(self):
		page = self.page()
		self.assertTrue(page._doctype_contains_a_record("System Settings"))
		self.assertFalse(page._doctype_contains_a_record("A Document Type Of An App Not Installed"))
