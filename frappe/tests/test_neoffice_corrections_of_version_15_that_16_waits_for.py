# //// Neoffice — added file (no upstream equivalent): what upstream corrected in 15.131 and 15.132 and not yet in the
# //// release of 16 merged here (16.69.1). The tests are version-15's, on the classes of 16. Each goes with its correction:
# //// see the merge record of NEOFFICE_FORK_MARKERS.md.
import json
from unittest.mock import patch

import frappe
from frappe.model import get_permitted_fields
from frappe.templates.includes.likes.likes import get_likeable_doc
from frappe.tests import IntegrationTestCase
from frappe.utils.print_format import _download_multi_pdf


class TestWhatUpstreamCorrectedOn15(IntegrationTestCase):
	def test_the_status_of_a_user_is_read_with_the_select_right_alone(self):
		self.assertIn("enabled", get_permitted_fields("User", permission_type="select"))

	def test_a_like_is_for_a_published_document_that_takes_likes(self):
		for reference in (("User", "Administrator"), ("ToDo", "no-such-todo")):
			with self.subTest(reference), self.assertRaises(frappe.PermissionError):
				get_likeable_doc(*reference)


class TestBulkPrintLanguage(IntegrationTestCase):
	def setUp(self):
		frappe.db.set_value("User", "Administrator", "language", "de")
		frappe.db.set_value("User", "Guest", "language", None)
		self.print_format = frappe.get_doc(
			{
				"doctype": "Print Format",
				"name": "_Test Bulk Print Language",
				"doc_type": "User",
				"standard": "No",
				"default_print_language": "fr",
			}
		).insert(ignore_if_duplicate=True)
		original_lang = frappe.local.lang
		frappe.local.lang = "en"
		self.addCleanup(setattr, frappe.local, "lang", original_lang)

	def bulk_print(self, names, fail_for=(), **kwargs):
		"""Run a bulk print and return the language each document was printed in."""
		printed_in = {}

		def fake_get_print(doctype, name, *args, **print_kwargs):
			printed_in[name] = frappe.local.lang
			if name in fail_for:
				raise ValueError
			return print_kwargs["output"]

		with patch("frappe.get_print", side_effect=fake_get_print):
			with patch("frappe.utils.print_utils.renders_through_generator", return_value=False):
				_download_multi_pdf("User", json.dumps(names), **kwargs)
		return printed_in

	def test_the_languages_of_a_bulk_print(self):
		for names, kwargs, expected in (
			(["Guest"], {"format": self.print_format.name}, {"Guest": "fr"}),
			(["Administrator"], {"format": self.print_format.name}, {"Administrator": "de"}),
			(["Guest"], {"language": "es"}, {"Guest": "es"}),
			(
				["Administrator", "Guest"],
				{"fail_for": ["Administrator"]},
				{"Administrator": "de", "Guest": "en"},
			),
		):
			with self.subTest(kwargs):
				self.assertEqual(self.bulk_print(names, **kwargs), expected)
				self.assertEqual(frappe.local.lang, "en")
