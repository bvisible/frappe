# //// Neoffice — added file (no upstream equivalent): what upstream corrected in 15.131 and 15.132 and not yet in the
# //// release of 16 merged here (16.68.0). The tests are version-15's, on the classes of 16. Each goes with its correction:
# //// see the merge record of NEOFFICE_FORK_MARKERS.md.
import json
from unittest.mock import patch

import frappe
from frappe.auth import CookieManager, LoginManager
from frappe.core.doctype.doctype.test_doctype import new_doctype
from frappe.model import get_permitted_fields
from frappe.sessions import hash_sid
from frappe.templates.includes.likes.likes import get_likeable_doc
from frappe.tests import IntegrationTestCase
from frappe.tests.test_api import FrappeAPITestCase
from frappe.utils import set_request
from frappe.utils.print_format import _download_multi_pdf


class TestWhatUpstreamCorrectedOn15(IntegrationTestCase):
	def test_an_import_of_ones_own_records_is_allowed(self):
		role = f"Own Import {frappe.generate_hash(length=6)}"
		frappe.get_doc(doctype="Role", role_name=role, desk_access=1).insert()
		doctype = new_doctype(
			fields=[{"fieldname": "title", "fieldtype": "Data", "label": "Title"}],
			allow_import=1,
			permissions=[{"role": role, "read": 1, "write": 1, "create": 1, "import": 1, "if_owner": 1}],
		).insert()
		self.addCleanup(doctype.delete, force=True)
		self.addCleanup(frappe.set_user, "Administrator")
		user = frappe.get_doc(
			doctype="User", email=f"{frappe.generate_hash(length=8)}@example.com", first_name="Own Import"
		)
		user.flags.no_welcome_mail = True
		user.insert()
		user.add_roles(role)
		frappe.clear_cache(user=user.name)

		frappe.set_user(user.name)
		self.assertTrue(frappe.has_permission(doctype.name, "import"))
		self.assertFalse(frappe.permissions.get_role_permissions(frappe.get_meta(doctype.name))["if_owner"].get("import"))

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


class TestMarkAsSeen(FrappeAPITestCase):
	def test_marking_a_note_as_seen_keeps_the_session(self):
		note = frappe.get_doc(doctype="Note", title="session note", public=1).insert()
		frappe.db.commit()  # nosemgrep: frappe-semgrep-rules.rules.frappe-manual-commit
		self.addCleanup(frappe.db.commit)
		self.addCleanup(frappe.delete_doc, "Note", note.name, force=True)
		self.addCleanup(frappe.set_user, "Administrator")

		def stored(sid):
			frappe.db.rollback()  # see what the request committed
			# 16 keeps a session as JSON, under the hash of its sid
			data = frappe.db.get_value("Sessions", {"sid": hash_sid(sid)}, "sessiondata", order_by=None)
			data = frappe._dict(frappe.parse_json(data))
			data.pop("last_updated", None)
			data.pop("lang", None)  # added on the first session update
			return data

		user = frappe.db.get_value("User", {"email": "test@example.com"}, "name")
		with patch.object(frappe.local, "request", None, create=True):
			set_request(path="/")
			frappe.local.cookie_manager = CookieManager()
			frappe.local.login_manager = LoginManager()
			frappe.local.login_manager.login_as(user)
			sid = frappe.session.sid
		before = stored(sid)
		self.assertTrue(before.session_expiry)

		path = self.method("frappe.desk.doctype.note.note.mark_as_seen")
		response = self.post(path, {"note": note.name, "sid": sid})

		self.assertEqual(response.status_code, 200)
		self.assertEqual(stored(sid), before)
		self.assertEqual(frappe.get_doc("Note", note.name).seen_by[0].user, user)
