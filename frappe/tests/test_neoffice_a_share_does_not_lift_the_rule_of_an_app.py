# //// Neoffice — added file (no upstream equivalent): a share opens what an owner rule or a user permission closes, never
# //// what an app's permission_query_conditions hook hides, as on Frappe 15.
"""What a list gives of a document shared with everyone, where an app hides it by its permission_query_conditions hook.

Frappe 15 adds the shared documents to a list only where an owner rule or a user permission narrowed it. Frappe 16 adds them
wherever any condition applies, an app's hook included: an account without the app's role then lists the name of a document
that opening refuses it. Played on Note, which every desk account may read, and on Role Profile, which this one may not, with a
hook given for the test.
"""

from unittest.mock import patch

import frappe
import frappe.share
from frappe.permissions import add_user_permission, clear_user_permissions_for_doctype
from frappe.query_builder.utils import render_criterion
from frappe.tests import IntegrationTestCase

READER = "neoffice-share-reader@example.com"
HIDE_ALL = "frappe.tests.test_neoffice_a_share_does_not_lift_the_rule_of_an_app.hides_every_note"
HIDE_NONE = "frappe.tests.test_neoffice_a_share_does_not_lift_the_rule_of_an_app.hides_no_note"


def hides_every_note(user=None, doctype=None):
	return "1 = 0"


def hides_no_note(user=None, doctype=None):
	return ""


class TestAShareDoesNotLiftTheRuleOfAnApp(IntegrationTestCase):
	def setUp(self):
		frappe.set_user("Administrator")
		self.addCleanup(frappe.set_user, "Administrator")
		if not frappe.db.exists("User", READER):
			user = frappe.get_doc(
				{"doctype": "User", "email": READER, "first_name": "Reader", "send_welcome_email": 0}
			)
			user.append("roles", {"role": "Desk User"})
			user.insert(ignore_permissions=True)
		clear_user_permissions_for_doctype("Note", READER)
		self.note = self.new_note("shared with everyone")
		self.other = self.new_note("shared with nobody")
		frappe.share.add_docshare("Note", self.note, everyone=1, read=1)

	def new_note(self, title):
		title = f"{title} {frappe.generate_hash(length=8)}"
		return frappe.get_doc({"doctype": "Note", "title": title, "public": 1}).insert().name

	def listed(self, hook, doctype="Note", names=None):
		"""The names, of the two notes or of `names`, the reader's list gives, the doctype being under `hook` and no other."""
		real = frappe.get_hooks

		def hooks(*args, **kwargs):
			got = real(*args, **kwargs)
			if (args[0] if args else kwargs.get("hook")) == "permission_query_conditions":
				got = {**(got or {}), doctype: [hook]}
			return got

		frappe.set_user(READER)
		try:
			with patch("frappe.get_hooks", side_effect=hooks):
				names = names or [self.note, self.other]
				return set(frappe.get_list(doctype, filters={"name": ["in", names]}, pluck="name"))
		finally:
			frappe.set_user("Administrator")

	def test_a_document_an_app_hides_stays_hidden_shared_or_not(self):
		self.assertEqual(self.listed(HIDE_ALL), set())

	def test_an_account_whose_roles_read_nothing_of_the_doctype_gets_no_more(self):
		"""Such an account lists what is shared with it alone: the app's rule holds there too."""
		profile = frappe.get_doc(
			{"doctype": "Role Profile", "role_profile": f"Shared {frappe.generate_hash(length=8)}"}
		).insert()
		frappe.share.add_docshare("Role Profile", profile.name, everyone=1, read=1)
		self.assertEqual(self.listed(HIDE_NONE, "Role Profile", [profile.name]), {profile.name})
		self.assertEqual(self.listed(HIDE_ALL, "Role Profile", [profile.name]), set())

	def test_without_a_rule_both_are_listed(self):
		self.assertEqual(self.listed(HIDE_NONE), {self.note, self.other})

	def test_a_share_still_opens_what_a_user_permission_closes(self):
		elsewhere = self.new_note("the only one permitted")
		add_user_permission("Note", elsewhere, READER, ignore_permissions=True)
		self.addCleanup(clear_user_permissions_for_doctype, "Note", READER)
		self.assertEqual(self.listed(HIDE_NONE), {self.note})

	def test_the_list_of_the_cards_answers_an_account_without_any_report(self):
		"""`report_name IN ()` is refused by MariaDB: the list failed whole."""
		from frappe.desk.doctype.number_card import number_card

		with (
			patch.object(number_card.DeskViews, "get_allowed_report_names", return_value=set()),
			patch.object(number_card, "get_doctypes_with_read", return_value=[]),
			patch.object(number_card, "get_modules_from_all_apps_for_user", return_value=[]),
		):
			# a query term since 16.68 (upstream): read here as the lists write it
			where = render_criterion(number_card.get_permission_query_conditions(READER))
		self.assertNotIn("()", where.replace(" ", ""))
		self.assertEqual(frappe.db.sql(f"select name from `tabNumber Card` where {where} and name = 'x'"), ())
