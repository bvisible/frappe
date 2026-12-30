# //// Neoffice — added file (no upstream equivalent). The name a recipient reads is asked of an app, through
# //// the hook `mail_sender_name` (frappe/email/__init__.py, the sender block of `sendmail`).
"""sendmail asks an app the name a mail leaves under, and writes it so that any name makes a valid address."""

from email import message_from_string, policy
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

ROUTE = "neoffice-sender-name@example.com"
NAMING = "frappe.tests.test_neoffice_the_theme_names_the_sender.say_the_name"

asked = []
answer = {"name": None}


def say_the_name(sender, address, doctype=None, name=None):
	asked.append((sender, address, doctype, name))
	return answer["name"]


class TestTheThemeNamesTheSender(FrappeTestCase):
	def setUp(self):
		asked.clear()
		answer["name"] = None
		self.addCleanup(self._forget_the_accounts)
		self._forget_the_accounts()
		frappe.db.set_value("Email Account", {"default_outgoing": 1}, "default_outgoing", 0)
		account = frappe.new_doc("Email Account")
		account.update(
			{
				"name": "Relay",
				"email_account_name": "Relay",
				"email_id": ROUTE,
				"smtp_server": "smtp.example.com",
				"enable_outgoing": 1,
				"default_outgoing": 1,
				"always_use_account_email_id_as_sender": 1,
			}
		)
		account.db_insert()

	def tearDown(self):
		frappe.db.rollback()

	def _forget_the_accounts(self):
		if hasattr(frappe.local, "outgoing_email_account"):
			del frappe.local.outgoing_email_account

	def _from(self, hooks=(NAMING,), **kwargs):
		get_hooks = frappe.get_hooks

		def with_ours(hook=None, *args, **more):
			return list(hooks) if hook == "mail_sender_name" else get_hooks(hook, *args, **more)

		with patch.object(frappe, "get_hooks", with_ours):
			queued = frappe.sendmail(
				recipients=["neoffice-reader@example.com"], subject="Order", message="Thank you.", **kwargs
			)
		self.assertTrue(queued, "the mail was not queued")
		return message_from_string(queued.message, policy=policy.default)["From"].addresses[0]

	def test_the_name_an_app_gives_is_the_one_read(self):
		answer["name"] = "Maison Rochat Sàrl"
		sender = self._from()
		self.assertEqual((sender.display_name, sender.addr_spec), ("Maison Rochat Sàrl", ROUTE))

	def test_the_app_is_told_what_the_caller_asked_and_for_which_document(self):
		self._from(
			sender="Lake Shop <shop@example.com>", reference_doctype="User", reference_name="Administrator"
		)
		self.assertEqual(asked, [("Lake Shop <shop@example.com>", ROUTE, "User", "Administrator")])

	def test_an_app_that_does_not_answer_changes_nothing(self):
		self.assertEqual(self._from().display_name, self._from(hooks=()).display_name)

	def test_a_name_with_a_comma_or_a_bracket_keeps_the_mail_valid(self):
		for name in ("Rochat, Fils et Cie", "Vins Rochat (Suisse) SA", 'Atelier "Le Lac"'):
			with self.subTest(name=name):
				answer["name"] = name
				self.assertEqual(self._from().display_name, name)
