# //// Neoffice — added file (no upstream equivalent): the reset link and the code of the two-factor authentication
"""The link of a forgotten password does not sign a person in without the code of the two-factor authentication.

Frappe 15 signed the person in as soon as the new password was written, and an expired password gave that link before the
code was asked for: whoever reads the mailbox, or knows the old password, got in without the second factor. Frappe 16
corrected both (upstream eba8e9f38a) and did not carry it to 15.
"""

from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import frappe
from frappe.tests.test_api import FrappeAPITestCase
from frappe.utils import add_days, today
from frappe.utils.password import check_password, update_password

PERSON = "reset-link-and-code@example.com"
OLD, NEW, NEWER = "Old-Harbour-4127", "New-Harbour-4227", "Newer-Harbour-4327"
UPDATE = "/api/method/frappe.core.doctype.user.user.update_password"
SETTINGS = (
	"enable_two_factor_auth",
	"two_factor_method",
	"force_user_to_reset_password",
	"bypass_2fa_for_retricted_ip_users",
)


class TestResetLinkAndTwoFactor(FrappeAPITestCase):
	def setUp(self):
		super().setUp()
		frappe.set_user("Administrator")
		self.before = {field: frappe.db.get_single_value("System Settings", field) for field in SETTINGS}
		self.role_before = frappe.db.get_value("Role", "All", "two_factor_auth")
		self.addCleanup(self.put_back)
		frappe.delete_doc_if_exists("User", PERSON, force=True)
		self.person = frappe.get_doc(
			doctype="User", email=PERSON, first_name="Reset Link", send_welcome_email=0
		).insert()
		update_password(PERSON, OLD)
		self.settings(enable_two_factor_auth=0, force_user_to_reset_password=0)

	def put_back(self):
		frappe.db.rollback()
		frappe.set_user("Administrator")
		frappe.delete_doc_if_exists("User", PERSON, force=True)
		self.settings(self.role_before, **self.before)

	def settings(self, role=1, **values):
		"""Written for the request, which runs in a thread of its own, with its own connection."""
		frappe.db.set_single_value("System Settings", values)
		frappe.db.set_value("Role", "All", "two_factor_auth", role)
		frappe.clear_cache()
		frappe.db.commit()  # nosemgrep

	def link_key(self):
		self.person.reload()
		link = self.person._reset_password()
		frappe.db.commit()  # nosemgrep
		return parse_qs(urlparse(link).query)["key"][0]

	def call(self, path, **data):
		self.TEST_CLIENT.delete_cookie("sid")
		# the first code of the OTP app is explained by a mail: a test site has no server to send it
		with patch.object(frappe, "sendmail"):
			response = self.post(path, data)
		frappe.db.rollback()  # reads what the request wrote
		return response

	def sessions(self):
		return frappe.db.count("Sessions", {"user": PERSON})

	def test_with_a_second_factor_the_link_opens_no_session(self):
		self.settings(enable_two_factor_auth=1, two_factor_method="OTP App")
		key = self.link_key()

		response = self.call(UPDATE, new_password=NEW, key=key)

		self.assertEqual(response.json["message"], "/login")
		self.assertEqual(self.sessions(), 0)
		self.assertEqual(check_password(PERSON, NEW), PERSON, "the new password is written all the same")

		# the link is used up, though nobody was signed in
		again = self.call(UPDATE, new_password=NEWER, key=key)
		self.assertEqual(again.status_code, 410)
		self.assertRaises(frappe.AuthenticationError, check_password, PERSON, NEWER)

	def test_without_a_second_factor_the_link_signs_in_as_before(self):
		key = self.link_key()

		response = self.call(UPDATE, new_password=NEW, key=key)

		self.assertEqual(response.status_code, 200)
		self.assertNotEqual(response.json["message"], "/login")
		self.assertEqual(self.sessions(), 1)

		again = self.call(UPDATE, new_password=NEWER, key=key)
		self.assertEqual(again.status_code, 410)
		self.assertRaises(frappe.AuthenticationError, check_password, PERSON, NEWER)

	def test_an_expired_password_gives_no_link_before_the_code(self):
		frappe.db.set_value("User", PERSON, "last_password_reset_date", add_days(today(), -30))
		self.settings(enable_two_factor_auth=1, two_factor_method="OTP App", force_user_to_reset_password=10)

		answer = self.call("/api/method/login", usr=PERSON, pwd=OLD).json

		self.assertNotIn("redirect_to", answer)
		self.assertNotEqual(answer.get("message"), "Password Reset")
		self.assertTrue(answer.get("verification"), "the code is asked for first")
		self.assertFalse(frappe.db.get_value("User", PERSON, "reset_password_key"))
		self.assertEqual(self.sessions(), 0)
