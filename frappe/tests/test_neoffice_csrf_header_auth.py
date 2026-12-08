# //// Neoffice — added file (no upstream equivalent). neoffice-maintenance#310: with the CSRF
# //// guard armed, a request that carries a session cookie AND a valid Authorization header of
# //// the same user (the mobile app on Android) passes; everything else is refused as before.
import base64
from unittest.mock import patch

from werkzeug.test import EnvironBuilder
from werkzeug.wrappers import Request

import frappe
from frappe.auth import HTTPRequest, validate_auth
from frappe.core.doctype.user.user import generate_keys
from frappe.tests.utils import FrappeTestCase

OWNER = "test_csrf_header_owner@example.com"
OTHER = "test_csrf_header_other@example.com"
SESSION_TOKEN = "ab" * 28


class TestCSRFWithHeaderCredentials(FrappeTestCase):
	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		cls.keys = {}
		for email in (OWNER, OTHER):
			if not frappe.db.exists("User", email):
				frappe.get_doc(doctype="User", email=email, first_name="CSRF header").insert(
					ignore_permissions=True
				)
			secret = generate_keys(email)["api_secret"]
			cls.keys[email] = (frappe.db.get_value("User", email, "api_key"), secret)

		client = frappe.get_doc(
			doctype="OAuth Client",
			app_name="_Test CSRF header",
			scopes="all openid",
			redirect_uris="http://localhost",
			default_redirect_uri="http://localhost",
			grant_type="Authorization Code",
			response_type="Code",
		).insert(ignore_permissions=True)
		cls.bearer = frappe.generate_hash()
		frappe.get_doc(
			doctype="OAuth Bearer Token",
			access_token=cls.bearer,
			client=client.name,
			user=OWNER,
			scopes="all openid",
			expires_in=3600,
			status="Active",
		).insert(ignore_permissions=True)

	def setUp(self):
		saved = {k: getattr(frappe.local, k, None) for k in ("request", "request_ip", "login_manager")}
		session = frappe.local.session

		def restore():
			for key, value in saved.items():
				setattr(frappe.local, key, value)
			frappe.local.session = session
			frappe.set_user("Administrator")

		self.addCleanup(restore)

	def _post(self, authorization=None, csrf_header=None, enforce=True):
		"""One POST carrying OWNER's session cookie, run through the two gates of app.py."""
		headers = {"Cookie": "sid=cookie-session"}
		if authorization:
			headers["Authorization"] = authorization
		if csrf_header:
			headers["X-Frappe-CSRF-Token"] = csrf_header
		env = EnvironBuilder(method="POST", path="/api/method/ping", headers=headers).get_environ()
		frappe.local.request = Request(env)
		frappe.local.request_ip = "127.0.0.1"
		frappe.local.login_manager = frappe._dict(user=OWNER)
		frappe.local.session = frappe._dict(
			user=OWNER, sid="cookie-session", data=frappe._dict(csrf_token=SESSION_TOKEN)
		)
		frappe.local.form_dict = frappe._dict()
		with patch.dict(frappe.local.conf, {"neoffice_csrf_enforce": enforce, "ignore_csrf": 0}):
			HTTPRequest.validate_csrf_token(None)
			validate_auth()

	def _token(self, email):
		return "token {}:{}".format(*self.keys[email])

	def test_valid_bearer_of_the_session_user_passes(self):
		self._post(f"Bearer {self.bearer}")

	def test_valid_api_key_of_the_session_user_passes(self):
		self._post(self._token(OWNER))

	def test_right_session_token_still_passes(self):
		self._post(csrf_header=SESSION_TOKEN)

	def test_cookie_alone_is_refused(self):
		with self.assertRaises(frappe.CSRFTokenError):
			self._post()

	def test_unknown_bearer_is_refused(self):
		with self.assertRaises(frappe.CSRFTokenError):
			self._post("Bearer not-a-token-of-this-site")

	def test_api_key_of_another_user_is_refused(self):
		with self.assertRaises(frappe.CSRFTokenError):
			self._post(self._token(OTHER))

	def test_basic_header_never_exempts(self):
		# a browser re-sends Basic credentials on its own, like a cookie
		basic = base64.b64encode("{}:{}".format(*self.keys[OWNER]).encode()).decode()
		with self.assertRaises(frappe.CSRFTokenError):
			self._post(f"Basic {basic}")

	def test_nothing_is_refused_while_the_site_is_not_armed(self):
		self._post(enforce=False)
		self._post("Bearer not-a-token-of-this-site", enforce=False)
