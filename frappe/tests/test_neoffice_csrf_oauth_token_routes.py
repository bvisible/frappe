# //// Neoffice — added file (no upstream equivalent). neoffice-maintenance#310: with the CSRF guard on, the
# //// mobile app renews and revokes its token while its cookie jar adds the web page's session cookie. The two
# //// routes are proven by their body, never by that cookie; every other route stays guarded.
from unittest.mock import patch

from werkzeug.test import EnvironBuilder
from werkzeug.wrappers import Request

import frappe
from frappe.auth import HTTPRequest, validate_auth
from frappe.integrations import oauth2
from frappe.tests.utils import FrappeTestCase

GET_TOKEN = "frappe.integrations.oauth2.get_token"
REVOKE_TOKEN = "frappe.integrations.oauth2.revoke_token"
OWNER = "test_csrf_token_owner@example.com"
COOKIE_USER = "test_csrf_token_cookie@example.com"
PREFIXES = ("/api/method/", "/api/v1/method/", "/api/v2/method/")


class TestCSRFOfTheOAuthTokenRoutes(FrappeTestCase):
	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		for email in (OWNER, COOKIE_USER):
			if not frappe.db.exists("User", email):
				frappe.get_doc(doctype="User", email=email, first_name="CSRF token route").insert(
					ignore_permissions=True
				)
		cls.client = frappe.get_doc(
			doctype="OAuth Client",
			app_name="_Test CSRF token routes",
			scopes="all openid",
			redirect_uris="http://localhost",
			default_redirect_uri="http://localhost",
			grant_type="Authorization Code",
			response_type="Code",
		).insert(ignore_permissions=True)

	def setUp(self):
		saved = {
			key: getattr(frappe.local, key, None)
			for key in ("request", "request_ip", "login_manager", "form_dict", "response", "oauth_server")
		}
		session = frappe.local.session

		def restore():
			for key, value in saved.items():
				setattr(frappe.local, key, value)
			frappe.local.session = session
			frappe.set_user("Administrator")

		self.addCleanup(restore)
		# the validator commits by itself: this test keeps nothing
		commit = patch.object(frappe.local.db, "commit")
		commit.start()
		self.addCleanup(commit.stop)
		frappe.local.oauth_server = None

	def pass_the_gates(self, path, form=None, method="POST"):
		"""A request carrying COOKIE_USER's session cookie and no CSRF token, run through the two gates of app.py."""
		environ = EnvironBuilder(
			method=method, path=path, data=form or {}, headers={"Cookie": "sid=cookie-session"}
		).get_environ()
		frappe.local.request = Request(environ)
		frappe.local.request_ip = "127.0.0.1"
		frappe.local.login_manager = frappe._dict(user=COOKIE_USER)
		frappe.local.session = frappe._dict(
			user=COOKIE_USER, sid="cookie-session", data=frappe._dict(csrf_token="ab" * 28)
		)
		frappe.local.form_dict = frappe._dict(form or {})
		frappe.local.response = frappe._dict(docs=[])
		with patch.dict(frappe.local.conf, {"ignore_csrf": 0}):
			# 16 asks the request object about allowed referrers: an instance, made without its __init__
			HTTPRequest.validate_csrf_token(HTTPRequest.__new__(HTTPRequest))
			validate_auth()

	def bearer_token(self):
		token = frappe.get_doc(
			doctype="OAuth Bearer Token",
			access_token=frappe.generate_hash(),
			refresh_token=frappe.generate_hash(),
			client=self.client.name,
			user=OWNER,
			scopes="all openid",
			expires_in=3600,
			status="Active",
		).insert(ignore_permissions=True)
		return token

	def test_the_two_token_routes_pass_beside_a_session_cookie(self):
		for method in (GET_TOKEN, REVOKE_TOKEN):
			for path in [prefix + method for prefix in PREFIXES] + [f"/api/method/{method}/"]:
				with self.subTest(path=path):
					self.pass_the_gates(path)
			with self.subTest(cmd=method):
				self.pass_the_gates("/", {"cmd": method})

	def test_every_other_route_stays_guarded(self):
		refused = [
			(prefix + f"frappe.integrations.oauth2.{name}", {})
			for prefix in PREFIXES
			for name in ("approve", "authorize", "openid_profile")
		]
		refused += [
			("/api/method/frappe.client.insert", {}),
			("/api/resource/ToDo", {}),
			# the name of a token route anywhere but as the method that runs
			(f"/api/method/{GET_TOKEN}.more", {}),
			(f"/api/method/frappe.client.insert/{GET_TOKEN}", {}),
			(f"/api/v2/method/{GET_TOKEN}/insert", {}),
			(f"/api/resource/{GET_TOKEN}", {}),
			(f"/{GET_TOKEN}", {}),
			# a `cmd` runs instead of the path's method
			(f"/api/method/{GET_TOKEN}", {"cmd": "frappe.client.insert"}),
			(f"/api/v2/method/{REVOKE_TOKEN}", {"cmd": "frappe.client.insert"}),
			("/", {"cmd": "frappe.integrations.oauth2.approve"}),
		]
		for path, form in refused:
			with self.subTest(path=path, form=form), self.assertRaises(frappe.CSRFTokenError):
				self.pass_the_gates(path, form)

	def test_a_renewal_gives_a_token_to_the_owner_of_the_refresh_token_not_to_the_cookie(self):
		old = self.bearer_token()
		form = {
			"grant_type": "refresh_token",
			"refresh_token": old.refresh_token,
			"client_id": self.client.client_id,
		}
		self.pass_the_gates(f"/api/method/{GET_TOKEN}", form)
		oauth2.get_token()
		answer = frappe.local.response
		self.assertTrue(answer.get("access_token"), answer)
		self.assertEqual(
			frappe.db.get_value("OAuth Bearer Token", {"access_token": answer["access_token"]}, "user"), OWNER
		)

	def test_the_cookie_alone_renews_nothing(self):
		before = frappe.db.count("OAuth Bearer Token")
		for grant in (
			{"grant_type": "authorization_code", "code": "not-a-code-of-this-site"},
			{"grant_type": "client_credentials"},
			{"grant_type": "password", "username": COOKIE_USER, "password": "x"},
			{},
		):
			with self.subTest(grant=grant):
				self.pass_the_gates(f"/api/method/{GET_TOKEN}", {**grant, "client_id": self.client.client_id})
				oauth2.get_token()
				self.assertFalse(frappe.local.response.get("access_token"))
		# upstream's validator loads the token by its name: an unknown or a revoked one is « not found »
		unknown = {"grant_type": "refresh_token", "refresh_token": "not-a-token-of-this-site"}
		self.pass_the_gates(f"/api/method/{GET_TOKEN}", {**unknown, "client_id": self.client.client_id})
		with self.assertRaises(frappe.DoesNotExistError):
			oauth2.get_token()
		self.assertFalse(frappe.local.response.get("access_token"))
		self.assertEqual(frappe.db.count("OAuth Bearer Token"), before)

	def test_a_revocation_ends_the_named_token_only(self):
		named, other = self.bearer_token(), self.bearer_token()
		self.pass_the_gates(
			f"/api/method/{REVOKE_TOKEN}",
			{
				"token": named.refresh_token,
				"token_type_hint": "refresh_token",
				"client_id": self.client.client_id,
			},
		)
		oauth2.revoke_token()
		self.assertEqual(frappe.db.get_value("OAuth Bearer Token", named.name, "status"), "Revoked")
		self.assertEqual(frappe.db.get_value("OAuth Bearer Token", other.name, "status"), "Active")
