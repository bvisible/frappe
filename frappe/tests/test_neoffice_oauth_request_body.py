# //// Neoffice — added file (no upstream equivalent): a request signed in by an OAuth bearer token keeps its body
# //// for its handler (`validate_oauth` in frappe/auth.py). Drop it when that change goes.
from unittest.mock import patch

from werkzeug.test import EnvironBuilder
from werkzeug.wrappers import Request

import frappe
from frappe.auth import validate_auth
from frappe.tests.utils import FrappeTestCase

OWNER = "test_oauth_body_owner@example.com"
# The first bytes of a Windows shortcut: not UTF-8, as any PDF, picture or office file.
BINARY = b"L\x00\x00\x00\x01\x14\x02\x00\x00\x00\x00\x00\xc0\x00\x00\x00\xff\xfe"


class TestOAuthRequestBody(FrappeTestCase):
	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		if not frappe.db.exists("User", OWNER):
			frappe.get_doc(doctype="User", email=OWNER, first_name="OAuth body").insert(
				ignore_permissions=True
			)
		client = frappe.get_doc(
			doctype="OAuth Client",
			app_name="_Test OAuth body",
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
		saved = {k: getattr(frappe.local, k, None) for k in ("request", "form_dict", "neoffice_header_user")}

		def restore():
			for key, value in saved.items():
				setattr(frappe.local, key, value)
			frappe.set_user("Administrator")

		self.addCleanup(restore)

	def _sign_in(self, body: bytes, content_type: str, method: str = "PUT") -> Request:
		"""Run the authentication of one request that carries only its bearer token."""
		# the path a Drive chunk has once Suite has mounted it on the v2 method API, before the authentication
		builder = EnvironBuilder(
			method=method,
			path="/api/v2/method/suite.drive.http.routes.upload_chunk",
			data=body,
			content_type=content_type,
			headers={"Authorization": f"Bearer {self.bearer}"},
		)
		request = Request(builder.get_environ())
		frappe.set_user("Guest")
		frappe.local.request = request
		frappe.local.form_dict = frappe._dict()
		with patch.dict(frappe.local.conf, {"ignore_csrf": 0}):
			validate_auth()
		return request

	def test_a_binary_body_signs_in(self):
		self._sign_in(BINARY, "application/octet-stream")
		self.assertEqual(frappe.session.user, OWNER)

	def test_the_body_is_left_to_the_handler(self):
		# a streaming route has no size cap: reading its body here would hold the whole file in memory
		request = self._sign_in(b"plain text", "text/plain")
		self.assertEqual(frappe.session.user, OWNER)
		self.assertNotIn("_cached_data", request.__dict__)
		self.assertEqual(request.stream.read(), b"plain text")

	def test_a_form_body_still_signs_in(self):
		request = self._sign_in(b"a=1&b=2", "application/x-www-form-urlencoded", method="POST")
		self.assertEqual(frappe.session.user, OWNER)
		self.assertEqual(request.form["b"], "2")
