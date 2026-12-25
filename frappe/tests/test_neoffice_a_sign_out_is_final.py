# //// Neoffice — added file (no upstream equivalent). A request that ends after its session was closed does not bring the
# //// session back (frappe/sessions.py, Session.update; neoffice-maintenance#3902).
"""A sign-out holds, whatever the requests of the same session that were still running when it came."""

import frappe
from frappe import sessions
from frappe.auth import CookieManager, LoginManager
from frappe.sessions import Session, delete_session
from frappe.tests.utils import FrappeTestCase
from frappe.utils import set_request

PERSON = "a-sign-out-is-final@yopmail.com"
KEPT = ("request", "cookie_manager", "login_manager", "session", "session_obj", "request_ip")


class TestASignOutIsFinal(FrappeTestCase):
	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		if not frappe.db.exists("User", PERSON):
			frappe.get_doc(
				doctype="User",
				email=PERSON,
				first_name="Final",
				user_type="Website User",
				send_welcome_email=0,
			).insert(ignore_permissions=True)
		frappe.db.commit()  # nosemgrep — a session start commits

	@classmethod
	def tearDownClass(cls):
		frappe.set_user("Administrator")
		frappe.db.delete("Sessions", {"user": PERSON})
		frappe.delete_doc("User", PERSON, force=True)
		frappe.db.commit()  # nosemgrep
		super().tearDownClass()

	def setUp(self):
		self.kept = {key: getattr(frappe.local, key) for key in KEPT if hasattr(frappe.local, key)}
		self.sid = self.sign_in()
		# Frappe 16 keeps a session under the hash of its sid, Frappe 15 under the sid.
		self.key = sessions.hash_sid(self.sid) if hasattr(sessions, "hash_sid") else self.sid

	def tearDown(self):
		frappe.cache.hdel("session", self.key)
		frappe.cache.hdel("last_db_session_update", self.key)
		for key in KEPT:
			if hasattr(frappe.local, key):
				delattr(frappe.local, key)
		for key, value in self.kept.items():
			setattr(frappe.local, key, value)
		frappe.set_user("Administrator")

	def a_request(self, sid=None):
		set_request(method="GET", path="/api/method/ping", headers={"Cookie": f"sid={sid}"} if sid else {})
		frappe.local.request_ip = "127.0.0.1"

	def sign_in(self):
		self.a_request()
		frappe.local.cookie_manager = CookieManager()
		frappe.local.login_manager = LoginManager()
		frappe.local.login_manager.login_as(PERSON)
		return frappe.session.sid

	def a_request_of_the_session(self):
		"""The session as a request of its browser loads it."""
		self.a_request(self.sid)
		return Session(user=None, resume=True)

	def test_a_request_still_running_does_not_undo_the_sign_out(self):
		running = self.a_request_of_the_session()
		self.assertEqual(running.data.user, PERSON)
		delete_session(self.sid, reason="User Manually Logged Out")

		# force: a session is written at most every ten minutes, and this request is the one that writes it.
		self.assertFalse(running.update(force=True), "the closed session was written again")

		self.assertIsNone(frappe.cache.hget("session", self.key))
		self.assertEqual(self.a_request_of_the_session().data.user, "Guest")

	def test_an_open_session_is_still_extended(self):
		running = self.a_request_of_the_session()
		frappe.cache.hdel("session", self.key)

		self.assertTrue(running.update(force=True))

		self.assertIsNotNone(frappe.cache.hget("session", self.key))
		self.assertEqual(self.a_request_of_the_session().data.user, PERSON)
