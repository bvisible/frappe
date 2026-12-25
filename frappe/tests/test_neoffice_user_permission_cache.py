# Copyright (c) 2026, Neoservice and contributors
# License: MIT. See LICENSE
# //// Neoffice — added file (no upstream equivalent): the permissions of an account are those just saved at its next request,
# //// whatever its open pages were asking meanwhile (neoffice-maintenance#3286). Each "worker" has its own database connection
# //// and its own request memory, as two gunicorn processes have; only Redis is shared.
# ////
# //// Nothing is committed: `commit_but_the_rows` takes the rows back, then does what a commit does next. What is judged is
# //// what Redis holds afterwards for a process that has read nothing yet: the next request reads the database, or that.
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import patch

import frappe
from frappe.core.doctype.user_permission.user_permission import get_user_permissions
from frappe.tests.utils import FrappeTestCase

ACCOUNT = "kept-to-a-record@example.com"
ROLE = "Blogger"


class TestUserPermissionsAcrossWorkers(FrappeTestCase):
	def setUp(self):
		frappe.cache.hdel("user_permissions", ACCOUNT)
		self.workers = []
		self.addCleanup(frappe.cache.hdel, "user_permissions", ACCOUNT)
		self.addCleanup(self.close_workers)

	def close_workers(self):
		for worker in self.workers:
			worker.db.sql("rollback")
			worker.db.close()

	def worker(self):
		"""One more process of the site: a connection and a request memory of its own."""
		mine = frappe.local.db
		try:
			frappe.connect(set_admin_as_user=False)
			worker = frappe._dict(db=frappe.local.db, cache={})
		finally:
			frappe.local.db = mine
		self.workers.append(worker)
		return worker

	@contextmanager
	def acting(self, worker):
		db, cache = frappe.local.db, frappe.local.cache
		frappe.local.db, frappe.local.cache = worker.db, worker.cache
		try:
			yield
		finally:
			frappe.local.db, frappe.local.cache = db, cache

	def keep_the_account_to_its_role(self):
		"""What the administrator saves in the desk, not committed yet. The account needs no row of its own here."""
		return frappe.get_doc(
			{
				"doctype": "User Permission",
				"user": ACCOUNT,
				"allow": "Role",
				"for_value": ROLE,
				"apply_to_all_doctypes": 1,
			}
		).insert(ignore_permissions=True, ignore_links=True)

	def commit_but_the_rows(self):
		frappe.db.sql("rollback")
		frappe.db.begin()
		frappe.db.after_commit.run()

	def read(self, worker):
		with self.acting(worker):
			return [row.get("doc") for row in get_user_permissions(ACCOUNT).get("Role") or []]

	def left_for_everybody(self):
		with self.acting(frappe._dict(db=frappe.local.db, cache={})):
			return frappe.cache.hget("user_permissions", ACCOUNT)

	def test_what_is_read_between_the_save_and_its_commit_does_not_stay(self):
		administrator, page = self.worker(), self.worker()
		with self.acting(administrator):
			self.keep_the_account_to_its_role()

		# an open page of the account asks for something: it sees no permission yet
		self.assertEqual(self.read(page), [])

		with self.acting(administrator):
			self.commit_but_the_rows()
		self.assertIsNone(self.left_for_everybody())

	def test_a_request_begun_before_the_commit_keeps_what_it_read_for_itself(self):
		early, administrator = self.worker(), self.worker()
		with self.acting(early):
			frappe.db.sql("select name from `tabUser Permission` limit 1")
		with self.acting(administrator):
			self.keep_the_account_to_its_role()
			self.commit_but_the_rows()

		self.assertEqual(self.read(early), [])
		self.assertIsNone(self.left_for_everybody())

	def test_the_same_holds_for_a_permission_taken_away(self):
		early, administrator = self.worker(), self.worker()
		with self.acting(early):
			frappe.db.sql("select name from `tabUser Permission` limit 1")
		with self.acting(administrator):
			permission = self.keep_the_account_to_its_role()
			frappe.db.after_commit.reset()  # as if it had been there for long
			permission.run_method("on_trash")
			self.commit_but_the_rows()

		self.read(early)
		self.assertIsNone(self.left_for_everybody())

	def test_a_permission_never_committed_is_left_to_nobody(self):
		administrator = self.worker()
		with self.acting(administrator):
			self.keep_the_account_to_its_role()
		self.assertEqual(self.read(administrator), [ROLE])
		self.assertIsNone(self.left_for_everybody())

		with self.acting(administrator):
			frappe.db.rollback()
		self.assertEqual(self.read(administrator), [])

	def test_what_an_ordinary_request_reads_serves_every_process(self):
		self.read(self.worker())
		self.assertIsNotNone(self.left_for_everybody())


class TestWhoseUserPermissionsAreAnswered(FrappeTestCase):
	"""Over the web an account reads its own; the code of the server names whom it likes."""

	METHOD = "frappe.core.doctype.user_permission.user_permission.get_user_permissions"

	def setUp(self):
		if get_user_permissions not in frappe.whitelisted:
			self.skipTest("Frappe 16 does not open this method to the web")
		frappe.cache.hset("user_permissions", ACCOUNT, frappe._dict(Role=[frappe._dict(doc=ROLE)]))
		self.addCleanup(frappe.cache.hdel, "user_permissions", ACCOUNT)
		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("Guest")

	def asked(self, path, cmd=None):
		request, form = frappe._dict(path=path), frappe._dict(cmd=cmd)
		with (
			patch.object(frappe.local, "request", request, create=True),
			patch.object(frappe.local, "form_dict", form),
		):
			return get_user_permissions(ACCOUNT)

	def test_the_method_called_by_its_path_answers_for_the_caller(self):
		self.assertEqual(self.asked(f"/api/method/{self.METHOD}", self.METHOD), {})

	def test_so_does_the_second_version_of_the_api(self):
		self.assertEqual(self.asked(f"/api/v2/method/{self.METHOD}"), {})
		self.assertEqual(self.asked("/api/v2/method/User Permission/get_user_permissions/"), {})

	def test_a_request_that_says_no_path_is_read_all_the_same(self):
		"""A test of an app stands in for the request with the one attribute its code reads (POS Next, a photo's `files`)."""
		with patch.object(frappe.local, "request", SimpleNamespace(files={}), create=True):
			self.assertEqual(get_user_permissions(ACCOUNT)["Role"][0].doc, ROLE)

	def test_another_method_of_the_server_reads_whom_it_names(self):
		other = "frappe.desk.reportview.get"
		self.assertEqual(self.asked(f"/api/method/{other}", other)["Role"][0].doc, ROLE)
