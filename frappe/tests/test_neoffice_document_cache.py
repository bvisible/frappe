# Copyright (c) 2026, Neoservice and contributors
# License: MIT. See LICENSE
# //// Neoffice — added file (no upstream equivalent): the tests of frappe/utils/document_cache.py. Each "worker" below has
# //// its own database connection and its own request memory, as two gunicorn processes have; only Redis is shared.
import time
from contextlib import contextmanager
from unittest import skipUnless

import frappe
from frappe.tests.utils import FrappeTestCase

SINGLE = "Contact Us Settings"
FIELD = "city"


class TestDocumentCacheAcrossWorkers(FrappeTestCase):
	def setUp(self):
		self.todo = frappe.get_doc(doctype="ToDo", description="old").insert(ignore_permissions=True).name
		self.city = frappe.db.get_single_value(SINGLE, FIELD)
		frappe.db.set_single_value(SINGLE, FIELD, "old")
		frappe.db.commit()
		self.addCleanup(self.restore)

		# before `restore`, which writes the rows the workers may still hold
		self.workers = []
		self.addCleanup(self.close_workers)

	def restore(self):
		frappe.db.rollback()
		frappe.db.set_single_value(SINGLE, FIELD, self.city)
		frappe.delete_doc("ToDo", self.todo, force=True, ignore_permissions=True, ignore_missing=True)
		frappe.db.commit()

	def close_workers(self):
		for worker in self.workers:
			worker.db.rollback()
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

	def begin_reading(self, worker):
		"""The first read of a transaction is what fixes the state of the database it sees."""
		with self.acting(worker):
			frappe.db.sql("select name from `tabToDo` limit 1")

	def seen_by_a_new_request(self, doctype, name, fieldname):
		with self.acting(self.worker()):
			return frappe.get_cached_value(doctype, name, fieldname)

	def in_redis(self, doctype, name):
		return bool(frappe.cache.exists(frappe.get_document_cache_key(doctype, name)))

	def test_a_request_begun_before_a_save_does_not_put_the_old_document_back(self):
		early, merchant = self.worker(), self.worker()
		self.begin_reading(early)

		with self.acting(merchant):
			doc = frappe.get_doc("ToDo", self.todo)
			doc.description = "new"
			doc.save(ignore_permissions=True)
			frappe.db.commit()

		with self.acting(early):
			# its own transaction still sees the database as it was: that is right, for itself
			self.assertEqual(frappe.get_cached_value("ToDo", self.todo, "description"), "old")

		self.assertEqual(self.seen_by_a_new_request("ToDo", self.todo, "description"), "new")

	def test_a_setting_saved_is_the_setting_served(self):
		early, merchant = self.worker(), self.worker()
		self.begin_reading(early)

		with self.acting(merchant):
			frappe.db.set_single_value(SINGLE, FIELD, "new")
			frappe.db.commit()

		with self.acting(early):
			self.assertEqual(frappe.get_cached_doc(SINGLE).get(FIELD), "old")

		self.assertEqual(self.seen_by_a_new_request(SINGLE, SINGLE, FIELD), "new")

	def test_a_change_of_many_documents_holds_for_each_of_them(self):
		early, merchant = self.worker(), self.worker()
		self.begin_reading(early)

		with self.acting(merchant):
			frappe.db.set_value("ToDo", {"name": ("in", [self.todo])}, "description", "new")
			frappe.db.commit()

		with self.acting(early):
			frappe.get_cached_doc("ToDo", self.todo)

		self.assertEqual(self.seen_by_a_new_request("ToDo", self.todo, "description"), "new")

	def test_a_change_by_sql_then_clear_cache_holds(self):
		early, merchant = self.worker(), self.worker()
		self.begin_reading(early)

		with self.acting(merchant):
			frappe.db.sql("update `tabToDo` set description='new' where name=%s", self.todo)
			frappe.db.commit()
			frappe.clear_cache()

		with self.acting(early):
			frappe.get_cached_doc("ToDo", self.todo)

		self.assertEqual(self.seen_by_a_new_request("ToDo", self.todo, "description"), "new")

	def test_a_page_begun_during_a_rename_does_not_put_the_old_name_back(self):
		"""A rename changes by SQL the documents that name the renamed one, then empties the cache before it commits."""
		note = frappe.get_doc(doctype="Note", title="note", content="x").insert(ignore_permissions=True).name
		renamed = f"{note}-renamed"
		frappe.db.set_value("ToDo", self.todo, {"reference_type": "Note", "reference_name": note})
		frappe.db.commit()
		self.addCleanup(frappe.db.commit)
		for name in (note, renamed):
			self.addCleanup(
				frappe.delete_doc, "Note", name, force=True, ignore_permissions=True, ignore_missing=True
			)

		merchant, early = self.worker(), self.worker()
		self.begin_reading(merchant)
		self.begin_reading(early)

		with self.acting(merchant):
			frappe.rename_doc("Note", note, renamed, force=True, show_alert=False, rebuild_search=False)
			frappe.db.commit()

		with self.acting(early):
			self.assertEqual(frappe.get_cached_value("ToDo", self.todo, "reference_name"), note)

		self.assertEqual(self.seen_by_a_new_request("ToDo", self.todo, "reference_name"), renamed)

	def change_by_sql(self, description):
		frappe.db.sql("update `tabToDo` set description=%s where name=%s", (description, self.todo))

	def test_everything_cleared_before_the_commit_is_cleared_again_after_it(self):
		from frappe.cache_manager import clear_doctype_cache

		for clear in (frappe.clear_cache, clear_doctype_cache):
			with self.subTest(clear=clear.__name__):
				self.change_by_sql("old")
				frappe.db.commit()
				frappe.clear_document_cache("ToDo", self.todo)
				frappe.db.commit()

				merchant, page, slow_page = self.worker(), self.worker(), self.worker()
				for worker in (merchant, page, slow_page):
					self.begin_reading(worker)

				with self.acting(merchant):
					self.change_by_sql("new")
					clear()
				with self.acting(
					page
				):  # not committed: the document it shares is the right one, until the commit
					self.assertEqual(frappe.get_cached_value("ToDo", self.todo, "description"), "old")
				with self.acting(merchant):
					frappe.db.commit()
				self.assertEqual(self.seen_by_a_new_request("ToDo", self.todo, "description"), "new")

				frappe.cache.delete_value(frappe.get_document_cache_key("ToDo", self.todo))
				with self.acting(slow_page):
					self.assertEqual(frappe.get_cached_value("ToDo", self.todo, "description"), "old")
				self.assertEqual(self.seen_by_a_new_request("ToDo", self.todo, "description"), "new")

	def test_a_change_rolled_back_after_clear_cache_is_served_to_nobody(self):
		writer = self.worker()
		self.begin_reading(writer)
		with self.acting(writer):
			self.change_by_sql("never committed")
			frappe.clear_cache()
			self.assertEqual(frappe.get_cached_value("ToDo", self.todo, "description"), "never committed")
			frappe.db.rollback()

		self.assertEqual(self.seen_by_a_new_request("ToDo", self.todo, "description"), "old")

	def test_a_transaction_that_clears_everything_many_times_does_it_once_more_when_it_ends(self):
		writer = self.worker()
		with self.acting(writer):
			frappe.clear_cache()
			waiting = [*frappe.db.after_commit._functions], [*frappe.db.after_rollback._functions]
			frappe.clear_cache()
			self.assertEqual(
				([*frappe.db.after_commit._functions], [*frappe.db.after_rollback._functions]), waiting
			)

	def test_a_document_just_loaded_is_kept_by_the_request(self):
		reader = self.worker()
		frappe.cache.delete_value(frappe.get_document_cache_key("ToDo", self.todo))
		with self.acting(reader):
			frappe.get_cached_doc("ToDo", self.todo)
			with self.assertRedisCallCounts(0):
				frappe.get_cached_doc("ToDo", self.todo)

	def test_a_form_opened_by_an_early_request_does_not_replace_the_new_document(self):
		from frappe.desk.form.load import getdoc

		early, merchant = self.worker(), self.worker()
		self.begin_reading(early)

		with self.acting(merchant):
			frappe.db.set_single_value(SINGLE, FIELD, "new")
			frappe.db.commit()

		self.assertEqual(self.seen_by_a_new_request(SINGLE, SINGLE, FIELD), "new")
		with self.acting(early):
			getdoc(SINGLE, SINGLE)

		self.assertEqual(self.seen_by_a_new_request(SINGLE, SINGLE, FIELD), "new")

	def test_two_saves_whose_marks_arrive_in_the_other_order(self):
		from frappe.utils.document_cache import remove_document

		first, early, second = self.worker(), self.worker(), self.worker()
		key = frappe.get_document_cache_key("ToDo", self.todo)

		with self.acting(first):
			frappe.db.set_value("ToDo", self.todo, "description", "first")
			frappe.db.after_commit.reset()  # its clearing comes late, below
			frappe.db.commit()
		self.begin_reading(early)
		with self.acting(second):
			frappe.db.set_value("ToDo", self.todo, "description", "second")
			frappe.db.commit()
		with self.acting(first):
			remove_document(key)

		with self.acting(early):
			self.assertEqual(frappe.get_cached_value("ToDo", self.todo, "description"), "first")

		self.assertEqual(self.seen_by_a_new_request("ToDo", self.todo, "description"), "second")

	def test_a_document_not_yet_committed_is_not_served_to_others(self):
		writer = self.worker()
		self.begin_reading(writer)
		with self.acting(writer):
			frappe.db.set_value("ToDo", self.todo, "description", "never committed")
			self.assertEqual(frappe.get_cached_value("ToDo", self.todo, "description"), "never committed")

		self.assertEqual(self.seen_by_a_new_request("ToDo", self.todo, "description"), "old")

	def test_a_doctype_cleared_as_a_whole_is_read_again_by_the_request_that_changes_it(self):
		"""A Single may clear itself by its doctype alone: what the request kept for itself goes with the rest."""
		writer = self.worker()
		self.begin_reading(writer)
		with self.acting(writer):
			frappe.db.set_single_value(SINGLE, FIELD, "first")
			self.assertEqual(frappe.get_cached_doc(SINGLE).get(FIELD), "first")

			frappe.db.sql(
				"update `tabSingles` set value='second' where doctype=%s and field=%s", (SINGLE, FIELD)
			)
			frappe.clear_document_cache(SINGLE)
			self.assertEqual(frappe.get_cached_doc(SINGLE).get(FIELD), "second")

			frappe.db.sql(
				"update `tabSingles` set value='third' where doctype=%s and field=%s", (SINGLE, FIELD)
			)
			frappe.clear_cache(doctype=SINGLE)
			self.assertEqual(frappe.get_cached_doc(SINGLE).get(FIELD), "third")

		self.assertEqual(self.seen_by_a_new_request(SINGLE, SINGLE, FIELD), "old")

	def test_the_early_request_reads_the_document_once(self):
		early, merchant = self.worker(), self.worker()
		self.begin_reading(early)

		with self.acting(merchant):
			frappe.db.set_value("ToDo", self.todo, "description", "new")
			frappe.db.commit()

		with self.acting(early):
			frappe.get_cached_doc("ToDo", self.todo)
			with self.assertQueryCount(0):
				frappe.get_cached_doc("ToDo", self.todo)

	def test_the_next_transaction_shares_what_it_reads(self):
		early, merchant = self.worker(), self.worker()
		self.begin_reading(early)

		with self.acting(merchant):
			frappe.db.set_value("ToDo", self.todo, "description", "new")
			frappe.db.commit()

		with self.acting(early):
			frappe.db.rollback()
			self.assertEqual(frappe.get_cached_value("ToDo", self.todo, "description"), "new")

		self.assertTrue(self.in_redis("ToDo", self.todo))

	def test_a_transaction_older_than_the_marks_shares_nothing(self):
		from frappe.utils.document_cache import SHARED_WITHIN

		early = self.worker()
		self.begin_reading(early)
		frappe.cache.delete_value(frappe.get_document_cache_key("ToDo", self.todo))

		with self.acting(early):
			frappe.db.transaction_started_at = time.time() - SHARED_WITHIN - 1
			frappe.get_cached_doc("ToDo", self.todo)

		self.assertFalse(self.in_redis("ToDo", self.todo))

	# `get_doc` and not the object alone: an app may lend Frappe 15 a `client_cache` of its own
	@skipUnless(
		hasattr(getattr(frappe, "client_cache", None), "get_doc"),
		"Frappe 16 only: the documents kept by the process",
	)
	def test_the_documents_kept_by_the_process_follow_the_same_rule(self):
		early, merchant = self.worker(), self.worker()
		self.begin_reading(early)

		with self.acting(merchant):
			frappe.db.set_single_value(SINGLE, FIELD, "new")
			frappe.db.commit()

		with self.acting(early):
			self.assertEqual(frappe.client_cache.get_doc(SINGLE).get(FIELD), "old")
			with self.assertQueryCount(0):
				self.assertEqual(frappe.client_cache.get_doc(SINGLE).get(FIELD), "old")

		self.assertEqual(self.seen_by_a_new_request(SINGLE, SINGLE, FIELD), "new")
		with self.acting(self.worker()):
			self.assertEqual(frappe.client_cache.get_doc(SINGLE).get(FIELD), "new")

	@skipUnless(
		hasattr(getattr(frappe, "client_cache", None), "get_doc"),
		"Frappe 16 only: the documents kept by the process",
	)
	def test_everything_cleared_is_read_again_by_the_request_that_changes_it(self):
		writer = self.worker()
		self.begin_reading(writer)
		with self.acting(writer):
			frappe.db.set_single_value(SINGLE, FIELD, "first")
			self.assertEqual(frappe.client_cache.get_doc(SINGLE).get(FIELD), "first")

			frappe.db.sql(
				"update `tabSingles` set value='second' where doctype=%s and field=%s", (SINGLE, FIELD)
			)
			frappe.clear_cache()
			self.assertEqual(frappe.client_cache.get_doc(SINGLE).get(FIELD), "second")
