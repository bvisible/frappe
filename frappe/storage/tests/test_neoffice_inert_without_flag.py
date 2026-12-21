# //// Neoffice — added file (no upstream equivalent): proves that the `frappe.storage` backport changes nothing on a site
# //// that never turned `storage_v2` on, and that the routes are the backport's only with the key on.
# //// Delete with the backport (Frappe 17 ships its own copy and its own tests).
import io
import os

import frappe
from frappe.installer import update_site_config
from frappe.storage import in_use
from frappe.storage.blob import put_blob
from frappe.storage.url import signed_url_for_blob
from frappe.tests.test_api import FrappeAPITestCase


def set_key(value):
	"""Write ``storage_v2`` to the site's config (a request re-reads it from the disk) and to this process."""
	update_site_config("storage_v2", "None" if value is None else value)  # the string "None" removes the key
	if value is None:
		frappe.local.conf.pop("storage_v2", None)
	else:
		frappe.local.conf["storage_v2"] = value


class TestStorageIsInertWithoutItsKey(FrappeAPITestCase):
	def setUp(self):
		super().setUp()
		self.blobs = []
		self.addCleanup(self.clean_up)

	def clean_up(self):
		set_key(None)
		for name in self.blobs:
			frappe.delete_doc("File Blob", name, force=True, ignore_permissions=True)
		frappe.db.commit()

	def make_blob(self, content: bytes):
		blob = put_blob(io.BytesIO(content), is_private=True, filename="inert.txt")
		self.blobs.append(blob.name)
		frappe.db.commit()
		return blob

	def empty_blob_table_for_this_test(self):
		"""Other tests of a run leave committed blobs: look at a site that never used the package, in a transaction
		that is rolled back before anything can commit (cleanups run last in, first out)."""
		self.addCleanup(frappe.db.rollback)
		frappe.db.sql("delete from `tabFile Blob`")

	def test_the_package_reports_no_use_on_a_site_that_never_used_it(self):
		set_key(None)
		self.empty_blob_table_for_this_test()
		self.assertFalse(frappe.storage.enabled())
		self.assertFalse(in_use())

	def test_the_two_scheduler_tasks_return_at_once(self):
		from unittest.mock import patch

		from frappe.storage import cache, gc

		set_key(None)
		self.empty_blob_table_for_this_test()
		self.assertFalse(in_use())

		with (
			patch.object(
				gc, "blob_reference_columns", side_effect=AssertionError("collect_garbage read the schema")
			),
			patch.object(cache, "sweep_lock", side_effect=AssertionError("sweep_cache took its lock")),
		):
			self.assertEqual(gc.collect_garbage()["blobs_deleted"], 0)
			self.assertEqual(cache.sweep_cache(), {"held": 0, "deleted": 0, "parts": 0})

	def test_a_private_file_downloads_as_in_version_15(self):
		set_key(None)
		content = frappe.generate_hash()
		file = frappe.get_doc(
			{"doctype": "File", "file_name": content, "content": content, "is_private": 1}
		).insert()
		self.addCleanup(frappe.delete_doc, "File", file.name, force=True, ignore_permissions=True)
		blobs_before = frappe.db.count("File Blob")

		self.assertEqual(self.get(file.file_url, {"sid": self.sid}).text, content)

		self.assertEqual(frappe.db.count("File Blob"), blobs_before)
		self.assertFalse(frappe.db.get_value("File", file.name, "blob"))
		self.assertTrue(os.path.exists(frappe.get_site_path(file.file_url.lstrip("/"))))

	def test_deleting_a_file_row_linked_to_a_blob_keeps_the_blob_and_its_bytes(self):
		from frappe.storage.driver import get_driver

		content = b"keep-me-" + frappe.generate_hash(length=24).encode()
		blob = self.make_blob(content)
		file = frappe.new_doc(
			"File", file_name="kept.txt", file_url=f"/private/files/{blob.name}/kept.txt", blob=blob.name
		)
		file.update({"name": frappe.generate_hash(length=10), "is_private": 1, "is_folder": 0})
		file.db_insert()

		frappe.delete_doc("File", file.name, force=True, ignore_permissions=True)

		self.assertFalse(frappe.db.exists("File", file.name))
		self.assertTrue(frappe.db.exists("File Blob", blob.name))
		with get_driver(blob.driver).read(blob.key, is_private=True) as stream:
			self.assertEqual(stream.read(), content)

	def test_a_signed_blob_url_is_the_backports_only_with_the_key_on(self):
		blob = self.make_blob(b"inert-test-" + frappe.generate_hash(length=24).encode())
		url = signed_url_for_blob(blob, "inert.txt")

		set_key(None)
		# no session: the signature in the query string is the only grant (a JSON body would replace the query string)
		off = self.get(url)
		self.assertEqual(off.status_code, 403)

		set_key(1)
		on = self.get(url)
		self.assertEqual(on.status_code, 200, on.text[:400])
		self.assertTrue(on.get_data().startswith(b"inert-test-"))
