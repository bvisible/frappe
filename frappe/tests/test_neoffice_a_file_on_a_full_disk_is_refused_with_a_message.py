# //// Neoffice — added file (no upstream equivalent): a file stored when the disk or the site's quota is full is
# //// refused with a message the person can act on, never an HTTP 500 with no message, and leaves no partial file
# //// (neoffice-maintenance#3828).
import errno
import os
from unittest.mock import patch

import frappe
from frappe.tests.roles import as_role
from frappe.tests.utils import FrappeTestCase
from frappe.utils import get_files_path

PREFIX = "nospace3828"
ERROR_LOG_QUEUE = "insert_queue_for_Error Log"
MESSAGE = "There is no space left to store this file"
real_open = open


class _FullDisk:
	"""A file opened for writing on a full disk: half the bytes reach it, then the device refuses the rest."""

	def __init__(self, handle, errno_code):
		self.handle = handle
		self.errno_code = errno_code

	def __enter__(self):
		return self

	def __exit__(self, *exc):
		self.handle.close()

	def write(self, data):
		self.handle.write(data[: len(data) // 2])
		self.handle.flush()
		raise OSError(self.errno_code, os.strerror(self.errno_code))

	def fileno(self):
		return self.handle.fileno()


def _disk_full(errno_code=errno.ENOSPC):
	def opener(path, mode="r", *args, **kwargs):
		handle = real_open(path, mode, *args, **kwargs)
		return _FullDisk(handle, errno_code) if "w" in mode else handle

	return opener


def _left_on_disk():
	return sorted(name for name in os.listdir(get_files_path()) if name.startswith(PREFIX))


class TestAFileOnAFullDiskIsRefusedWithAMessage(FrappeTestCase):
	def setUp(self):
		self.logs_before = frappe.cache.llen(ERROR_LOG_QUEUE)
		self.addCleanup(self.forget_our_logs)

	def forget_our_logs(self):
		while frappe.cache.llen(ERROR_LOG_QUEUE) > self.logs_before:
			frappe.cache.rpop(ERROR_LOG_QUEUE)
		for name in _left_on_disk():
			os.remove(os.path.join(get_files_path(), name))

	def deferred_logs(self):
		return [
			frappe.safe_decode(item) for item in frappe.cache.lrange(ERROR_LOG_QUEUE, self.logs_before, -1)
		]

	def upload(self, name, content):
		return frappe.get_doc(
			{"doctype": "File", "file_name": f"{PREFIX}-{name}.txt", "content": content, "is_private": 0}
		).insert()

	def test_an_upload_on_a_full_disk_says_so_and_leaves_no_file(self):
		for name, errno_code in (("device", errno.ENOSPC), ("quota", errno.EDQUOT)):
			with self.subTest(errno=errno_code):
				with (
					as_role("accountant"),
					patch("frappe.core.doctype.file.file.open", create=True, new=_disk_full(errno_code)),
					self.assertRaises(frappe.ValidationError) as refused,
				):
					self.upload(name, b"a page the person sends " * 100)

				self.assertIn(MESSAGE, str(refused.exception))
				self.assertEqual(refused.exception.http_status_code, 417)
				self.assertEqual(_left_on_disk(), [])
		logs = self.deferred_logs()
		self.assertEqual(len(logs), 2)
		self.assertTrue(all("File not stored: no space left" in log for log in logs))

	def test_another_error_of_the_disk_is_not_called_full(self):
		with (
			as_role("accountant"),
			patch("frappe.core.doctype.file.file.open", create=True, new=_disk_full(errno.EIO)),
			self.assertRaises(OSError) as failed,
		):
			self.upload("io", b"some content")

		self.assertEqual(failed.exception.errno, errno.EIO)
		self.assertEqual(self.deferred_logs(), [])

	def test_a_file_rewritten_in_place_gets_its_content_back(self):
		"""The rewrite had already emptied the file when the disk refused: the rollback writes the old content back."""
		original = b"the content the file had " * 40
		with as_role("accountant"):
			file = self.upload("in-place", original)
		# the rollback below must find the stored file; it is deleted in the cleanup
		frappe.db.commit()
		self.addCleanup(frappe.db.commit)
		self.addCleanup(frappe.delete_doc, "File", file.name, force=True, ignore_permissions=True)
		path = file.get_full_path()
		file = frappe.get_doc("File", file.name)

		with (
			patch("frappe.core.doctype.file.file.open", create=True, new=_disk_full()),
			self.assertRaises(frappe.ValidationError),
		):
			file.save_file(content=b"a new content " * 80, overwrite=True)
		frappe.db.rollback()

		with real_open(path, "rb") as f:
			self.assertEqual(f.read(), original)

	def test_a_file_written_by_the_file_manager_on_a_full_disk_says_so(self):
		from frappe.utils.file_manager import write_file

		with (
			as_role("accountant"),
			patch("frappe.utils.file_manager.open", create=True, new=_disk_full()),
			self.assertRaises(frappe.ValidationError) as refused,
		):
			write_file(b"an attachment " * 100, f"{PREFIX}-manager.txt")

		self.assertIn(MESSAGE, str(refused.exception))
		self.assertEqual(_left_on_disk(), [])
