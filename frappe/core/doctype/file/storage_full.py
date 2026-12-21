# //// Neoffice — added file (no upstream equivalent): a disk or a site's quota that is full stops the storing of a
# //// file with a message the person can act on, instead of an HTTP 500 with no message (neoffice-maintenance#3828).
"""When the disk, or the quota of the site's files, is full.

The write of an uploaded file failed with OSError ENOSPC (no space left on the device; an XFS project quota answers
the same) or EDQUOT (a user quota). The request ended in an HTTP 500 with no message, a partial file left on disk.

`stop_when_storage_is_full` wraps such a write. On those two errors only, it removes what the write left (a file that
did not exist before), logs it for the administrator (deferred: the log survives the rollback of the request), and
stops with a translated message, HTTP 417, that the upload dialog shows. Any other error passes unchanged.
"""

import contextlib
import errno
import os

import frappe
from frappe import _

STORAGE_FULL_ERRNOS = frozenset({errno.ENOSPC, errno.EDQUOT})


class StorageFullError(frappe.ValidationError):
	"""The disk or the site's quota is full: the file was not stored."""


@contextlib.contextmanager
def stop_when_storage_is_full(file_path: str | bytes, size: int, after_rollback=None):
	"""Around the write of `size` bytes to `file_path`.

	`after_rollback` is registered to run when the request rolls back: what the caller must restore itself (a file it
	was rewriting in place)."""
	existed = os.path.exists(file_path)
	try:
		yield
	except OSError as error:
		if error.errno not in STORAGE_FULL_ERRNOS:
			raise
		if not existed:
			with contextlib.suppress(OSError):
				os.remove(file_path)
		if after_rollback:
			frappe.db.after_rollback.add(after_rollback)
		frappe.log_error(
			"File not stored: no space left",
			f"Site {frappe.local.site}: {size} bytes to write to {os.fsdecode(file_path)}\n{error!r}",
			defer_insert=True,
		)
		frappe.throw(
			_(
				"There is no space left to store this file. Delete files you no longer need, or ask your administrator for more space."
			),
			StorageFullError,
			title=_("Storage full"),
		)
