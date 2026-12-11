# Copyright (c) 2026, Frappe Technologies and contributors
# License: MIT. See LICENSE
# //// Neoffice — added file (no upstream equivalent in version-15): backport of `frappe.storage` from
# //// Frappe develop (17.0.0-dev), which Suite v0.1.0 imports at startup. Inert while the `storage_v2` site
# //// key is off and there is no File Blob row. Delete when the fleet runs Frappe 17, which ships its own copy.
"""File Storage v2 public API.

Alpha: experimental, and may change or be removed as Suite evolves.
Behind the ``storage_v2`` site config flag. See ``frappe/storage/driver.py``
for the driver interface and registry.
"""

import frappe
from frappe.storage.blob import put_blob
from frappe.storage.driver import get_driver
from frappe.storage.memory_driver import fake
from frappe.storage.url import signed_url

__all__ = ["enabled", "fake", "get_driver", "in_use", "put_blob", "signed_url"]


def enabled() -> bool:
	"""Return True if File Storage v2 is enabled for the current site."""
	return bool(frappe.conf.storage_v2)


# //// Neoffice — added function (not in Frappe develop): the scheduler tasks of this package check it first, so a
# //// site that never used the package does nothing at all (no table scan, no lock file, no read of the backups
# //// folder). Upstream runs them on every site. Delete with the backport.
def in_use() -> bool:
	"""Return True if the flag is on or any File Blob row exists."""
	if enabled():
		return True
	return frappe.db.table_exists("File Blob") and bool(frappe.db.sql("select 1 from `tabFile Blob` limit 1"))
