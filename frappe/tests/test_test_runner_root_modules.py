# //// Neoffice — added file (no upstream equivalent).
"""`bench run-tests --app <app>` collects the test files placed at the package root of an app (#816).

The runner of version-15 named the APP as the module to import when a test file sits at the root of the app package, so
the app package was imported instead of the file and no test was collected from it. Frappe 16 has another runner, whose
discovery names the file: these tests hold it to that. They call it on a fake app directory: they need no site and
import nothing of any app.
"""

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from frappe.testing import discovery


class TestRootLevelTestModules(unittest.TestCase):
	def _modules_found_for(self, relative_folder, filename):
		"""The module names the runner finds for `filename` placed in `relative_folder` of an app."""
		with tempfile.TemporaryDirectory() as apps:
			app_path = Path(apps) / "someapp"
			folder = app_path / relative_folder
			folder.mkdir(parents=True)
			(folder / filename).touch()
			with mock.patch.object(discovery.frappe, "get_app_path", return_value=str(app_path)):
				return [name for _app, name, _path in discovery.iter_app_test_modules("someapp")]

	def test_a_test_file_at_the_package_root_is_imported_as_its_own_module(self):
		self.assertEqual(self._modules_found_for("", "test_invoicing.py"), ["someapp.test_invoicing"])

	def test_a_test_file_in_a_sub_folder_is_imported_as_before(self):
		self.assertEqual(
			self._modules_found_for("tests", "test_invoicing.py"), ["someapp.tests.test_invoicing"]
		)

	def test_a_test_file_in_a_nested_folder_is_imported_as_before(self):
		self.assertEqual(
			self._modules_found_for(os.path.join("someapp", "doctype_folder"), "test_x.py"),
			["someapp.someapp.doctype_folder.test_x"],
		)


if __name__ == "__main__":
	unittest.main()
