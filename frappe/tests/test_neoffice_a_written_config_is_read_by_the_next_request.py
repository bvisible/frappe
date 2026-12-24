# //// Neoffice — added file (no upstream equivalent): a web process reads a site's configuration again as soon as one of
# //// its two files was written, instead of up to 60 s later (frappe/config.py, _stamp_of).
import json
import os
import shutil
import tempfile
from unittest.mock import patch

import frappe
from frappe import config
from frappe.tests import UnitTestCase


class TestAWrittenConfigIsReadByTheNextRequest(UnitTestCase):
	def setUp(self):
		self.sites = tempfile.mkdtemp(prefix="neoffice-config-stamp-")
		self.addCleanup(shutil.rmtree, self.sites, ignore_errors=True)
		self.site = os.path.join(self.sites, "one.local")
		os.makedirs(self.site)
		self.write("common_site_config.json", socketio_port=9000)
		self.write("one.local/site_config.json", db_name="one", maintenance_mode=1)
		# this process keeps what it reads only while it serves a site, as a web request does
		site = patch.object(frappe.local, "site", "one.local")
		site.start()
		self.addCleanup(site.stop)
		config.clear_site_config_cache()
		self.addCleanup(config.clear_site_config_cache)

	def write(self, name, **values):
		"""As another process does: the file is replaced, and nobody tells this process."""
		path = os.path.join(self.sites, name)
		with open(path + ".new", "w") as handle:
			json.dump(values, handle)
		os.replace(path + ".new", path)

	def request(self):
		"""The configuration a web request gets (frappe.init with is_request)."""
		return config.get_site_config(self.sites, self.site, cached=True)

	def test_a_site_just_opened_is_open_for_every_process(self):
		self.assertEqual(self.request().maintenance_mode, 1)
		self.write("one.local/site_config.json", db_name="one", maintenance_mode=0)
		self.assertEqual(self.request().maintenance_mode, 0)

	def test_a_site_just_closed_takes_no_more_request(self):
		self.write("one.local/site_config.json", db_name="one", maintenance_mode=0)
		self.assertEqual(self.request().maintenance_mode, 0)
		self.write("one.local/site_config.json", db_name="one", maintenance_mode=1)
		self.assertEqual(self.request().maintenance_mode, 1)

	def test_the_file_all_the_sites_share_counts_too(self):
		self.assertEqual(self.request().socketio_port, 9000)
		self.assertEqual(config.get_common_site_config(self.sites, cached=True).socketio_port, 9000)
		self.write("common_site_config.json", socketio_port=9001)
		self.assertEqual(self.request().socketio_port, 9001)
		self.assertEqual(config.get_common_site_config(self.sites, cached=True).socketio_port, 9001)

	def test_files_nobody_wrote_are_read_once(self):
		with patch.object(config, "_read_config_json", wraps=config._read_config_json) as read:
			for _ in range(5):
				self.assertEqual(self.request().db_name, "one")
				self.assertEqual(config.get_common_site_config(self.sites, cached=True).socketio_port, 9000)
		self.assertEqual(read.call_count, 3)  # the site's, and the shared one by each of the two functions

	def test_a_site_whose_file_is_gone_is_not_served_from_memory(self):
		self.request()
		os.unlink(os.path.join(self.site, "site_config.json"))
		with self.assertRaises(frappe.exceptions.IncorrectSitePath):
			self.request()
