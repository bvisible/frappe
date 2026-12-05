# //// Neoffice — added file (no upstream equivalent): site_config.json and common_site_config.json are replaced in
# //// one step, and a config file that does not parse is never used half (neoffice-maintenance#3805).
import json
import os
import shutil
import tempfile
from unittest.mock import patch

import frappe
from frappe.installer import update_site_config
from frappe.tests.utils import FrappeTestCase

WRITES = 1000


class TestSiteConfigIsWrittenAtomically(FrappeTestCase):
	def setUp(self):
		self.folder = tempfile.mkdtemp(prefix="neoffice-site-config-")
		self.addCleanup(shutil.rmtree, self.folder, ignore_errors=True)
		self.path = os.path.join(self.folder, "site_config.json")
		# ~25 KB, about what an app that writes its settings one key at a time leaves in a real site_config.json
		config = {"db_name": "test_db", "db_password": "not-a-secret"}
		config |= {f"key_{i}": "x" * 400 for i in range(60)}
		with open(self.path, "w") as f:
			json.dump(config, f)

	def test_a_reader_never_sees_a_half_written_config(self):
		"""A worker or a request read site_config.json while `bench set-config` or a migrate rewrote it: the file
		was truncated, then written, and the reader got an empty or cut JSON (a 404, or a worker without fork broken
		for every site, #3804). A reader in another process reads in a loop during 1,000 writes."""
		stop = os.path.join(self.folder, "stop")
		result = os.path.join(self.folder, "result")
		pid = os.fork()
		if pid == 0:
			code = 1
			try:
				reads = invalid = 0
				while not os.path.exists(stop):
					try:
						with open(self.path) as f:
							json.load(f)
					except ValueError:
						invalid += 1
					reads += 1
				with open(result, "w") as f:
					json.dump({"reads": reads, "invalid": invalid}, f)
				code = 0
			finally:
				# the test's database connection is shared with this process: never close it here
				os._exit(code)
		try:
			with patch.dict(frappe.local.conf):  # update_site_config also writes into the running site's conf
				for i in range(WRITES):
					update_site_config(f"key_{i % 60}", "y" * (300 + i % 200), site_config_path=self.path)
		finally:
			open(stop, "w").close()
			os.waitpid(pid, 0)

		with open(result) as f:
			seen = json.load(f)
		self.assertGreater(seen["reads"], 0)
		self.assertEqual(seen["invalid"], 0, seen)
		with open(self.path) as f:
			self.assertEqual(json.load(f)["db_name"], "test_db")
		self.assertEqual([name for name in os.listdir(self.folder) if name.endswith(".tmp")], [])

	def test_the_file_keeps_its_mode_and_a_link_stays_a_link(self):
		os.chmod(self.path, 0o640)
		link = os.path.join(self.folder, "linked_site_config.json")
		os.symlink(self.path, link)
		with patch.dict(frappe.local.conf):
			update_site_config("key_0", "z", site_config_path=link)

		self.assertTrue(os.path.islink(link))
		self.assertEqual(os.stat(self.path).st_mode & 0o777, 0o640)
		with open(self.path) as f:
			self.assertEqual(json.load(f)["key_0"], "z")

	def test_a_config_read_while_it_was_rewritten_is_read_again(self):
		"""A writer outside frappe (the bench command, a script) can still rewrite the file in place: a read that does
		not parse is made once more, a moment later, before anything is decided."""
		real_get_file_json = frappe.get_file_json
		reads = []

		def cut_on_the_first_read(path):
			if path == self.path and not reads:
				reads.append(path)
				raise json.JSONDecodeError("Expecting value", "", 0)
			return real_get_file_json(path)

		with patch.object(frappe, "get_file_json", cut_on_the_first_read):
			conf = frappe.get_site_config(sites_path=frappe.local.sites_path, site_path=self.folder)
		self.assertEqual(conf.get("db_name"), "test_db")

	def test_a_site_config_that_does_not_parse_is_not_used_half(self):
		"""Going on without the file ran the site without db_name (a 404) or a job on nothing (#3804)."""
		with open(self.path, "w") as f:
			f.write('{"db_name": "test_db", "db_pass')
		with self.assertRaises(ValueError):
			frappe.get_site_config(sites_path=frappe.local.sites_path, site_path=self.folder)

	def test_a_common_site_config_that_does_not_parse_is_not_used_half(self):
		"""Going on without it fell back on the default Redis ports: those of another bench on a shared server."""
		with open(os.path.join(self.folder, "common_site_config.json"), "w") as f:
			f.write('{"redis_cache": "redis://127.0.0.1:1')
		with self.assertRaises(ValueError):
			frappe.get_common_site_config(self.folder)
