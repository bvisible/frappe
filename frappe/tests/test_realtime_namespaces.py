# //// Neoffice — added file (no upstream equivalent)
"""Plays the Node tests of the realtime server (frappe/tests/js/realtime_namespaces.test.js) with the Python suite, on a
bench too; the CI plays every JavaScript test of the fork by itself (.github/workflows/tests.yml). They start the real server
with a stand-in for redis and for the site, thus this module needs Node and the packages of the app, and no site."""

import os
import shutil
import subprocess
import unittest

APP = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
TEST = os.path.join("frappe", "tests", "js", "realtime_namespaces.test.js")


class TestRealtimeNamespaces(unittest.TestCase):
	@unittest.skipUnless(
		shutil.which("node") and os.path.isdir(os.path.join(APP, "node_modules", "socket.io-client")),
		"Node or the packages of the app are not installed",
	)
	def test_a_person_being_signed_in_never_lands_in_a_closed_namespace(self):
		run = subprocess.run(
			["node", "--test", "--test-reporter=tap", TEST],
			cwd=APP,
			capture_output=True,
			text=True,
			timeout=120,
		)
		self.assertEqual(run.returncode, 0, run.stdout[-6000:] + run.stderr[-2000:])
		self.assertIn("# pass 4", run.stdout)
