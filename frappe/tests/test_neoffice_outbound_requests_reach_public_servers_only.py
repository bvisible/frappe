# //// Neoffice — added file (no upstream equivalent): a request the server makes to an address that a site's content
# //// names (a webhook, a server script, a template, a remote File's image, a Connected App, a Slack hook) reaches a
# //// public server only, checked when the connection is made (neoffice-maintenance#3809).
import io
import json
import os
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

PREFIX = "_Test Neoffice 3809"
IMAGE_NAME = "_test_neoffice_3809"
PUBLIC_ANSWER = "93.184.215.14"  # a public address, never connected to: the tests only need the check to pass


def _png():
	from PIL import Image

	buffer = io.BytesIO()
	Image.new("RGB", (40, 40), "white").save(buffer, format="PNG")
	return buffer.getvalue()


class _Inside(BaseHTTPRequestHandler):
	"""A server on loopback: what only the server reaches. It counts what reaches it."""

	hits: ClassVar[list] = []

	def _answer(self):
		_Inside.hits.append((self.command, self.path, self.headers.get("Host")))
		if self.path.endswith(".png"):
			body, kind = _png(), "image/png"
		else:
			body, kind = json.dumps({"message": "inside"}).encode(), "application/json"
		self.send_response(200)
		self.send_header("Content-Type", kind)
		self.send_header("Content-Length", str(len(body)))
		self.end_headers()
		if self.command != "HEAD":
			self.wfile.write(body)

	do_GET = do_POST = do_PUT = do_HEAD = _answer

	def log_message(self, *args):
		pass


class TestOutboundRequestsReachPublicServersOnly(FrappeTestCase):
	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		cls.server = ThreadingHTTPServer(("127.0.0.1", 0), _Inside)
		cls.port = cls.server.server_address[1]
		threading.Thread(target=cls.server.serve_forever, daemon=True).start()

	@classmethod
	def tearDownClass(cls):
		cls.server.shutdown()
		cls.server.server_close()
		super().tearDownClass()

	def setUp(self):
		_Inside.hits.clear()
		self.inside = f"http://127.0.0.1:{self.port}"

	def assert_nothing_reached_inside(self):
		self.assertEqual(_Inside.hits, [])

	def webhook(self, request_url, name=PREFIX, **fields):
		webhook = frappe.get_doc(
			{
				"doctype": "Webhook",
				"name": name,
				"webhook_doctype": "Note",
				"webhook_docevent": "on_update",
				"enabled": 0,
				"request_url": request_url,
				"request_method": "POST",
				"request_structure": "JSON",
				"webhook_json": '{"name": "{{ doc.name }}"}',
				**fields,
			}
		)
		self.addCleanup(frappe.db.delete, "Webhook Request Log", {"webhook": ("like", f"{PREFIX}%")})
		self.addCleanup(frappe.db.delete, "Webhook", {"name": ("like", f"{PREFIX}%")})
		return webhook

	def test_a_webhook_to_an_internal_address_is_refused_when_saved(self):
		addresses = (
			f"{self.inside}/hook",
			"http://169.254.169.254/latest/meta-data/",
			"http://localhost/hook",
		)
		for number, address in enumerate(addresses):
			with self.subTest(address=address), self.assertRaises(frappe.ValidationError):
				self.webhook(address, name=f"{PREFIX} {number}").insert(ignore_permissions=True)

	def test_a_webhook_to_an_internal_address_is_never_sent(self):
		"""Its address can be dynamic: the check when it is saved does not see it, the connection does."""
		from frappe.integrations.doctype.webhook.webhook import enqueue_webhook

		host = "{{ '127.0.0.1' }}"
		webhook = self.webhook(f"http://{host}:{self.port}/hook", is_dynamic_url=1).insert(
			ignore_permissions=True
		)
		note = frappe.get_doc({"doctype": "Note", "name": "note-of-the-test", "title": PREFIX})

		enqueue_webhook(note, {"name": webhook.name})

		self.assert_nothing_reached_inside()
		logs = frappe.get_all("Webhook Request Log", {"webhook": PREFIX}, ["url", "response", "error"])
		self.assertEqual(len(logs), 1)  # logged once, not retried
		self.assertIn("does not lead to a public server", logs[0].error)
		self.assertFalse(logs[0].response)

	def test_a_server_script_reaches_no_internal_address(self):
		from frappe.utils.safe_exec import safe_exec

		scripts = (
			f'frappe.make_get_request("{self.inside}/a")',
			f'frappe.make_post_request("{self.inside}/a", data={{"x": 1}})',
			f'frappe.make_get_request("{self.inside}/a", public_only=False)',
			f'FrappeClient("{self.inside}", api_key="k", api_secret="s").get_list("ToDo")',
		)
		with patch("frappe.utils.safe_exec.is_safe_exec_enabled", return_value=True):
			for script in scripts:
				with self.subTest(script=script), self.assertRaises(frappe.ValidationError):
					safe_exec(script)
		self.assert_nothing_reached_inside()

	def test_a_name_that_answers_public_then_private_reaches_nothing(self):
		"""DNS rebinding: the restricted Jinja set checked the name once, the request resolved it again."""
		from frappe.utils.safe_exec import make_safe_get_request

		real = socket.getaddrinfo
		answers = []

		def rebinding(host, port, *args, **kwargs):
			if host != "rebind.test":
				return real(host, port, *args, **kwargs)
			answers.append(host)
			address = PUBLIC_ANSWER if len(answers) == 1 else "127.0.0.1"
			return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port or 0))]

		with patch("socket.getaddrinfo", side_effect=rebinding):
			with self.assertRaises(frappe.ValidationError):
				make_safe_get_request(f"http://rebind.test:{self.port}/meta")
		self.assertGreaterEqual(len(answers), 2)
		self.assert_nothing_reached_inside()

	def test_a_remote_image_at_an_internal_address_is_not_fetched(self):
		file = frappe.get_doc({"doctype": "File", "file_url": f"{self.inside}/files/{IMAGE_NAME}.png"})
		self.addCleanup(self.remove_public_file, f"{IMAGE_NAME}_small.png")

		self.assertIsNone(file.make_thumbnail(set_as_thumbnail=False))
		self.assert_nothing_reached_inside()

	def test_the_sites_own_public_image_still_gets_its_thumbnail(self):
		"""Its absolute address leads to loopback on the server: it is read from the disk, not over HTTP."""
		path = frappe.get_site_path("public", "files", f"{IMAGE_NAME}.png")
		with open(path, "wb") as f:
			f.write(_png())
		self.addCleanup(self.remove_public_file, f"{IMAGE_NAME}.png")
		self.addCleanup(self.remove_public_file, f"{IMAGE_NAME}_small.png")
		file = frappe.get_doc(
			{"doctype": "File", "file_url": frappe.utils.get_url(f"/files/{IMAGE_NAME}.png")}
		)

		self.assertEqual(file.make_thumbnail(set_as_thumbnail=False), f"/files/{IMAGE_NAME}_small.png")
		self.assertTrue(os.path.exists(frappe.get_site_path("public", "files", f"{IMAGE_NAME}_small.png")))
		self.assert_nothing_reached_inside()

	def remove_public_file(self, name):
		path = frappe.get_site_path("public", "files", name)
		if os.path.exists(path):
			os.remove(path)

	def test_a_connected_app_reads_no_internal_address(self):
		app = frappe.get_doc(
			{
				"doctype": "Connected App",
				"provider_name": PREFIX,
				"openid_configuration": f"{self.inside}/.well-known/openid-configuration",
			}
		)
		with self.assertRaises(frappe.ValidationError):
			app.get_openid_configuration()
		self.assert_nothing_reached_inside()

	def test_a_slack_hook_to_an_internal_address_is_never_sent(self):
		from frappe.integrations.doctype.slack_webhook_url.slack_webhook_url import send_slack_message

		hook = frappe.get_doc(
			{"doctype": "Slack Webhook URL", "webhook_name": PREFIX, "webhook_url": f"{self.inside}/slack"}
		).insert(ignore_permissions=True)
		self.addCleanup(frappe.db.delete, "Slack Webhook URL", {"name": hook.name})

		self.assertEqual(send_slack_message(hook.name, "Hello", "ToDo", "x"), "error")
		self.assert_nothing_reached_inside()

	def test_what_is_public(self):
		from frappe.utils.public_request import is_public_address

		for address in (PUBLIC_ANSWER, "1.1.1.1", "2606:4700:4700::1111"):
			self.assertTrue(is_public_address(address), address)
		for address in (
			"127.0.0.1",
			"127.0.1.1",
			"10.1.2.3",
			"172.16.0.1",
			"192.168.1.1",
			"169.254.169.254",
			"100.64.0.1",
			"0.0.0.0",
			"::1",
			"fd00::1",
			"fe80::1%eth0",
			"fec0::1",
			"::ffff:127.0.0.1",
			"64:ff9b::7f00:1",
			"::7f00:1",
			"not an address",
		):
			self.assertFalse(is_public_address(address), address)

	def test_a_public_server_is_reached_at_the_address_that_was_checked(self):
		"""The connection goes to the address the check accepted, and the name stays in the Host header."""
		from frappe.utils.public_request import public_session

		real = socket.getaddrinfo

		def answer(host, port, *args, **kwargs):
			if host != "allowed.test":
				return real(host, port, *args, **kwargs)
			return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))]

		with (
			patch("socket.getaddrinfo", side_effect=answer),
			patch("frappe.utils.public_request.is_public_address", return_value=True),
		):
			response = public_session().get(f"http://allowed.test:{self.port}/ok", timeout=5)
		self.assertEqual(response.json(), {"message": "inside"})
		self.assertEqual(_Inside.hits, [("GET", "/ok", f"allowed.test:{self.port}")])
