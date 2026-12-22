# //// Neoffice — added file (no upstream equivalent): a PDF engine loads the site and public servers only, never
# //// another address of the server or its network, and such an address never holds the render
# //// (neoffice-maintenance#3827).
import io
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address
from typing import ClassVar
from unittest.mock import patch

from pypdf import PdfReader

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import pdf_network_guard
from frappe.utils.pdf import get_pdf

SECRET = "INSIDE3827SECRET"
OWN = "OWNSITE3827PAGE"
SILENT_SECONDS = 20
# A render held by the silent server takes at least SILENT_SECONDS; a loaded CI machine can need 12 s for a
# cold Chrome start, so the bound sits at three quarters of the hold, not at half of it.


class _Inside(BaseHTTPRequestHandler):
	"""A server on loopback: what only the server reaches. It counts what reaches it."""

	hits: ClassVar[list] = []

	def do_GET(self):
		_Inside.hits.append(self.path)
		word = OWN if self.path.startswith("/own") else SECRET
		body = f"<html><body><p>{word}</p></body></html>".encode()
		self.send_response(200)
		self.send_header("Content-Type", "text/html")
		self.send_header("Content-Length", str(len(body)))
		self.end_headers()
		try:
			self.wfile.write(body)
		except BrokenPipeError:
			pass  # the engine gave up on this resource

	def log_message(self, *args):
		pass


class _Silent(BaseHTTPRequestHandler):
	"""A local address that accepts the connection and never answers."""

	def do_GET(self):
		time.sleep(SILENT_SECONDS)

	def log_message(self, *args):
		pass


def _serve(handler):
	server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
	server.daemon_threads = True
	threading.Thread(target=server.serve_forever, daemon=True).start()
	return server


def _text(pdf):
	return " ".join(page.extract_text() for page in PdfReader(io.BytesIO(pdf)).pages)


def _html(*addresses):
	"""A print whose frames show what the addresses answer."""
	frames = "".join(f'<iframe src="{address}" width="600" height="80"></iframe>' for address in addresses)
	return f"<html><body><p>Start of the print</p>{frames}</body></html>"


def _images(*addresses):
	"""A print with the images and the style sheets of a letter head at the addresses."""
	tags = "".join(
		f'<img src="{address}/logo.png"><link rel="stylesheet" href="{address}/style.css">'
		for address in addresses
	)
	return f"<html><head></head><body><p>Start of the print</p>{tags}</body></html>"


class TestPdfEnginesLoadTheSiteAndPublicServersOnly(FrappeTestCase):
	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		cls.inside = _serve(_Inside)
		cls.silent = _serve(_Silent)
		cls.port = cls.inside.server_address[1]

	@classmethod
	def tearDownClass(cls):
		for server in (cls.inside, cls.silent):
			server.shutdown()
			server.server_close()
		super().tearDownClass()

	def setUp(self):
		_Inside.hits.clear()

	def answer(self, names):
		"""Resolve the test names to loopback, in this process: the proxy resolves for wkhtmltopdf."""
		real = socket.getaddrinfo

		def getaddrinfo(host, port, *args, **kwargs):
			if host in names:
				return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))]
			return real(host, port, *args, **kwargs)

		return patch("socket.getaddrinfo", side_effect=getaddrinfo)

	def test_a_print_does_not_show_what_a_local_address_answers(self):
		"""A frame at a local address is never loaded nor printed. Frappe 16 goes on without a resource wkhtmltopdf could
		not reach (FrappePDFKit.handle_error), a frame included: the print is made, where 15 stopped it."""
		for address in (
			f"http://127.0.0.1:{self.port}/secret",
			f"http://localhost:{self.port}/secret",
			f"http://[::ffff:127.0.0.1]:{self.port}/secret",
		):
			with self.subTest(address=address):
				text = _text(get_pdf(_html(address)))

				self.assertIn("Start of the print", text)
				self.assertNotIn(SECRET, text)
		self.assertEqual(_Inside.hits, [])

	def test_a_letter_head_at_a_local_address_is_not_loaded_and_the_print_goes_on(self):
		addresses = (
			f"http://127.0.0.1:{self.port}",
			f"http://localhost:{self.port}",
			f"http://[::ffff:127.0.0.1]:{self.port}",
		)
		text = _text(get_pdf(_images(*addresses)))

		self.assertIn("Start of the print", text)
		self.assertEqual(_Inside.hits, [])

	def test_a_local_address_that_does_not_answer_does_not_hold_the_render(self):
		started = time.monotonic()
		text = _text(get_pdf(_images(f"http://127.0.0.1:{self.silent.server_address[1]}")))

		self.assertIn("Start of the print", text)
		self.assertLess(time.monotonic() - started, SILENT_SECONDS * 3 / 4)

	def test_the_sites_own_address_still_loads(self):
		site = ("own-site.test", frozenset({80, 443, self.port}))
		with (
			self.answer({"own-site.test"}),
			patch("frappe.utils.pdf_network_guard.own_site", return_value=site),
		):
			text = _text(get_pdf(_html(f"http://own-site.test:{self.port}/own")))

		self.assertIn(OWN, text)
		self.assertEqual(_Inside.hits, ["/own"])

	def test_another_port_of_the_sites_own_name_is_refused(self):
		"""The site's name leads to the server itself: only the ports it serves the site on are loaded."""
		site = ("own-site.test", frozenset({80, 443}))
		with (
			self.answer({"own-site.test"}),
			patch("frappe.utils.pdf_network_guard.own_site", return_value=site),
		):
			text = _text(get_pdf(_images(f"http://own-site.test:{self.port}")))

		self.assertIn("Start of the print", text)
		self.assertEqual(_Inside.hits, [])

	def test_a_public_server_still_loads(self):
		with (
			self.answer({"public-server.test"}),
			patch("frappe.utils.public_request.is_public_address", return_value=True),
			patch("frappe.utils.pdf_network_guard.is_public_address", return_value=True),
		):
			text = _text(get_pdf(_html(f"http://public-server.test:{self.port}/own")))

		self.assertIn(OWN, text)
		self.assertEqual(_Inside.hits, ["/own"])

	def test_the_engine_closes_first_when_the_server_closes_after_its_answer(self):
		"""wkhtmltopdf never ends when the server's close reaches it together with the end of the answer."""
		for engine_closes in (True, False):
			with self.subTest(engine_closes=engine_closes):
				engine, client = socket.socketpair()
				server, upstream = socket.socketpair()
				relay = threading.Thread(target=self.relay_and_close, args=(client, upstream), daemon=True)
				relay.start()
				server.sendall(b"the whole answer")
				server.close()

				engine.settimeout(10)
				self.assertEqual(engine.recv(1024), b"the whole answer")
				time.sleep(0.05)  # the engine reads what it received, then closes
				engine.setblocking(False)
				with self.assertRaises(BlockingIOError):
					engine.recv(1024)  # b"" here: the proxy closed under the engine
				if engine_closes:
					engine.close()
				relay.join(timeout=10)
				self.assertFalse(relay.is_alive(), "an engine that does not close holds the tunnel")
				engine.close()

	@staticmethod
	def relay_and_close(client, upstream):
		"""What the proxy does with a tunnel: relay, then close both ends."""
		pdf_network_guard._relay(client, upstream)
		client.close()
		upstream.close()

	def test_an_address_of_the_server_itself_is_not_public(self):
		"""A public address on the server's own interface reaches the server itself, past its firewall."""
		from frappe.utils import public_request

		self.assertTrue(public_request.is_public_address("8.8.8.8"))
		self.assertIn(ip_address("127.0.0.1"), public_request.server_addresses())
		with patch.object(
			public_request, "server_addresses", return_value=frozenset({ip_address("8.8.8.8")})
		):
			self.assertFalse(public_request.is_public_address("8.8.8.8"))
			self.assertFalse(public_request.is_public_address("::ffff:8.8.8.8"))

	def test_chrome_loads_no_local_address(self):
		"""Chrome sends what page.py does not serve from the site's files on to the proxy, which refuses at once."""
		from frappe.utils.pdf import get_chrome_pdf

		html = _images(
			f"http://127.0.0.1:{self.port}",
			f"http://localhost:{self.port}",
			f"http://127.0.0.1:{self.silent.server_address[1]}",
		)
		started = time.monotonic()
		get_chrome_pdf(None, html, {}, None, "chrome")

		self.assertEqual(_Inside.hits, [])
		self.assertLess(time.monotonic() - started, SILENT_SECONDS * 3 / 4)

	def test_chrome_still_loads_a_public_server(self):
		"""Chrome sends the name to the proxy, which resolves and checks it (here, in this process)."""
		from frappe.utils.pdf import get_chrome_pdf

		with (
			self.answer({"public-server.test"}),
			patch("frappe.utils.public_request.is_public_address", return_value=True),
			patch("frappe.utils.pdf_network_guard.is_public_address", return_value=True),
		):
			get_chrome_pdf(None, _images(f"http://public-server.test:{self.port}/own"), {}, None, "chrome")

		# Chrome may ask for a style sheet twice
		self.assertEqual(set(_Inside.hits), {"/own/logo.png", "/own/style.css"})
