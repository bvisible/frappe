# Copyright (c) 2018, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE
# //// Neoffice — needed for the new Chrome-path CDP wait_for_event tests below (3a34694 "fix(pdf): one way to wait for a CDP event, and the first tests of the chrome path")
import asyncio
import io

from pypdf import PdfReader
from pypdf.actions import JavaScript

import frappe
import frappe.utils.pdf as pdfgen
from frappe.core.doctype.file.test_file import make_test_image_file
from frappe.tests import IntegrationTestCase


def blank_pdf() -> bytes:
	from pypdf import PdfWriter

	writer = PdfWriter()
	writer.add_blank_page(width=72, height=72)
	stream = io.BytesIO()
	writer.write(stream)
	return stream.getvalue()


def record_print(**kwargs):
	pass


def pdf_with_document_level_js() -> bytes:
	from pypdf import PdfWriter

	writer = PdfWriter()
	writer.add_blank_page(width=72, height=72)
	writer.add_open_action(JavaScript("app.alert('hello from pdf');"))
	stream = io.BytesIO()
	writer.write(stream)
	return stream.getvalue()


def pdf_with_page_level_js() -> bytes:
	from pypdf import PdfWriter
	from pypdf.generic import DictionaryObject, NameObject, TextStringObject

	writer = PdfWriter()
	writer.add_blank_page(width=72, height=72)
	action = DictionaryObject(
		{
			NameObject("/S"): NameObject("/JavaScript"),
			NameObject("/JS"): TextStringObject("app.alert('hello from page');"),
		}
	)
	writer.pages[0][NameObject("/AA")] = DictionaryObject({NameObject("/O"): writer._add_object(action)})
	stream = io.BytesIO()
	writer.write(stream)
	return stream.getvalue()


def encrypted_pdf_with_js() -> bytes:
	from pypdf import PdfWriter

	writer = PdfWriter()
	writer.add_blank_page(width=72, height=72)
	writer.add_open_action(JavaScript("app.alert('hello from encrypted');"))
	writer.encrypt("frappe")
	stream = io.BytesIO()
	writer.write(stream)
	return stream.getvalue()


def js_reachable_without_resolving_indirects(content: bytes) -> bool:
	reader = PdfReader(io.BytesIO(content))

	def walk(obj):
		if isinstance(obj, dict):
			for key, value in obj.items():
				if key == "/Parent":
					continue
				if key in ("/JS", "/JavaScript"):
					return True
				if walk(value):
					return True
		elif isinstance(obj, list):
			for item in obj:
				if walk(item):
					return True
		return False

	if walk(reader.trailer.get("/Root", {})):
		return True
	return any(walk(page) for page in reader.pages)


class TestPdf(IntegrationTestCase):
	@property
	def html(self):
		return """<style>
			.print-format {
			 margin-top: 0mm;
			 margin-left: 10mm;
			 margin-right: 0mm;
			}
			</style>
			<p>This is a test html snippet</p>
			<div class="more-info">
				<a href="http://test.com">Test link 1</a>
				<a href="/about">Test link 2</a>
				<a href="login">Test link 3</a>
				<img src="/assets/frappe/test.jpg">
			</div>
			<div style="background-image: url('/assets/frappe/bg.jpg')">
				Please mail us at <a href="mailto:test@example.com">email</a>
			</div>"""

	def runTest(self):
		self.test_read_options_from_html()

	def test_read_options_from_html(self):
		_, html_options = pdfgen.read_options_from_html(self.html)
		self.assertTrue(html_options["margin-top"] == "0")
		self.assertTrue(html_options["margin-left"] == "10mm")
		self.assertTrue(html_options["margin-right"] == "0")

		html_1 = """<style>
			.print-format {
				margin-top: 0mm;
				margin-left: 10mm;
			}
			.print-format .more-info {
				margin-right: 15mm;
			}
			.print-format, .more-info {
				margin-bottom: 20mm;
			}
			</style>
			<div class="more-info">Hello</div>
		"""
		_, options = pdfgen.read_options_from_html(html_1)

		self.assertTrue(options["margin-top"] == "0")
		self.assertTrue(options["margin-left"] == "10mm")
		self.assertTrue(options["margin-bottom"] == "20mm")
		# margin-right was for .more-info (child of .print-format)
		# so it should not be extracted into options
		self.assertFalse(options.get("margin-right"))

	def test_empty_style(self):
		html = """<style></style>
			<div class="more-info">Hello</div>
		"""
		_, options = pdfgen.read_options_from_html(html)
		self.assertTrue(options)

	def test_pdf_encryption(self):
		password = "qwe"
		pdf = pdfgen.get_pdf(self.html, options={"password": password})
		reader = PdfReader(io.BytesIO(pdf))
		self.assertTrue(reader.is_encrypted)
		self.assertTrue(reader.decrypt(password))

	def test_links_are_clickable_where_they_print_with_header_and_footer(self):
		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		pdf = pdfgen.get_chrome_pdf(
			print_format=None,
			html='<div id="header-html"><a href="https://example.com/brochure">Brochure</a></div>'
			'<a href="https://example.com/manual">Manual</a>'
			'<div id="footer-html"><b>BOTTOM</b></div>',
			options={},
			output=None,
			pdf_generator="chrome",
		)
		page = PdfReader(io.BytesIO(pdf)).pages[0]
		baselines = {}

		def record_baseline(text, cm, tm, *_):
			baselines[text.strip()] = tm[4] * cm[1] + tm[5] * cm[3] + cm[5]

		page.extract_text(visitor_text=record_baseline)
		self.assertEqual(len(page["/Annots"]), 2)
		for annotation in page["/Annots"]:
			annotation = annotation.get_object()
			text = annotation["/A"]["/URI"].rsplit("/", 1)[1].title()
			_, bottom, _, top = annotation["/Rect"]
			self.assertGreaterEqual(baselines[text], bottom, text)
			self.assertLessEqual(baselines[text], top, text)

	def test_chromium_left_behind_by_a_dead_worker_is_reaped(self):
		import os
		import signal
		import subprocess
		import time

		import psutil

		from frappe.utils.pdf_generator.chrome_pdf_generator import ChromePDFGenerator
		from frappe.utils.print_utils import find_or_download_chromium_executable

		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		chromium = os.path.realpath(find_or_download_chromium_executable())
		if not chromium.startswith(
			os.path.join(os.path.realpath(frappe.utils.get_bench_path()), "chromium", "")
		):
			self.skipTest(
				"Only the Chromium downloaded into the bench is reaped when its parent is not pid 1"
			)
		# Not ppid 1: a desktop session reparents orphans to `systemd --user`.
		holder = subprocess.Popen(
			["sh", "-c", '"$0" --headless --no-sandbox --remote-debugging-port=0 & wait', chromium],
			stdout=subprocess.DEVNULL,
			stderr=subprocess.DEVNULL,
			start_new_session=True,
		)
		self.addCleanup(holder.wait)
		self.addCleanup(lambda: holder.poll() is None and os.killpg(holder.pid, signal.SIGKILL))
		deadline = time.monotonic() + 10
		while (
			not (orphans := [p for p in psutil.Process(holder.pid).children() if p.exe() == chromium])
			and time.monotonic() < deadline
		):
			time.sleep(0.05)
		self.assertTrue(orphans)

		generator = ChromePDFGenerator()
		generator._close_browser()

		_, alive = psutil.wait_procs(orphans, timeout=5)
		self.assertFalse(alive)

	def test_bulk_pdf_bookmarks_each_document(self):
		from frappe.utils.print_format import _download_multi_pdf

		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		names = [
			frappe.get_doc({"doctype": "ToDo", "description": description}).insert().name
			for description in ("Call Northwind Traders", "Follow up with Litware")
		]

		_download_multi_pdf("ToDo", frappe.as_json(names))

		reader = PdfReader(io.BytesIO(frappe.local.response.filecontent))
		self.assertEqual(
			[(item.title, reader.get_destination_page_number(item)) for item in reader.outline],
			[(names[0], 0), (names[1], 1)],
		)

	def test_bulk_pdf_by_doctype_skips_a_deleted_document(self):
		from frappe.utils.print_format import _download_multi_pdf

		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		todo = frappe.get_doc({"doctype": "ToDo", "description": "Call Northwind Traders"}).insert()
		deleted = frappe.get_doc({"doctype": "ToDo", "description": "Follow up with Litware"}).insert()
		deleted.delete()
		task_id = frappe.generate_hash()

		_download_multi_pdf({"ToDo": [todo.name, deleted.name]}, "ToDo", task_id=task_id)

		file = frappe.get_doc("File", {"file_name": f"ToDo_{task_id}.pdf"})
		self.assertEqual(len(PdfReader(io.BytesIO(file.get_content())).pages), 1)

	def test_pdf_renders_while_another_render_has_a_tab_open(self):
		from frappe.utils.pdf import get_host_url
		from frappe.utils.pdf_generator.cdp_connection import CDPSocketClient
		from frappe.utils.pdf_generator.chrome_pdf_generator import ChromePDFGenerator
		from frappe.utils.pdf_generator.page import Page

		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		generator = ChromePDFGenerator()
		if not generator._devtools_url:
			generator._set_devtools_url()
		self.addCleanup(generator._close_browser)
		generator.add_browser("other-render")
		self.addCleanup(generator.remove_browser, "other-render")
		session = CDPSocketClient(generator._devtools_url)
		session.connect()
		self.addCleanup(session.disconnect)
		context, _error = session.send("Target.createBrowserContext", {"disposeOnDetach": True})
		page = Page(session, context["browserContextId"], "body")
		page.set_tab_url(get_host_url())
		page.wait_for_navigate()

		pdf = pdfgen.get_chrome_pdf(None, "<p>body text</p>", {}, None, pdf_generator="chrome")
		self.assertIn("body text", PdfReader(io.BytesIO(pdf)).pages[0].extract_text())

	def test_pdf_browser_has_no_network_of_its_own(self):
		import socket
		from unittest.mock import patch

		server = socket.create_server(("127.0.0.1", 0))
		server.settimeout(1)
		self.addCleanup(server.close)
		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")

		with patch("frappe.utils.pdf_generator.page.allows_internal_print_urls", return_value=False):
			pdfgen.get_chrome_pdf(
				None,
				f'<script>new WebSocket("ws://127.0.0.1:{server.getsockname()[1]}")</script><p>row</p>',
				{},
				None,
				pdf_generator="chrome",
			)
		with self.assertRaises(TimeoutError):
			server.accept()

	def test_pages_merged_with_header_and_footer_are_compressed(self):
		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		pdf = pdfgen.get_chrome_pdf(
			None,
			'<div id="header-html"><b>TOP</b></div><p>body text</p><div id="footer-html"><b>BOTTOM</b></div>',
			{},
			None,
			pdf_generator="chrome",
		)
		contents = PdfReader(io.BytesIO(pdf)).pages[0]["/Contents"]
		self.assertEqual(contents.get("/Filter"), "/FlateDecode")

	def test_footer_is_measured_at_the_width_it_prints(self):
		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		block = '<span style="display: inline-block; width: 380px; height: 40px"></span>'
		footer = (
			f'<div id="footer-html">{block}{block}'
			'<p>Page <span class="page"></span> of <span class="topage"></span></p></div>'
		)
		pdf = pdfgen.get_chrome_pdf(None, "<p>row</p>" * 120 + footer, {}, None, pdf_generator="chrome")
		pages = PdfReader(io.BytesIO(pdf)).pages
		self.assertGreater(len(pages), 1)
		for number, page in enumerate(pages, start=1):
			self.assertIn(f"Page {number} of {len(pages)}", page.extract_text())

	def test_footer_visible_last_page_prints_on_last_page_only(self):
		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		html = (
			"<p>row</p>" * 120 + '<div id="footer-html"><p class="visible-last-page">Grand Total</p>'
			'<p>Page <span class="page"></span> of <span class="topage"></span></p></div>'
		)
		renderers = {"chrome": pdfgen.get_chrome_pdf, "PlutoPrint": pdfgen.get_plutoprint_pdf}
		for pdf_generator, render in renderers.items():
			with self.subTest(pdf_generator=pdf_generator):
				pdf = render(None, html, {}, None, pdf_generator=pdf_generator)
				texts = [page.extract_text() for page in PdfReader(io.BytesIO(pdf)).pages]
				self.assertGreater(len(texts), 1)
				self.assertNotIn("Grand Total", "".join(texts[:-1]))
				self.assertIn("Grand Total", texts[-1])

	def _builder_format(self):
		import json

		layout = {
			"sections": [
				{
					"label": "Details",
					"columns": [
						{
							"label": "",
							"fields": [
								{"fieldtype": "Data", "fieldname": "description", "label": "Description"}
							],
						}
					],
				}
			],
			"header": {"columns": [{"label": "", "fields": []}]},
			"footer": {"columns": [{"label": "", "fields": []}]},
		}
		print_format = frappe.get_doc(
			{
				"doctype": "Print Format",
				"name": f"_Test Print Hook {frappe.generate_hash(length=6)}",
				"doc_type": "ToDo",
				"print_format_builder_beta": 1,
				"standard": "No",
				"format_data": json.dumps(layout),
			}
		).insert(ignore_permissions=True)
		self.addCleanup(print_format.delete, ignore_permissions=True)
		return print_format

	def _assert_print_hook_and_access_log(self, print_with):
		from unittest.mock import patch

		get_hooks = frappe.get_hooks
		calls = []

		def hooks(hook=None, *args, **kwargs):
			if hook == "on_print_pdf":
				return ["frappe.tests.test_pdf.record_print"]
			return get_hooks(hook, *args, **kwargs)

		print_format = self._builder_format()
		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		todo = frappe.get_doc({"doctype": "ToDo", "description": "print hook"}).insert()

		with (
			patch.object(frappe, "get_hooks", side_effect=hooks),
			patch("frappe.tests.test_pdf.record_print", side_effect=lambda **kw: calls.append(kw)),
			patch(
				"frappe.utils.print_format_generator.PrintFormatGenerator.render_pdf",
				return_value=blank_pdf(),
			),
		):
			print_with(todo, print_format)

		self.assertEqual(calls, [{"doctype": "ToDo", "name": todo.name, "print_format": print_format.name}])
		self.assertTrue(
			frappe.db.exists(
				"Access Log", {"reference_document": todo.name, "page": f"Print Format: {print_format.name}"}
			)
		)

	def test_emailed_builder_print_runs_the_hook_and_access_log(self):
		self._assert_print_hook_and_access_log(
			lambda todo, print_format: frappe.attach_print("ToDo", todo.name, print_format=print_format.name)
		)

	def test_bulk_builder_print_runs_the_hook_and_access_log(self):
		from frappe.utils.print_format import _download_multi_pdf

		self._assert_print_hook_and_access_log(
			lambda todo, print_format: _download_multi_pdf(
				"ToDo", frappe.as_json([todo.name]), format=print_format.name
			)
		)

	def test_bulk_pdf_lists_the_documents_it_could_not_print(self):
		from unittest.mock import ANY, patch

		from frappe.utils.print_format import _download_multi_pdf

		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		todo = frappe.get_doc({"doctype": "ToDo", "description": "Call Northwind Traders"}).insert()
		deleted = frappe.get_doc({"doctype": "ToDo", "description": "Follow up with Litware"}).insert()
		deleted.delete()

		with patch.object(frappe, "publish_realtime") as publish_realtime:
			_download_multi_pdf("ToDo", frappe.as_json([todo.name, deleted.name]))

		publish_realtime.assert_called_with(event="msgprint", message=ANY)
		self.assertIn(deleted.name, publish_realtime.call_args.kwargs["message"].message[0])

	def test_smart_shrinking_is_opt_in(self):
		from unittest.mock import patch

		captured = {}

		def capture_options(html, options=None, verbose=True):
			captured.clear()
			captured.update(options or {})
			return blank_pdf()

		with (
			patch.object(pdfgen.pdfkit, "from_string", side_effect=capture_options),
			patch.object(pdfgen, "get_wkhtmltopdf_version", return_value="0.12.6"),
		):
			pdfgen.get_pdf(self.html)
			self.assertIn("disable-smart-shrinking", captured)

			pdfgen.get_pdf(self.html, smart_shrinking=True)
			self.assertNotIn("disable-smart-shrinking", captured)

	def test_on_print_pdf_hook_runs_for_builder_downloads(self):
		from unittest.mock import patch

		from frappe.utils.print_format_generator import download_pdf

		get_hooks = frappe.get_hooks
		calls = []

		def hooks(hook=None, *args, **kwargs):
			if hook == "on_print_pdf":
				return ["frappe.tests.test_pdf.record_print"]
			return get_hooks(hook, *args, **kwargs)

		print_format = frappe.get_doc(
			{
				"doctype": "Print Format",
				"name": "_Test Builder Format",
				"doc_type": "ToDo",
				"standard": "No",
				"print_format_builder_beta": 1,
			}
		).insert()
		self.addCleanup(print_format.delete)
		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		todo = frappe.get_doc({"doctype": "ToDo", "description": "print hook"}).insert()

		with (
			patch.object(frappe, "get_hooks", side_effect=hooks),
			patch("frappe.tests.test_pdf.record_print", side_effect=lambda **kw: calls.append(kw)),
		):
			download_pdf("ToDo", todo.name, print_format=print_format.name)

		self.assertEqual(calls, [{"doctype": "ToDo", "name": todo.name, "print_format": print_format.name}])

	def test_report_pdf_is_scaled_to_fit_the_page(self):
		from unittest.mock import patch

		from frappe.utils import print_format

		with patch.object(print_format, "get_pdf", return_value=blank_pdf()) as get_report_pdf:
			print_format.report_to_pdf("<table><tr><td>a wide report</td></tr></table>")

		self.assertTrue(get_report_pdf.call_args.kwargs["smart_shrinking"])

	def test_network_print_raises_the_pdf_generation_error(self):
		import sys
		from unittest.mock import MagicMock, patch

		from frappe.utils import print_format

		printer = frappe.get_doc(
			doctype="Network Printer Settings",
			name="Office Printer",
			server_ip="localhost",
			port=631,
			printer_name="Office Printer",
		).insert()
		cups = MagicMock(IPPError=type("IPPError", (Exception,), {}))
		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")

		with (
			patch.dict(sys.modules, {"cups": cups}),
			patch.object(frappe, "get_print", side_effect=ConnectionRefusedError),
			self.assertRaises(ConnectionRefusedError),
		):
			print_format.print_by_server("User", "test@example.com", printer.name)

	def test_print_styles_are_read_without_fetching_css_imports(self):
		import threading
		from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

		requested = []

		class StylesheetHandler(BaseHTTPRequestHandler):
			def do_GET(self):
				requested.append(self.path)

		server = ThreadingHTTPServer(("127.0.0.1", 0), StylesheetHandler)
		threading.Thread(target=server.serve_forever, daemon=True).start()
		self.addCleanup(server.server_close)
		self.addCleanup(server.shutdown)
		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")

		pdfgen.read_options_from_html(
			f'<style>@import url("http://127.0.0.1:{server.server_port}/print.css");</style><p>row</p>'
		)
		self.assertEqual(requested, [])

	def test_pdf_loads_external_images_only_from_allowed_hosts(self):
		import threading
		from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
		from unittest.mock import patch

		requested = []

		class ImageHandler(BaseHTTPRequestHandler):
			def do_GET(self):
				requested.append(self.path)
				self.send_response(404)
				self.end_headers()

			def log_message(self, *args):
				pass

		server = ThreadingHTTPServer(("127.0.0.1", 0), ImageHandler)
		threading.Thread(target=server.serve_forever, daemon=True).start()
		self.addCleanup(server.server_close)
		self.addCleanup(server.shutdown)
		image = f"http://127.0.0.1:{server.server_port}"
		html = f'<img src="{image}/qr.png">'

		with (
			self.set_user("test@example.com"),
			patch.dict(frappe.conf, {"host_name": "http://site.example.com", "domains": []}),
		):
			with patch.dict(frappe.conf, {"pdf_allowed_hosts": ["other.example.com"]}):
				self.assertTrue(pdfgen.get_pdf(html))
			self.assertEqual(requested, [])

			with patch.dict(frappe.conf, {"pdf_allowed_hosts": [image]}):
				self.assertTrue(pdfgen.get_pdf(html))
			self.assertIn("/qr.png", requested)

	def test_pdf_allowed_hosts_must_be_a_list_of_strings(self):
		from unittest.mock import patch

		for value in ("qr.example.com", ["qr.example.com", None]):
			with self.subTest(value=value), patch.dict(frappe.conf, {"pdf_allowed_hosts": value}):
				self.assertRaisesRegex(
					frappe.ValidationError, "pdf_allowed_hosts", pdfgen.get_pdf, "<p>Invoice</p>"
				)

	def test_pdf_generation_as_a_user(self):
		frappe.set_user("Administrator")
		pdf = pdfgen.get_pdf(self.html)
		self.assertTrue(pdf)

	def test_private_images_in_pdf(self):
		with make_test_image_file(private=True) as file:
			html = f""" <div>
				<img src="{file.file_url}" class='responsive'>
				<img src="{file.unique_url}" class='responsive'>
			</div>
			"""

			pdf = pdfgen.get_pdf(html)

		# If image was actually retrieved then size will be  in few kbs, else bytes.
		self.assertGreaterEqual(len(pdf), 10_000)

	def test_inline_private_image_with_encoded_url(self):
		with open(frappe.get_app_path("frappe", "tests/data/sample_image_for_optimization.jpg"), "rb") as f:
			content = f.read()

		file = frappe.get_doc(
			doctype="File", file_name="my image.jpg", content=content, is_private=1
		).insert()
		self.addCleanup(file.delete)

		html = pdfgen.inline_private_images(f'<img src="{file.unique_url}">')
		self.assertIn('src="data:image/jpeg;base64,', html)

	def test_pdf_contains_js_detects_document_level_js(self):
		content = pdf_with_document_level_js()
		self.assertFalse(js_reachable_without_resolving_indirects(content))
		self.assertTrue(pdfgen.pdf_contains_js(content))

	def test_pdf_contains_js_detects_page_level_js(self):
		content = pdf_with_page_level_js()
		self.assertFalse(js_reachable_without_resolving_indirects(content))
		self.assertTrue(pdfgen.pdf_contains_js(content))

	def test_pdf_contains_js_false_for_clean_pdf(self):
		self.assertFalse(pdfgen.pdf_contains_js(blank_pdf()))

	def test_pdf_contains_js_does_not_raise_on_encrypted_pdf(self):
		self.assertFalse(pdfgen.pdf_contains_js(encrypted_pdf_with_js()))

	def test_print_format_margin_without_a_length_is_ignored(self):
		from types import SimpleNamespace

		from bs4 import BeautifulSoup

		from frappe.utils.pdf_generator.browser import Browser

		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		browser = Browser.__new__(Browser)
		browser.is_print_designer = False
		browser.print_format = None
		browser.options = {"page-size": "A4"}
		browser.soup = BeautifulSoup("<style>.print-format { margin-left: auto; }</style>", "html5lib")
		browser.body_page = SimpleNamespace(options={})
		browser.header_page = browser.footer_page = None
		browser.prepare_options_for_pdf()

		self.assertAlmostEqual(browser.body_page.options["marginLeft"], 15 / 25.4, delta=0.01)

	def test_landscape_orientation_swaps_paper_size(self):
		from types import SimpleNamespace

		from bs4 import BeautifulSoup

		from frappe.utils.pdf_generator.browser import Browser

		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		for orientation in ("Landscape", "landscape"):
			browser = Browser.__new__(Browser)
			browser.is_print_designer = False
			browser.print_format = None
			browser.options = {"page-size": "A4", "orientation": orientation}
			browser.soup = BeautifulSoup("", "html5lib")
			browser.body_page = SimpleNamespace(options={})
			browser.header_page = browser.footer_page = None
			browser.prepare_options_for_pdf()

			self.assertAlmostEqual(browser.body_page.options["paperWidth"], 11.69, delta=0.05)
			self.assertAlmostEqual(browser.body_page.options["paperHeight"], 8.27, delta=0.05)

	def test_b5_page_size_is_portrait(self):
		from types import SimpleNamespace

		from bs4 import BeautifulSoup

		from frappe.utils.pdf_generator.browser import Browser

		self.addCleanup(frappe.set_user, "Administrator")
		frappe.set_user("test@example.com")
		browser = Browser.__new__(Browser)
		browser.is_print_designer = False
		browser.print_format = None
		browser.options = {"page-size": "B5"}
		browser.soup = BeautifulSoup("", "html5lib")
		browser.body_page = SimpleNamespace(options={})
		browser.header_page = browser.footer_page = None
		browser.prepare_options_for_pdf()

		self.assertAlmostEqual(browser.body_page.options["paperWidth"], 6.93, delta=0.05)
		self.assertAlmostEqual(browser.body_page.options["paperHeight"], 9.84, delta=0.05)


class TestChromeCdpReliability(IntegrationTestCase):
	"""Unit tests for CDP failure handling — no chromium process involved."""

	def make_client(self):
		from frappe.utils.pdf_generator.cdp_connection import CDPSocketClient

		client = CDPSocketClient("ws://never-connected")
		self.addCleanup(client.loop.close)
		return client

	def test_command_fails_when_the_connection_closes(self):
		from unittest.mock import AsyncMock

		client = self.make_client()
		client.connection = AsyncMock()
		client.connection.send.side_effect = lambda _: client.loop.create_task(client._listen())

		with self.assertRaisesRegex(ConnectionError, "connection closed"):
			client.send("Page.printToPDF", timeout=1)
		self.assertFalse(client.pending_messages)

	def test_send_times_out_when_chromium_never_responds(self):
		class FakeConnection:
			async def send(self, message):
				pass

		client = self.make_client()
		client.connection = FakeConnection()
		client.COMMAND_TIMEOUT = 0.05

		with self.assertRaisesRegex(TimeoutError, "did not respond"):
			client.loop.run_until_complete(client._send("Page.printToPDF"))
		self.assertFalse(client.pending_messages)


# //// Neoffice — added class (no upstream equivalent). The Chrome PDF generator had NO
# //// automated coverage at all, which is how the same defect shipped twice: a caller
# //// waits for a CDP event, asyncio.wait_for CANCELS the future on timeout, and the
# //// caller dereferences it anyway -> a bare CancelledError surfacing as an HTTP 500
# //// with asyncio in the traceback and no cause (#291, 2026-09-08).
# //// These tests need no Chromium: a future that never resolves is the whole fixture.
class TestChromePdfEventTimeouts(IntegrationTestCase):
	def _client(self):
		"""A CDP client that is never connected — __init__ opens no socket."""
		from frappe.utils.pdf_generator.cdp_connection import CDPSocketClient

		client = CDPSocketClient("ws://127.0.0.1:1/never-connected")
		self.addCleanup(asyncio.set_event_loop, None)
		self.addCleanup(client.loop.close)
		return client

	def test_wait_for_event_or_throw_reports_the_timeout_and_cleans_up(self):
		client = self._client()
		never_resolves = client.loop.create_future()
		dropped = []

		with self.assertRaises(frappe.ValidationError):
			client.wait_for_event_or_throw(
				never_resolves, timeout=0.01, cleanup=lambda: dropped.append("listener")
			)

		# asyncio.wait_for cancels the future it was waiting on — this IS the trap.
		self.assertTrue(never_resolves.cancelled())
		self.assertEqual(dropped, ["listener"], "cleanup must run before we raise")

	def test_get_pdf_stream_id_raises_a_message_not_a_cancelled_future(self):
		"""Regression for #291: latent path, but the same cancelled future."""
		from frappe.utils.pdf_generator.page import Page

		client = self._client()
		client.wait_for_event = lambda event, timeout=15: False  # the timed-out path

		cancelled = client.loop.create_future()
		cancelled.cancel()  # exactly what wait_for leaves behind

		page = Page.__new__(Page)  # no browser, no tab: only the wait path is under test
		page.session = client
		page.wait_for_pdf = cancelled

		# Without the guard this raises asyncio.CancelledError, which is not an Exception
		# subclass on 3.8+ and so escapes every handler up to the HTTP 500.
		with self.assertRaises(frappe.ValidationError):
			page.get_pdf_stream_id()


# //// Neoffice — added class (no upstream equivalent). The Chrome generator now inlines the private
# //// images as wkhtmltopdf does (get_chrome_pdf, neoffice-maintenance#1117): outside a web request
# //// its page has no session cookie, and a franking stamp, private because it carries the
# //// recipient's address, vanished from a PDF rendered by a background job. No Chromium here: the
# //// browser is a fake that keeps the HTML it is handed.
class TestChromePdfPrivateImages(IntegrationTestCase):
	def test_a_private_image_reaches_the_chrome_page_inline(self):
		from unittest.mock import Mock, patch

		handed = []

		class Browser:
			def __init__(self, generator, print_format, html, options):
				handed.append(html)

		with (
			make_test_image_file(private=True) as file,
			patch("frappe.utils.pdf_generator.browser.Browser", Browser),
			# since 16.68 the generator is taken and given back for each PDF
			patch(
				"frappe.utils.pdf_generator.chrome_pdf_generator.ChromePDFGenerator.acquire",
				return_value=(Mock(), None),
			),
			patch("frappe.utils.pdf_generator.pdf_merge.PDFTransformer"),
		):
			pdfgen.get_chrome_pdf(None, f'<div><img src="{file.file_url}"></div>', {}, None, "chrome")

		self.assertEqual(len(handed), 1)
		self.assertIn("data:image/", handed[0])
		self.assertNotIn("/private/files/", handed[0])


# //// Neoffice — added test for the adaptation of upstream 7277896261 (the Chrome PDF stream read in large chunks).
# //// 16: upstream reads 1 MB chunks itself and sets no message limit on the DevTools socket.
class TestChromePdfStreamChunks(IntegrationTestCase):
	"""The PDF Chromium draws is read from its stream in large chunks, whatever size it answers with, and a chunk
	never closes the websocket once Chromium has base64-encoded it."""

	def _page_that_answers(self, payload: bytes, at_most: int | None = None):
		import base64
		from unittest import mock

		calls = []

		def send(method, params=None):
			calls.append((method, params))
			if method == "IO.read":
				piece = payload[params["offset"] : params["offset"] + params["size"]]
				if at_most:
					piece = piece[:at_most]
				return {
					"data": base64.b64encode(piece).decode(),
					"base64Encoded": True,
					"eof": params["offset"] + len(piece) >= len(payload),
				}, None
			return {}, None

		return mock.Mock(send=send), calls

	def _read(self, page):
		from frappe.utils.pdf_generator.page import Page

		return Page.get_pdf_from_stream(page, "stream-1", raw=True)

	# //// Neoffice — added test: a 1 MB chunk closed the websocket on a PDF over 768 KB.
	def test_an_encoded_chunk_does_not_close_the_connection(self):
		"""An encoded 1 MB chunk is over the websockets library's default of 1 MiB a message: over it the
		connection closes (1009) and the print never answers (a dunning of 5.8 MB did)."""
		import websockets

		from frappe.utils.pdf_generator.cdp_connection import CDPSocketClient

		client = CDPSocketClient("ws://127.0.0.1:1/devtools/browser/x")
		message = "x" * (2 * 1024 * 1024)

		async def received():
			async def handler(connection):
				await connection.send(message)
				await connection.wait_closed()

			async with websockets.serve(handler, "127.0.0.1", 0) as server:
				port = server.sockets[0].getsockname()[1]
				client.websocket_url = f"ws://127.0.0.1:{port}/devtools/browser/x"
				await client._connect()
				try:
					return await client.connection.recv()
				finally:
					await client.connection.close()

		try:
			self.assertEqual(len(client.loop.run_until_complete(received())), len(message))
		finally:
			client.loop.close()
			asyncio.set_event_loop(None)

	def test_a_document_of_300_kb_is_read_in_one_round_trip(self):
		payload = bytes(range(256)) * 1200  # 300 KB
		page, calls = self._page_that_answers(payload)
		self.assertEqual(self._read(page), payload)
		reads = [params for method, params in calls if method == "IO.read"]
		self.assertEqual(len(reads), 1)
		self.assertEqual(reads[0]["size"], 1024 * 1024)
		self.assertEqual([m for m, _ in calls].count("IO.close"), 1)

	# //// Neoffice — added test: a PDF of several chunks.
	def test_a_large_document_is_read_chunk_by_chunk(self):
		payload = bytes(range(256)) * 9600  # 2.4 MB
		page, calls = self._page_that_answers(payload)
		self.assertEqual(self._read(page), payload)
		offsets = [params["offset"] for method, params in calls if method == "IO.read"]
		self.assertEqual(offsets, [0, 1024 * 1024, 2 * 1024 * 1024])

	def test_a_shorter_answer_moves_the_offset_by_what_came_back(self):
		payload = bytes(range(256)) * 1400  # 350 KB, answered 100 KB at a time
		page, calls = self._page_that_answers(payload, at_most=100 * 1024)
		self.assertEqual(self._read(page), payload)
		offsets = [params["offset"] for method, params in calls if method == "IO.read"]
		self.assertEqual(offsets, [0, 102400, 204800, 307200])

	def test_an_error_from_chromium_is_raised(self):
		from unittest import mock

		page = mock.Mock(send=lambda method, params=None: (None, "boom"))
		with self.assertRaises(RuntimeError):
			self._read(page)

	# //// Neoffice — added test: the first PDF of a machine, right after its Chromium was downloaded.
	def test_a_chromium_just_downloaded_can_be_run_whatever_its_folder_is_called(self):
		"""The archives do not name their folder and their program the same way, and a zip keeps no right to execute."""
		import os
		import tempfile
		import zipfile
		from unittest import mock

		from frappe.utils.print_utils import find_or_download_chromium_executable

		for folder, program in (
			("chrome-headless-shell-linux64", "chrome-headless-shell"),
			("chrome-linux", "headless_shell"),
		):
			archive = io.BytesIO()
			with zipfile.ZipFile(archive, "w") as content:
				content.writestr(f"{folder}/{program}", b"#!/bin/sh\n")
			answer = mock.MagicMock(headers={}, iter_content=lambda chunk_size: [archive.getvalue()])
			answer.__enter__.return_value = answer
			with (
				self.subTest(folder=folder),
				tempfile.TemporaryDirectory() as bench,
				mock.patch("frappe.utils.get_bench_path", return_value=bench),
				mock.patch("frappe.get_common_site_config", return_value=frappe._dict()),
				mock.patch("platform.system", return_value="Linux"),
				mock.patch("requests.get", return_value=answer),
			):
				executable = find_or_download_chromium_executable()
				self.assertEqual(executable, os.path.join(bench, "chromium", "chrome-linux", "headless_shell"))
				self.assertTrue(os.access(executable, os.X_OK))


# //// Neoffice — added test for the loopback DevTools socket, which no longer offers permessage-deflate (cdp_connection.py).
class TestChromePdfSocketCompression(IntegrationTestCase):
	"""Chromium on this machine is talked to without compression, one on another machine as the library does."""

	def test_a_chromium_on_this_machine_gets_no_compression(self):
		from frappe.utils.pdf_generator.cdp_connection import _compression_for

		for url in (
			"ws://127.0.0.1:9222/devtools/browser/abc",
			"ws://localhost:9222/devtools/browser/abc",
			"ws://[::1]:9222/devtools/browser/abc",
		):
			self.assertIsNone(_compression_for(url), url)

	def test_a_chromium_on_another_machine_keeps_the_library_default(self):
		from frappe.utils.pdf_generator.cdp_connection import _compression_for

		for url in (
			"ws://chromium.internal:9222/devtools/browser/abc",
			"wss://10.0.0.12:9222/devtools/browser/abc",
			"ws://127.0.0.1.example.com:9222/devtools/browser/abc",
		):
			self.assertEqual(_compression_for(url), "deflate", url)

	def test_the_client_asks_websockets_for_no_extension_on_loopback(self):
		"""Through the real library: a server that offers permessage-deflate (the library's default, as Chromium
		does) ends up with NO extension on the connection of the client."""
		import websockets

		from frappe.utils.pdf_generator.cdp_connection import CDPSocketClient

		client = CDPSocketClient(
			"ws://127.0.0.1:1/devtools/browser/x"
		)  # replaced below, once the port is known

		async def negotiated():
			async def handler(connection):
				await connection.wait_closed()

			async with websockets.serve(handler, "127.0.0.1", 0) as server:
				port = server.sockets[0].getsockname()[1]
				client.websocket_url = f"ws://127.0.0.1:{port}/devtools/browser/x"
				await client._connect()
				try:
					return [type(extension).__name__ for extension in client.connection.protocol.extensions]
				finally:
					await client.connection.close()

		try:
			self.assertEqual(client.loop.run_until_complete(negotiated()), [])
		finally:
			client.loop.close()
			asyncio.set_event_loop(None)


# //// Neoffice — added test: the shared Chromium is always up, the generator only waits for a restart and never starts it.
class TestChromePdfSharedChromiumIsAlwaysUp(IntegrationTestCase):
	def _generator(self):
		from frappe.utils.pdf_generator.chrome_pdf_generator import ChromePDFGenerator

		generator = object.__new__(ChromePDFGenerator)  # no __init__: it would read the site config
		generator._remote_port = 9222
		return generator

	def test_a_live_chromium_answers_at_once_without_sleeping(self):
		from unittest import mock

		generator = self._generator()
		with (
			mock.patch.object(generator, "fetch_devtools_url", return_value="ws://127.0.0.1:9222/x") as fetch,
			mock.patch("frappe.utils.pdf_generator.chrome_pdf_generator.time.sleep") as sleep,
		):
			self.assertEqual(generator._wait_for_shared_chromium(), "ws://127.0.0.1:9222/x")
		fetch.assert_called_once_with(9222)
		sleep.assert_not_called()

	def test_a_restart_in_progress_is_waited_for(self):
		from unittest import mock

		generator = self._generator()
		answers = [None, None, "ws://127.0.0.1:9222/after-restart"]
		with (
			mock.patch.object(generator, "fetch_devtools_url", side_effect=answers),
			mock.patch("frappe.utils.pdf_generator.chrome_pdf_generator.time.sleep"),
		):
			self.assertEqual(generator._wait_for_shared_chromium(), "ws://127.0.0.1:9222/after-restart")

	def test_a_chromium_that_is_down_is_never_started_from_here(self):
		"""The service used to be started through sudo on the first print after an idle stop. Nothing starts it
		now: systemd keeps it up, and a dead endpoint after 15 s is reported once."""
		from unittest import mock

		generator = self._generator()
		clock = iter(range(0, 1000, 5))  # every call to time.time() is 5 s later: the 15 s window ends fast
		with (
			mock.patch.object(generator, "fetch_devtools_url", return_value=None),
			mock.patch("frappe.utils.pdf_generator.chrome_pdf_generator.time.sleep"),
			mock.patch(
				"frappe.utils.pdf_generator.chrome_pdf_generator.time.time", side_effect=lambda: next(clock)
			),
			mock.patch("frappe.utils.pdf_generator.chrome_pdf_generator.subprocess.run") as run,
			mock.patch("frappe.utils.pdf_generator.chrome_pdf_generator.subprocess.Popen") as popen,
			mock.patch("frappe.log_error") as log_error,
		):
			self.assertIsNone(generator._wait_for_shared_chromium())
		run.assert_not_called()
		popen.assert_not_called()
		log_error.assert_called_once()

	def test_no_idle_stop_leftover_remains_in_the_generator(self):
		from frappe.utils.pdf_generator.chrome_pdf_generator import ChromePDFGenerator

		for gone in ("_touch_activity", "ACTIVITY_FILE", "_ensure_remote_service"):
			self.assertFalse(hasattr(ChromePDFGenerator, gone), gone)
