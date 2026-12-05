# //// Neoffice — added file (no upstream equivalent in version-15): backport of the frappe
# //// develop (v16) Chrome PDF generator. Upstream lineage, cherry-picked with -x: 964dd6c034
# //// "feat: Chrome PDF generator" (ours c64ffb849d) + d834727728, 510669b64c, 5f99434f52,
# //// 4f365bfbf5, cb8ac9b14f, 849785b668, fcb40f71c4. Why: wkhtmltopdf (Qt WebKit, unmaintained
# //// since 2022) ignores display:flex/grid and keep-with-next in the Oslo print formats;
# //// headless Chromium over CDP renders them (ADR 2026-05-26, Obsidian
# //// Neoffice/Chrome-PDF-Generator/00-README). Opt-in per Print Format (pdf_generator="chrome").
# //// Neoffice-only changes on top of upstream (re-apply at the v16 merge):
# ////   515e83888c 2026-05-27 "feat(pdf): shared on-demand Chromium + repeating header/footer":
# ////     open() resolves the DevTools URL via generator.ensure_devtools_url() and retries once
# ////     on ConnectionRefusedError/OSError (the shared systemd Chromium may have restarted);
# ////     update_page_no.js is injected into <head> before it is captured (repeating letterhead
# ////     #header-html / "continued on next page" #footer-html with page numbers); the footer
# ////     paperHeight includes margin_bottom + a 3mm buffer (a fixed-height footer wrapper
# ////     spilled onto blank pages and misaligned the footer/body merge on 3+ page documents);
# ////     clone_and_update() calls split per print_designer vs .wrapper case.
# ////   (baea6650fd + dc4aebe7ed, 2026-05-26, preferCSSPageSize opt-in, cancel each other out.)
# //// v16 note: upstream keeps browser.py in pdf_generator/ but moved the generic Chromium
# //// stack to frappe/utils/chromium/ (182e127732, 2026-06-18) — diff against upstream rather
# //// than treating this file as new.
from typing import ClassVar

from bs4 import BeautifulSoup

import frappe
from frappe.utils.data import cint
from frappe.utils.pdf import get_host_url
from frappe.utils.print_utils import convert_uom, parse_float_and_unit


class Browser:
	def __init__(self, generator, print_format, html, options):
		self.is_print_designer = frappe.get_cached_value("Print Format", print_format, "print_designer")
		self.debug_mode = frappe.conf.developer_mode and bool(frappe.form_dict.get("pdf_debug"))
		self.browserID = frappe.utils.random_string(10)
		generator.add_browser(self.browserID)
		# //// Neoffice — the whole render is wrapped in try/except/finally below; upstream
		# //// ran it bare. Every step here can raise (a CDP event that never arrives, a
		# //// wedged Chromium, a render that outlives its timeout), and when it did, the
		# //// tabs already opened were never closed and the CDP socket was never
		# //// disconnected. Measured on one such instance (2026-09-08): 63 orphan
		# //// about:blank pages and 20 CLOSE-WAIT sockets to port 9222, with the gunicorn
		# //// workers holding them grown to 415 MB against a ~215 MB baseline elsewhere in
		# //// the fleet. That leak feeds itself — a heavier Chromium answers CDP events
		# //// more slowly, which times out more renders, which leaks more tabs — and it
		# //// took the instance from "slow" to HTTP 500 in one morning. The attributes are
		# //// pre-set to None so cleanup can run even if we fail before they are assigned.
		self.session = None
		self.body_page = None
		self.header_page = None
		self.footer_page = None
		try:
			# sets soup from html
			self.set_html(html)
			# sets wkhtmltopdf options
			self.set_options(options)
			# start cdp connection and create browser context ( kind of like new window / incognito mode)
			self.open(generator)
			# opens header and footer pages and sets content ( not waiting for it to load)
			self.prepare_header_footer()
			# opens body page and sets content and waits for it to finshing load
			self.setup_body_page()
			# prepare options as per chrome for pdf
			self.prepare_options_for_pdf()
			# generate header and footer pages if they are not dynamic ( first, odd, even, last)
			self.update_header_footer_page_pd()
			# if header and footer are not dynamic start generating pdf for them (non-blocking)
			self.try_async_header_footer_pdf()
			# now wait for page to load as we need DOM to generate pdf
			self.body_page.wait_for_set_content()
			self.body_pdf = self.body_page.generate_pdf(raw=not self.header_page and not self.footer_page)
			# //// Neoffice — see block marker above: page reset to None for cleanup
			if not self.debug_mode:
				self.body_page.close()
				self.body_page = None
			self.update_header_footer_page()

			if self.header_page:
				if not self.is_header_dynamic:
					self.header_pdf = self.header_page.get_pdf_from_stream(self.header_page.get_pdf_stream_id())
				else:
					self.header_pdf = self.header_page.generate_pdf()
				if not self.debug_mode:
					self.header_page.close()
					self.header_page = None

			# //// Neoffice — see block marker above: reindented into try, page reset to None
			if self.footer_page:
				if not self.is_footer_dynamic:
					self.footer_pdf = self.footer_page.get_pdf_from_stream(self.footer_page.get_pdf_stream_id())
				else:
					self.footer_pdf = self.footer_page.generate_pdf()
				if not self.debug_mode:
					self.footer_page.close()
					self.footer_page = None

			if not self.debug_mode:
				self.close()

			if self.debug_mode:
				generator.detach_debug_browser()
		except Exception:
			# //// Neoffice — close whatever is still open before the exception leaves this
			# //// frame. Debug mode keeps the tabs on purpose (that is the point of
			# //// pdf_debug), so only the socket is released there.
			if not self.debug_mode:
				self._close_open_pages()
			self.close()
			raise
		finally:
			# //// Neoffice — moved into finally: upstream only reached it on the happy path,
			# //// so a failed render left its id in the generator's browser set forever and
			# //// the shared Chromium was considered busy by the idle reaper.
			generator.remove_browser(self.browserID)

	def _close_open_pages(self):
		"""//// Neoffice — added: best-effort close of the tabs this Browser opened.
		Never raises: it runs on the failure path, where the CDP socket may already be
		gone, and a cleanup error must not mask the original exception."""
		for attr in ("body_page", "header_page", "footer_page"):
			page = getattr(self, attr, None)
			if not page:
				continue
			try:
				page.close()
			except Exception:
				pass
			setattr(self, attr, None)

	def open(self, generator):
		from frappe.utils.pdf_generator.cdp_connection import CDPSocketClient

		# Resolve a live DevTools URL (re-fetches a shared Chromium URL or restarts
		# a dead local Chromium). Retry once on a refused/broken socket so a single
		# Chromium crash or systemd restart self-heals instead of returning a 500.
		url = generator.ensure_devtools_url()
		self.session = CDPSocketClient(url)
		try:
			self.session.connect()
		except (ConnectionRefusedError, OSError):
			url = generator.ensure_devtools_url(force=True)
			self.session = CDPSocketClient(url)
			self.session.connect()
		self.create_browser_context()

	def create_browser_context(self):
		# //// Neoffice — neoffice-maintenance#3827: this render's requests go through a proxy that lets the site
		# //// and public servers through only (frappe/utils/pdf_network_guard.py): page.py serves the site's files
		# //// from disk and lets every other request go on, a frame's ones when the page closes. "<-loopback>"
		# //// removes Chromium's implicit bypass of loopback addresses. The guard is stopped in close().
		from frappe.utils.pdf_network_guard import start_guard

		self.network_guard = start_guard()
		# create browser context
		result, error = self.session.send(
			"Target.createBrowserContext",
			{
				"disposeOnDetach": True,
				"proxyServer": self.network_guard.url,
				"proxyBypassList": "<-loopback>",
			},
		)
		if error:
			frappe.log_error(title="Error creating browser context:", message=f"{error}")
		self.browser_context_id = result["browserContextId"]

	def set_html(self, html):
		self.soup = BeautifulSoup(html, "html5lib")

	def set_options(self, options):
		self.options = options

	def new_page(self, page_type):
		"""
		# create a new page in the browser inside browser context
		----
		TODO: Implement Deterministic rendering for headless-chrome via DevTools Protocol ( waiting for macos support )
		https://docs.google.com/document/d/1PppegrpXhOzKKAuNlP6XOEnviXFGUiX2hop00Cxcv4o/edit?tab=t.0#bookmark=id.dukbomwxpb3j

		NOTE: In theory this will make it faster but more importantly use less cpu, ram etc.
		"""

		from frappe.utils.pdf_generator.page import Page

		page = Page(self.session, self.browser_context_id, page_type)
		page.is_print_designer = self.is_print_designer

		return page

	def setup_body_page(self):
		self.body_page = self.new_page("body")
		self.body_page.set_tab_url(get_host_url())
		self.body_page.wait_for_navigate()
		self.body_page.set_content(str(self.soup))

	def close_page(self, type):
		page = getattr(self, f"{type}_page")
		page.close()

	def is_page_no_used(self, soup):
		# Check if any of the classes exist
		classes_to_check = [
			"page",
			"frompage",
			"topage",
			"page_info_page",
			"page_info_frompage",
			"page_info_topage",
		]

		# Loop through the classes to check
		for class_name in classes_to_check:
			if soup.find(class_=class_name):  # Check if any element with the class is found
				return True  # Return True if class is found

		return False

	def prepare_header_footer(self):
		# code is structured like this to improve performance by running commands in chrome as soon as possible.
		soup = self.soup
		options = self.options
		# open header and footer pages
		self._open_header_footer_pages()

		# Inject update_page_no.js into <head> BEFORE capturing head contents so
		# clone_and_update is available in both the body page and the header/footer
		# page contexts (the header template renders {% for tag in head %}).
		# Backport of bvisible/frappe develop 12050baed8 — without it dynamic page
		# numbers silently fall back to a single-page header (header only on p.1).
		script_path = frappe.get_app_path("frappe", "utils", "pdf_generator", "update_page_no.js")
		script_tag = soup.new_tag("script")
		script_tag.append(soup.new_string(frappe.read_file(script_path)))
		soup.head.append(script_tag)

		# get tags to pass to header template.
		head = soup.find("head").contents
		styles = soup.find_all("style")

		# set header and footer content ( not waiting for it to load yet).
		if self.header_page:
			self.header_page.wait_for_navigate()
			self.header_page.set_content(
				self.get_rendered_header_footer(self.header_content, "header", head, styles, css=[])
			)

		if self.footer_page:
			self.footer_page.wait_for_navigate()
			self.footer_page.set_content(
				self.get_rendered_header_footer(self.footer_content, "footer", head, styles, css=[])
			)
		if self.header_page:
			self.header_page.wait_for_set_content()
			self.header_height = self.header_page.get_element_height()
			self.is_header_dynamic = self.is_page_no_used(self.header_content)
			del self.header_content
		else:
			# bad implicit setting of margin #backwards-compatibility
			options["margin-top"] = "15mm"

		if self.footer_page:
			self.footer_page.wait_for_set_content()
			self.footer_height = self.footer_page.get_element_height()
			self.is_footer_dynamic = self.is_page_no_used(self.footer_content)
			del self.footer_content
		else:
			# bad implicit setting of margin #backwards-compatibility
			options["margin-bottom"] = "15mm"

		# Remove instances of them from main content for render_template
		for html_id in ["header-html", "footer-html"]:
			for tag in soup.find_all(id=html_id):
				tag.extract()

	def try_async_header_footer_pdf(self):
		if self.header_page and not self.is_header_dynamic:
			self.header_page.generate_pdf(wait_for_pdf=False)
		if self.footer_page and not self.is_footer_dynamic:
			self.footer_page.generate_pdf(wait_for_pdf=False)

	def _get_converted_num(self, num_str, unit="px"):
		parsed = parse_float_and_unit(num_str)
		if parsed:
			return convert_uom(parsed["value"], parsed["unit"], unit, only_number=True)

	def _parse_pdf_options_from_html(self):
		from frappe.utils.pdf import get_print_format_styles

		soup: BeautifulSoup = self.soup
		options = {}
		print_format_css = get_print_format_styles(soup)
		attrs = (
			"margin-top",
			"margin-bottom",
			"margin-left",
			"margin-right",
			"page-size",
			"header-spacing",
			"orientation",
			"page-width",
			"page-height",
		)
		options |= {style.name: style.value for style in print_format_css if style.name in attrs}
		self.options.update(options)

	def _set_default_page_size(self):
		options = self.options
		pdf_page_size = (
			options.get("page-size") or frappe.db.get_single_value("Print Settings", "pdf_page_size") or "A4"
		)

		if pdf_page_size == "Custom":
			options["page-height"] = options.get("page-height") or frappe.db.get_single_value(
				"Print Settings", "pdf_page_height"
			)
			options["page-width"] = options.get("page-width") or frappe.db.get_single_value(
				"Print Settings", "pdf_page_width"
			)
		else:
			options["page-size"] = pdf_page_size

	def prepare_options_for_pdf(self):
		self._parse_pdf_options_from_html()
		self._set_default_page_size()

		options = self.options

		updated_options = {
			"scale": 1,
			"printBackground": True,
			"transferMode": "ReturnAsStream",
			"marginTop": 0,
			"marginBottom": 0,
			"marginLeft": 0,
			"marginRight": 0,
			"landscape": options.get("orientation", "Portrait") == "Landscape",
			"preferCSSPageSize": False,
			"pageRanges": options.get("page-ranges", ""),
			# Experimental
			"generateTaggedPDF": options.get("generate-tagged-pdf", False),
			"generateOutline": options.get("generate-outline", False),
		}

		# bad implicit setting of margin #backwards-compatibility
		if not self.is_print_designer:
			if not options.get("margin-right"):
				options["margin-right"] = "15mm"

			if not options.get("margin-left"):
				options["margin-left"] = "15mm"

		if not options.get("page-height") or not options.get("page-width"):
			if not (page_size := self.options.get("page-size")):
				raise frappe.ValidationError("Page size is required")
			if page_size == "CUSTOM":
				raise frappe.ValidationError("Custom page size requires page-height and page-width")
			size = PageSize.get(page_size)
			if not size:
				raise frappe.ValidationError("Invalid page size")

			options["page-height"] = convert_uom(size["height"], "mm", "px", only_number=True)
			options["page-width"] = convert_uom(size["width"], "mm", "px", only_number=True)

		if isinstance(options["page-height"], str):
			options["page-height"] = self._get_converted_num(options["page-height"])

		if isinstance(options["page-width"], str):
			options["page-width"] = self._get_converted_num(options["page-width"])

		updated_options["paperWidth"] = convert_uom(options["page-width"], "px", "in", only_number=True)

		if options.get("margin-left"):
			updated_options["marginLeft"] = convert_uom(
				self._get_converted_num(options["margin-left"]), "px", "in", only_number=True
			)

		if options.get("margin-right"):
			updated_options["marginRight"] = convert_uom(
				self._get_converted_num(options["margin-right"]), "px", "in", only_number=True
			)

		# make copy of options to update them in header, body, footer.
		self.body_page.options = updated_options.copy()
		if self.header_page:
			self.header_page.options = updated_options.copy()
		if self.footer_page:
			self.footer_page.options = updated_options.copy()

		margin_top = self._get_converted_num(options.get("margin-top", 0))
		margin_bottom = self._get_converted_num(options.get("margin-bottom", 0))

		header_with_top_margin = 0
		header_with_spacing_top_margin = 0
		footer_with_bottom_margin = 0
		footer_height = 0

		if self.header_page:
			header_with_top_margin = self.header_height + margin_top
			header_spacing = options.get("header-spacing", 0)
			header_with_spacing_top_margin = header_with_top_margin + header_spacing
			self.header_page.options["paperHeight"] = (
				convert_uom(header_with_spacing_top_margin, "px", "in", only_number=True)
				if header_with_spacing_top_margin
				else 0
			)

		margin_top = convert_uom(margin_top, "px", "in", only_number=True)

		if self.header_page:
			self.header_page.options["marginTop"] = margin_top
		else:
			self.body_page.options["marginTop"] = margin_top

		if self.footer_page:
			footer_height = self.footer_height
			# paperHeight must include the bottom margin, mirroring the header
			# (header_with_spacing_top_margin). The extra 3mm buffer gives the
			# footer wrapper slack: its usable area is paperHeight - marginBottom,
			# which otherwise equals the fixed wrapper height exactly, so sub-pixel
			# rounding spills every wrapper onto a trailing blank page — doubling
			# the footer pages and misaligning the footer↔body merge on 3+ pages.
			footer_buffer = convert_uom(3, "mm", "px", only_number=True)
			footer_with_bottom_margin = self.footer_height + margin_bottom + footer_buffer
			self.footer_page.options["paperHeight"] = (
				convert_uom(footer_with_bottom_margin, "px", "in", only_number=True)
				if footer_with_bottom_margin
				else 0
			)

		margin_bottom = convert_uom(margin_bottom, "px", "in", only_number=True)

		if self.footer_page:
			self.footer_page.options["marginBottom"] = margin_bottom
		else:
			self.body_page.options["marginBottom"] = margin_bottom

		body_height = options.get("page-height") - (
			header_with_spacing_top_margin + footer_with_bottom_margin
		)

		"""
		matching scale for some old formats is 1.46 #backwards-compatibility ( scale 1 is better in my opinion)
		If we face issues in custom formats then only we should enable this.
		"""

		self.body_page.options["paperHeight"] = convert_uom(body_height, "px", "in", only_number=True)

	def get_rendered_header_footer(self, content, type, head, styles, css):
		from frappe.utils.pdf import toggle_visible_pdf

		html_id = f"{type}-html"
		content = content.extract()
		toggle_visible_pdf(content)
		id_map = {"header": "pdf_header_html", "footer": "pdf_footer_html"}
		hook_func = frappe.get_hooks(id_map.get(type))
		return frappe.call(
			hook_func[-1],
			soup=self.soup,
			head=head,
			content=content,
			styles=styles,
			html_id=html_id,
			css=css,
			path="templates/print_formats/chrome_pdf_header_footer.html",
		)

	def update_header_footer_page(self):
		if not self.header_page and not self.footer_page:
			return
		total_pages = len(self.body_pdf.pages)

		# clone_and_update is provided by update_page_no.js (injected into <head>
		# in prepare_header_footer). It clones the header/footer wrapper once per
		# body page and fills the page-number placeholders (classes `page` /
		# `topage` for non-print_designer formats).
		if self.header_page and self.is_header_dynamic:
			if self.is_print_designer:
				self.header_page.evaluate(
					f"clone_and_update('#header-render-container', {total_pages}, 1, 'Header', 1);",
					await_promise=True,
				)
			else:
				self.header_page.evaluate(
					f"clone_and_update('.wrapper', {total_pages}, 0, 'Header', 1);",
					await_promise=True,
				)

		if self.footer_page and self.is_footer_dynamic:
			if self.is_print_designer:
				self.footer_page.evaluate(
					f"clone_and_update('#footer-render-container', {total_pages}, 1, 'Footer', 1);",
					await_promise=True,
				)
			else:
				self.footer_page.evaluate(
					f"clone_and_update('.wrapper', {total_pages}, 0, 'Footer', 1);",
					await_promise=True,
				)

	def update_header_footer_page_pd(self):
		if not self.is_print_designer:
			return
		if not self.header_page and not self.footer_page:
			return
		# function is added to html from update_page_no.js
		if self.header_page and not self.is_header_dynamic:
			self.header_page.evaluate(
				"clone_and_update('#header-render-container', 0, 1, 'Header', 0);",
				await_promise=True,
			)

		if self.footer_page and not self.is_footer_dynamic:
			self.footer_page.evaluate(
				"clone_and_update('#footer-render-container', 0, 1, 'Footer', 0);",
				await_promise=True,
			)

	def _open_header_footer_pages(self):
		self.header_page = None
		self.footer_page = None
		# open new page for header/footer if they exist.
		# It sends CDP command to the browser to open a new tab.
		if header_content := self.soup.find(id="header-html"):
			self.header_page = self.new_page("header")
			self.header_page.set_tab_url(get_host_url())

		if footer_content := self.soup.find(id="footer-html"):
			self.footer_page = self.new_page("footer")
			self.footer_page.set_tab_url(get_host_url())

		self.header_content = header_content
		self.footer_content = footer_content

	def close(self):
		# //// Neoffice — None-guard + swallow. Upstream assumed a live session, but close()
		# //// is now also called from the failure path, where open() may never have run
		# //// (self.session is None) or the socket is already dead. A raise here would mask
		# //// the real exception and, worse, skip the disconnect that releases the FD —
		# //// the CLOSE-WAIT sockets that grew the workers to 415 MB there.
		# //// Neoffice — neoffice-maintenance#3827: stop the guard of this render's requests (create_browser_context)
		guard, self.network_guard = getattr(self, "network_guard", None), None
		if guard:
			guard.stop()
		if not self.session:
			return
		try:
			self.session.disconnect()
		except Exception:
			pass
		self.session = None


class PageSize:
	page_sizes: ClassVar[dict[str, tuple[int, int]]] = {
		"A10": (26, 37),
		"A1": (594, 841),
		"A0": (841, 1189),
		"A3": (297, 420),
		"A2": (420, 594),
		"A5": (148, 210),
		"A4": (210, 297),
		"A7": (74, 105),
		"A6": (105, 148),
		"A9": (37, 52),
		"A8": (52, 74),
		"B10": (44, 31),
		"B1+": (1020, 720),
		"B4": (353, 250),
		"B5": (250, 176),
		"B6": (176, 125),
		"B7": (125, 88),
		"B0": (1414, 1000),
		"B1": (1000, 707),
		"B2": (707, 500),
		"B3": (500, 353),
		"B2+": (720, 520),
		"B8": (88, 62),
		"B9": (62, 44),
		"C10": (40, 28),
		"C9": (57, 40),
		"C8": (81, 57),
		"C3": (458, 324),
		"C2": (648, 458),
		"C1": (917, 648),
		"C0": (1297, 917),
		"C7": (114, 81),
		"C6": (162, 114),
		"C5": (229, 162),
		"C4": (324, 229),
		"Legal": (216, 356),
		"Junior Legal": (127, 203),
		"Letter": (216, 279),
		"Tabloid": (279, 432),
		"Ledger": (432, 279),
		"ANSI C": (432, 559),
		"ANSI A (letter)": (216, 279),
		"ANSI B (ledger & tabloid)": (279, 432),
		"ANSI E": (864, 1118),
		"ANSI D": (559, 864),
	}

	@classmethod
	def get(cls, name):
		if name in cls.page_sizes:
			width, height = cls.page_sizes[name]
			return {"width": width, "height": height}
		else:
			return None  # Return None if the page size is not found
