# Copyright (c) 2015, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE
import base64
import contextlib
import functools  # //// Neoffice — _print_format_styles_of() is cached (lru_cache)
import io

# //// Neoffice — see the block marker below: needed for cssutils.log.setLevel(CRITICAL)
import logging
import mimetypes
import os
import subprocess
from urllib.parse import parse_qs, urlparse

import cssutils
import pdfkit
import pdfkit.api
from bs4 import BeautifulSoup
from packaging.version import Version
from pdfkit.pdfkit import PDFKit as OriginalPDFKit
from pypdf import PdfReader, PdfWriter, errors
from pypdf.generic import IndirectObject  # //// Neoffice — pdf_contains_js resolves references

import frappe
from frappe import _
from frappe.core.doctype.file.utils import find_file_by_url
from frappe.utils import cstr, scrub_urls
from frappe.utils.caching import redis_cache

# //// Neoffice — added with get_host_url() at the end of this file (7382ae6ee5, cherry-picked
# //// from develop cb8ac9b14f).
from frappe.utils.data import get_url
from frappe.utils.jinja_globals import bundled_asset, is_rtl

# //// Neoffice — added by the Chrome-PDF backport (c64ffb849d, cherry-picked from frappe
# //// develop 964dd6c034). Upstream version-15 does NOT have this line (checked at v15.120.0);
# //// develop does, at the same place. It patches a pdfkit module attribute that a
# //// PYTHONOPTIMIZE=1 build strips — the note is upstream develop's own wording. Keep until
# //// the fleet merges v16, where it arrives from upstream.
pdfkit.source.unicode = str  # NOTE: upstream bug; PYTHONOPTIMIZE=1 optimized this away

# //// Neoffice — silence cssutils' parser log (added; upstream leaves it at its default).
# //// cssutils is a CSS 2.1-era parser, so every modern declaration our Oslo print formats
# //// use — custom properties, :has(), grid, break-before — is reported as an ERROR, and its
# //// handler writes to the REAL stderr, i.e. straight into web.error.log. Measured on
# //// a client instance, 2026-09-08: 41 MB / 474 216 lines, ~75 000 of them these complaints —
# //// which is how a genuine traceback becomes unfindable and how the log-signatures fleet
# //// check drowns. Parsing is untouched: get_print_format_styles only reads the rules
# //// cssutils DID understand and never looked at the log (checked: identical properties
# //// with and without, 6 stderr lines -> 0). cssutils.log is a module singleton, so this
# //// also quiets the same complaints from e-mail CSS inlining — same noise, same non-value.
# //// Drop when upstream stops using cssutils (v16 still does).
cssutils.log.setLevel(logging.CRITICAL)

PDF_CONTENT_ERRORS = [
	"ContentNotFoundError",
	"ContentOperationNotPermittedError",
	"UnknownContentError",
	"RemoteHostClosedError",
]


class FrappePDFKit(OriginalPDFKit):
	def _find_options_in_meta(self, content):
		"""Override to disable meta tag parsing.

		Returns an empty dict to prevent any wkhtmltopdf options from being
		extracted from HTML meta tags. Only options passed explicitly to the
		function should be used.
		"""
		return {}

	@staticmethod
	def handle_error(exit_code, stderr):
		if exit_code == 1 and "due to network error" in stderr:
			return
		OriginalPDFKit.handle_error(exit_code, stderr)


# Replace PDFKit in all relevant modules
pdfkit.PDFKit = FrappePDFKit
pdfkit.pdfkit.PDFKit = FrappePDFKit
pdfkit.api.PDFKit = FrappePDFKit


def pdf_header_html(soup, head, content, styles, html_id, css, path=None):
	if not path:
		path = "templates/print_formats/pdf_header_footer.html"
	return frappe.render_template(
		path,
		{
			"head": head,
			"content": content,
			"styles": styles,
			"html_id": html_id,
			"css": css,
			"lang": frappe.local.lang,
			"layout_direction": "rtl" if is_rtl() else "ltr",
		},
	)


def pdf_body_html(template, args, **kwargs):
	from frappe.utils.jinja import safe_render_flags

	try:
		with safe_render_flags():
			return template.render(args, filters={"len": len})
	except Exception as e:
		# Guess line number ?
		frappe.throw(
			_("Error in print format on line {0}: {1}").format(
				_guess_template_error_line_number(template), str(e)
			),
			exc=frappe.PrintFormatError,
			title=_("Print Format Error"),
		)


def _guess_template_error_line_number(template) -> int | None:
	"""Guess line on which exception occured from current traceback."""
	with contextlib.suppress(Exception):
		import sys
		import traceback

		_, _, tb = sys.exc_info()

		for frame in reversed(traceback.extract_tb(tb)):
			if template.filename in frame.filename:
				return frame.lineno


def pdf_footer_html(soup, head, content, styles, html_id, css, path=None):
	return pdf_header_html(
		soup=soup, head=head, content=content, styles=styles, html_id=html_id, css=css, path=path
	)


def get_pdf(html, options=None, output: PdfWriter | None = None, smart_shrinking: bool = False):
	"""Render `html` to PDF.

	:param smart_shrinking: scale content that is wider than the page down to fit it, instead of
	        clipping the overflow.
	"""
	html = scrub_urls(html)
	html, options = prepare_options(html, options)

	options.update(
		{
			"disable-javascript": "",
			"disable-local-file-access": "",
			# //// Neoffice — neoffice-maintenance#3827: upstream pins wkhtmltopdf to a dead proxy and lets it go around it
			# //// for the site's hosts ("proxy", "bypass-proxy-for"): any port of those hosts is then reached directly,
			# //// and a public image is blocked. Ours gives it a guard proxy below, which allows the site's hosts on
			# //// their ports and public servers, so both options are left out here (as on version-16).
		}
	)

	filedata = ""
	if not smart_shrinking and Version(get_wkhtmltopdf_version()) > Version("0.12.3"):
		options.update({"disable-smart-shrinking": ""})

	try:
		# Set filename property to false, so no file is actually created
		# //// Neoffice — neoffice-maintenance#3827: wkhtmltopdf loads the site and public servers only, through a
		# //// proxy that checks every connection it opens (frappe/utils/pdf_network_guard.py). What it may not
		# //// load is left out of the print (handle_error above); a render that fails for another reason names it.
		from frappe.utils.pdf_network_guard import guarded_proxy

		with guarded_proxy() as guard:
			try:
				filedata = pdfkit.from_string(
					html, options={**(options or {}), "proxy": guard.url}, verbose=True
				)
			except OSError as error:
				if not any(name in str(error) for name in PDF_CONTENT_ERRORS):
					guard.throw_if_refused()
				raise

		# create in-memory binary streams from filedata and create a PdfReader object
		reader = PdfReader(io.BytesIO(filedata))
	except OSError as e:
		if any([error in str(e) for error in PDF_CONTENT_ERRORS]):
			if not filedata:
				print(html, options)
				frappe.throw(_("PDF generation failed because of broken image links"))

			# allow pdfs with missing images if file got created
			if output:
				output.append_pages_from_reader(reader)
		else:
			raise
	finally:
		cleanup(options)

	if "password" in options:
		password = options["password"]

	if output:
		output.append_pages_from_reader(reader)
		return output

	writer = PdfWriter()
	writer.append_pages_from_reader(reader)

	if "password" in options:
		writer.encrypt(password)

	filedata = get_file_data_from_writer(writer)

	return filedata


# //// Neoffice ▼▼▼ — added by the Chrome-PDF backport: c64ffb849d, cherry-picked from frappe
# //// develop 964dd6c034 (2025-09-25 "feat: Chrome PDF generator"); the inner imports come from
# //// 6bbb9586b9 (develop 5f99434f52). get_chrome_pdf() is the entry point of the CDP-based
# //// generator (utils/pdf_generator/*, covered by the pilot lot); it returns None unless the
# //// print format asks for pdf_generator="chrome", so wkhtmltopdf stays the default.
# //// Absent from upstream version-15 (v15.120.0) — this is a v16 feature pulled forward.
# //// TO REVIEW: measure_time() prints its timing to stdout on EVERY chrome PDF render; it is
# //// develop's code, kept verbatim so a v16 merge is a no-op. ▲▲▲ ends at get_chrome_pdf().
def measure_time(func):
	import time

	def wrapper(*args, **kwargs):
		start_time = time.time()
		result = func(*args, **kwargs)
		end_time = time.time()
		print(f"Function {func.__name__} took {end_time - start_time:.4f} seconds")
		return result

	return wrapper


@measure_time
def get_chrome_pdf(print_format, html, options, output, pdf_generator=None):
	from frappe.utils.pdf_generator.browser import Browser
	from frappe.utils.pdf_generator.chrome_pdf_generator import ChromePDFGenerator
	from frappe.utils.pdf_generator.pdf_merge import PDFTransformer

	if pdf_generator != "chrome":
		# Use the default pdf generator
		return
	# //// Neoffice — inline the private images, as prepare_options() does for wkhtmltopdf. The page
	# //// carries the user's sid only inside a web request (page.set_cookies), so a PDF rendered from
	# //// a background job (bulk print, a mail sent by the scheduler) lost every /private/files/ image:
	# //// a franking stamp, which carries the recipient's address and is private for that reason
	# //// (neoffice-maintenance#1117), a letterhead kept private. _get_base64_image() checks that the
	# //// user may read each file. Drop when upstream's Chrome generator inlines them itself.
	html = inline_private_images(html)
	# scrubbing url to expand url is not required as we have set url.
	# also, planning to remove network requests anyway 🤞
	generator = ChromePDFGenerator()
	browser = Browser(generator, print_format, html, options)
	transformer = PDFTransformer(browser)
	# transforms and merges header, footer into body pdf and returns merged pdf
	return transformer.transform_pdf(output=output)


def get_file_data_from_writer(writer_obj):
	# https://docs.python.org/3/library/io.html
	stream = io.BytesIO()
	writer_obj.write(stream)

	# Change the stream position to start of the stream
	stream.seek(0)

	# Read up to size bytes from the object and return them
	return stream.read()


def _pdf_bypass_proxy_hosts() -> list[str]:
	"""Hosts wkhtmltopdf is allowed to fetch from while rendering a PDF.

	The report HTML is built client-side and posted back, so its asset URLs are
	absolute against whichever domain the user is browsing. wkhtmltopdf is pinned
	to a dead proxy and only bypasses it for these hosts, so a site reached via a
	secondary domain would otherwise fail every asset fetch with UnknownNetworkError.

	Always allows the canonical host. Additional hosts (e.g. a site's alternate
	domains) can be allowed via the `domains` site config key. The bypass list is
	limited to these, so genuinely external resources stay blocked.
	"""
	hosts = {_hostname(frappe.utils.get_url(allow_header_override=False))}
	# //// Neoffice — a domain added with its certificate (`bench setup add-domain --ssl-certificate`) is a dict in the site
	# //// config: upstream 15 reads it as a string and the PDF dies on a TypeError. As upstream 16 does; drop with it.
	hosts.update(
		_hostname(domain["domain"] if isinstance(domain, dict) else domain)
		for domain in (frappe.conf.domains or [])
	)
	hosts.discard(None)
	return sorted(hosts)


def _hostname(value: str) -> str | None:
	"""Bare hostname for a `--bypass-proxy-for` entry.

	wkhtmltopdf wants a bare host, but config values may arrive as a full URL,
	with a scheme, or with a port (e.g. "https://a.com", "a.com:443"). urlparse
	only finds the host in the netloc, so give bare values one before parsing —
	otherwise an un-normalized entry silently fails the bypass for that domain.
	"""
	if "://" not in value:
		value = "//" + value
	return urlparse(value).hostname


def prepare_options(html, options):
	if not options:
		options = {}

	options.update(
		{
			"print-media-type": None,
			"background": None,
			"images": None,
			"quiet": None,
			# 'no-outline': None,
			"encoding": "UTF-8",
			# 'load-error-handling': 'ignore'
		}
	)

	if not options.get("margin-right"):
		# //// Neoffice — upstream defaults the left/right page margins to 15mm (its line is kept
		# //// commented below). Ours defaults them to 0mm (e63ea0b9dc, 2025-03-15 "Fix margin PDF", 2
		# //// files, with templates/print_formats/standard.html): the Oslo print formats set their own
		# //// horizontal margins in CSS, so wkhtmltopdf's were added on top. See the crossed-assignment
		# //// warning on the next block.
		# //// options["margin-right"] = "15mm"
		options["margin-right"] = "0mm"

	if not options.get("margin-left"):
		# //// Neoffice — same override as margin-right just above (e63ea0b9dc). Until 2026-09-03 the two
		# //// blocks were crossed (the margin-right test set margin-left and vice versa): harmless only
		# //// when both were unset, wrong as soon as a print format set one of them. Fixed with the
		# //// marking campaign (tracker #205); upstream's 15mm default is kept commented below.
		# //// options["margin-left"] = "15mm"
		options["margin-left"] = "0mm"

	html, html_options = read_options_from_html(html)
	options.update(html_options or {})

	# cookies
	options.update(get_cookie_options())
	html = inline_private_images(html)

	# page size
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

	return html, options


def get_cookie_options():
	options = {}
	if frappe.session and frappe.session.sid and hasattr(frappe.local, "request"):
		# Use wkhtmltopdf's cookie-jar feature to set cookies and restrict them to host domain
		cookiejar = f"/tmp/{frappe.generate_hash()}.jar"

		# Remove port from request.host
		# https://werkzeug.palletsprojects.com/en/0.16.x/wrappers/#werkzeug.wrappers.BaseRequest.host
		domain = frappe.utils.get_host_name().split(":", 1)[0]
		with open(cookiejar, "w") as f:
			f.write(f"sid={frappe.session.sid}; Domain={domain};\n")

		options["cookie-jar"] = cookiejar

	return options


def read_options_from_html(html):
	options = {}
	soup = BeautifulSoup(html, "html5lib")

	options.update(prepare_header_footer(soup))

	toggle_visible_pdf(soup)

	valid_styles = get_print_format_styles(soup)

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
	options |= {style.name: style.value for style in valid_styles if style.name in attrs}
	return str(soup), options


def get_print_format_styles(soup: BeautifulSoup) -> list[cssutils.css.Property]:
	"""
	Get styles purely on class 'print-format'.
	Valid:
	1) .print-format { ... }
	2) .print-format, p { ... } | p, .print-format { ... }

	Invalid (applied on child elements):
	1) .print-format p { ... } | .print-format > p { ... }
	2) .print-format #abc { ... }

	Returns:
	[cssutils.css.Property(name='margin-top', value='50mm', priority=''), ...]
	"""
	stylesheet = ""
	style_tags = soup.find_all("style")

	# Prepare a css stylesheet from all the style tags' contents
	for style_tag in style_tags:
		stylesheet += cstr(style_tag.string)

	# //// Neoffice — parsed once per process per stylesheet. cssutils parsed the whole stylesheet of the format on
	# //// every PDF to read a few page options: 0.2 to 0.5 s per render for a 70 KB stylesheet, twice per document
	# //// rendered in two passes (a Swiss QR invoice), and the stylesheet only changes with the format or its theme.
	# //// Same result, read from a cache keyed on the stylesheet itself. Drop if upstream caches it.
	return list(_print_format_styles_of(stylesheet))


# //// Neoffice — the body of get_print_format_styles() above, cached (see there).
@functools.lru_cache(maxsize=32)
def _print_format_styles_of(stylesheet: str) -> tuple:
	# Use css parser to tokenize the classes and their styles
	parsed_sheet = cssutils.CSSParser(fetcher=lambda url: (None, "")).parseString(stylesheet)

	# Get all styles that are only for .print-format
	valid_styles = []
	for rule in parsed_sheet:
		if not isinstance(rule, cssutils.css.CSSStyleRule):
			continue

		# Allow only .print-format { ... } and .print-format, p { ... }
		# Disallow .print-format p { ... } and .print-format > p { ... }
		if ".print-format" in [x.strip() for x in rule.selectorText.split(",")]:
			valid_styles.extend(entry for entry in rule.style)

	# //// Neoffice — a tuple: the cached result is shared, each caller gets its own list (see above).
	return tuple(valid_styles)


def inline_private_images(html) -> str:
	soup = BeautifulSoup(html, "html.parser")
	# //// Neoffice — every image used to be looked up, one by one. A dunning of 107 invoices draws 208 images: the
	# //// logo 108 times (one File query each) and 100 QR codes already inline as `data:` URIs of about 13 KB each,
	# //// which urlparse and mimetypes read for nothing. Measured on that document: 0.43 s of the 0.8 s the function
	# //// took, twice per render. A `data:` source can never be a private file, and the lookup of one source gives
	# //// the same answer the second time within a call, so the first is skipped and the second is remembered;
	# //// the HTML that comes out is the same. Drops at the v16 merge only if upstream does the same.
	looked_up = {}
	for img in soup.find_all("img"):
		src = img["src"]
		if src.startswith("data:"):
			continue
		if src not in looked_up:
			looked_up[src] = _get_base64_image(src)
		if b64 := looked_up[src]:
			img["src"] = b64
	return str(soup)


def _get_base64_image(src):
	"""Return base64 version of image if user has permission to view it"""
	try:
		parsed_url = urlparse(src)
		path = parsed_url.path
		query = parse_qs(parsed_url.query)
		mime_type = mimetypes.guess_type(path)[0]
		if mime_type is None or not mime_type.startswith("image/"):
			return
		filename = (query.get("fid") and query["fid"][0]) or None
		file = find_file_by_url(path, name=filename)
		if not file or not file.is_private:
			return

		b64_encoded_image = base64.b64encode(file.get_content()).decode()
		return f"data:{mime_type};base64,{b64_encoded_image}"
	except Exception:
		frappe.logger("pdf").error("Failed to convert inline images to base64", exc_info=True)


def prepare_header_footer(soup: BeautifulSoup):
	options = {}

	head = soup.find("head").contents
	styles = soup.find_all("style")

	print_css = bundled_asset("print.bundle.css").lstrip("/")
	css = frappe.read_file(os.path.join(frappe.local.sites_path, print_css))

	# extract header and footer
	for html_id in ("header-html", "footer-html"):
		if content := soup.find(id=html_id):
			content = content.extract()
			# `header/footer-html` are extracted, rendered as html
			# and passed in wkhtmltopdf options (as '--header/footer-html')
			# Remove instances of them from main content for render_template
			for tag in soup.find_all(id=html_id):
				tag.extract()

			toggle_visible_pdf(content)
			id_map = {"header-html": "pdf_header_html", "footer-html": "pdf_footer_html"}
			hook_func = frappe.get_hooks(id_map.get(html_id))
			html = frappe.call(
				hook_func[-1],
				soup=soup,
				head=head,
				content=content,
				styles=styles,
				html_id=html_id,
				css=css,
			)

			# create temp file
			fname = os.path.join("/tmp", f"frappe-pdf-{frappe.generate_hash()}.html")
			with open(fname, "wb") as f:
				f.write(html.encode("utf-8"))

			# {"header-html": "/tmp/frappe-pdf-random.html"}
			options[html_id] = fname
		else:
			if html_id == "header-html":
				# //// Neoffice — upstream reserves 15mm at the top/bottom of the page when a print format has
				# //// no header/footer HTML (its lines are kept commented below). Ours reserves 0mm
				# //// (d84cbaedbd, 2025-04-04 "update", 4 files): Neoffice print formats — the Oslo skin —
				# //// draw their own margins inside the document, so wkhtmltopdf's reservation was added on
				# //// top and pushed the content down. TO REVIEW: the commit is titled "update" with no body,
				# //// so the reason above is read from the code and from the matching change in
				# //// prepare_options(); this makes every print format on the site responsible for its own
				# //// margins.
				# //// options["margin-top"] = "15mm"
				options["margin-top"] = "0mm"
			elif html_id == "footer-html":
				# //// Neoffice — same override as margin-top just above: upstream 15mm, ours 0mm (d84cbaedbd,
				# //// 2025-04-04 "update", empty message).
				# //// options["margin-bottom"] = "15mm"
				options["margin-bottom"] = "0mm"

	return options


def cleanup(options):
	for key in ("header-html", "footer-html", "cookie-jar"):
		if options.get(key) and os.path.exists(options[key]):
			os.remove(options[key])


def toggle_visible_pdf(soup):
	for tag in soup.find_all(attrs={"class": "visible-pdf"}):
		# remove visible-pdf class to unhide
		tag.attrs["class"].remove("visible-pdf")

	for tag in soup.find_all(attrs={"class": "hidden-pdf"}):
		# remove tag from html
		tag.extract()


@frappe.whitelist()
@redis_cache(ttl=60 * 60)
def is_wkhtmltopdf_valid():
	try:
		output = subprocess.check_output(["wkhtmltopdf", "--version"])
		return "qt" in output.decode("utf-8").lower()
	except Exception:
		return False


def get_wkhtmltopdf_version():
	wkhtmltopdf_version = frappe.cache.hget("wkhtmltopdf_version", None)

	if not wkhtmltopdf_version:
		try:
			res = subprocess.check_output(["wkhtmltopdf", "--version"])
			wkhtmltopdf_version = res.decode("utf-8").split(" ")[1]
			frappe.cache.hset("wkhtmltopdf_version", None, wkhtmltopdf_version)
		except Exception:
			pass

	return wkhtmltopdf_version or "0"


# //// Neoffice — see pdf_contains_js: how deep a direct array or dictionary may nest before the file is refused.
PDF_MAX_DIRECT_NESTING = 100


def pdf_contains_js(file_content: bytes):
	"""
	Check if a PDF file contains JavaScript.

	Args:
	        file_content (bytes): The content of the PDF file.

	Returns:
	        bool: True if the PDF contains JavaScript, False otherwise and also if the file is encrypted.
	"""
	from io import BytesIO

	reader = PdfReader(BytesIO(file_content))

	# //// Neoffice — resolve the indirect objects before looking inside them. With pypdf 6, `reader.trailer.get(
	# //// "/Root", {})` and `dict.items()` hand back an unresolved IndirectObject: no key was ever seen, and a PDF
	# //// whose catalogue holds a JavaScript OpenAction (or /AA, an annotation action, a /Names JavaScript tree) was
	# //// accepted. frappe/frappe version-15 still has this. Upstream develop fixed it (frappe/frappe#43506) with a
	# //// recursion that raises RecursionError on a chain of about 1000 linked objects (a long list of bookmarks), so
	# //// we walk with a loop and read each reference once (a page points to its parent, which points back to its
	# //// pages). To remove once frappe/frappe version-15 carries a fix that passes frappe/tests/test_pdf_contains_js.py.
	seen = set()

	def has_javascript(start):
		to_visit = [(start, 0)]
		while to_visit:
			obj, nesting = to_visit.pop()
			if isinstance(obj, IndirectObject):
				reference = (obj.idnum, obj.generation)
				if reference in seen:
					continue
				seen.add(reference)
				obj = obj.get_object()
				nesting = 0
			if isinstance(obj, dict):
				children = []
				for key, value in obj.items():
					if key in ("/JS", "/JavaScript"):
						return True
					if isinstance(value, (dict, list, IndirectObject)):
						children.append(value)
			elif isinstance(obj, list):
				children = [item for item in obj if isinstance(item, (dict, list, IndirectObject))]
			else:
				continue
			# Direct nesting is shallow in a real file. A file nested deeper than we follow is refused: we cannot
			# say it holds no script.
			if children and nesting >= PDF_MAX_DIRECT_NESTING:
				return True
			to_visit.extend((child, nesting + 1) for child in children)
		return False

	# //// Neoffice — the catalogue is handed over as a reference: has_javascript() resolves it (see above).
	try:
		if has_javascript(reader.trailer.get("/Root")):
			return True
		for page in reader.pages:
			if has_javascript(page):
				return True
	except errors.FileNotDecryptedError:
		pass

	return False


# //// Neoffice — added by the Chrome-PDF backport: 7382ae6ee5, cherry-picked from frappe
# //// develop cb8ac9b14f (2025-11-08 "fix: Get host URL when printing outside of request").
# //// Used by utils/pdf_generator/*: rendering a PDF from a background job has no
# //// frappe.request, so host_url had to come from get_url() instead. Absent from upstream
# //// version-15 (v15.120.0). The `from frappe.utils.data import get_url` import at the top of
# //// this file comes with it.
def get_host_url():
	if frappe.request:
		return frappe.request.host_url
	else:
		return get_url() + "/"
