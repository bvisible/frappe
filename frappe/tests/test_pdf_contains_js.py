# //// Neoffice — added file (no upstream equivalent). Tests for the pypdf 6 fix of frappe.utils.pdf.pdf_contains_js
# //// (a JavaScript action behind an indirect object was no longer seen). Plain unittest: no site, no database.
import unittest
import warnings
from io import BytesIO

from pypdf import PdfWriter

from frappe.utils.pdf import pdf_contains_js

SCRIPT = rb"(app.alert\(1\))"  # a PDF literal string; the parentheses of the script are escaped
ACTION = rb"<< /S /JavaScript /JS " + SCRIPT + rb" >>"


def build_pdf(bodies: list[bytes]) -> bytes:
	"""A real PDF, written by hand: object N is bodies[N - 1] and object 1 is the catalogue.

	Every reference below is indirect on purpose, as in a file made by a PDF producer."""
	out = b"%PDF-1.7\n"
	offsets = []
	for number, body in enumerate(bodies, 1):
		offsets.append(len(out))
		out += b"%d 0 obj\n" % number + body + b"\nendobj\n"
	xref_at = len(out)
	out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(bodies) + 1)
	for offset in offsets:
		out += b"%010d 00000 n \n" % offset
	out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(bodies) + 1, xref_at)
	return out


def stream(data: bytes) -> bytes:
	return b"<< /Length %d >>\nstream\n" % len(data) + data + b"\nendstream"


def pdf_with(catalog: bytes = b"", page: bytes = b"", more: tuple[bytes, ...] = ()) -> bytes:
	"""One blank page. `catalog` and `page` add entries to their dictionaries; `more` are objects 4, 5, 6…"""
	return build_pdf(
		[
			b"<< /Type /Catalog /Pages 2 0 R " + catalog + b" >>",
			b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
			b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 72 72] " + page + b" >>",
			*more,
		]
	)


def blank_pdf_from_writer() -> bytes:
	writer = PdfWriter()
	writer.add_blank_page(width=72, height=72)
	buffer = BytesIO()
	writer.write(buffer)
	return buffer.getvalue()


class TestPdfContainsJs(unittest.TestCase):
	def test_every_place_a_script_can_hide_is_seen(self):
		cases = {
			"open action written inline in the catalogue": pdf_with(catalog=b"/OpenAction " + ACTION),
			"open action and script both indirect": pdf_with(
				catalog=b"/OpenAction 4 0 R",
				more=(b"<< /S /JavaScript /JS 5 0 R >>", stream(b"app.alert(1);")),
			),
			"additional actions of the catalogue": pdf_with(catalog=b"/AA << /WC " + ACTION + b" >>"),
			"additional actions of a page": pdf_with(page=b"/AA << /O " + ACTION + b" >>"),
			"annotation with a JavaScript action": pdf_with(
				page=b"/Annots [4 0 R]",
				more=(b"<< /Type /Annot /Subtype /Link /Rect [0 0 10 10] /A " + ACTION + b" >>",),
			),
			"named JavaScript tree": pdf_with(
				catalog=b"/Names 4 0 R",
				more=(
					b"<< /JavaScript 5 0 R >>",
					b"<< /Names [(boot) 6 0 R] >>",
					ACTION,
				),
			),
			"form field action": pdf_with(
				catalog=b"/AcroForm << /Fields [4 0 R] >>",
				more=(b"<< /FT /Tx /T (a) /AA << /K " + ACTION + b" >> >>",),
			),
			"key written with a hex escape": pdf_with(
				catalog=b"/OpenAction << /S /JavaScript /J#53 " + SCRIPT + b" >>"
			),
			"script behind a cycle of references": pdf_with(
				catalog=b"/Extra 4 0 R",
				more=(b"<< /Next 5 0 R >>", b"<< /Prev 4 0 R /Next 6 0 R >>", b"<< /JS " + SCRIPT + b" >>"),
			),
		}
		for name, content in cases.items():
			with self.subTest(name):
				self.assertTrue(pdf_contains_js(content))

	def test_a_script_added_by_a_pdf_library_is_seen(self):
		writer = PdfWriter()
		writer.add_blank_page(width=72, height=72)
		if not hasattr(writer, "add_js"):  # removed in pypdf 7: the hand-written files above still cover it
			self.skipTest("this pypdf cannot add a script")
		with warnings.catch_warnings():
			warnings.simplefilter("ignore", DeprecationWarning)
			writer.add_js("app.alert(1);")
		buffer = BytesIO()
		writer.write(buffer)
		self.assertTrue(pdf_contains_js(buffer.getvalue()))

	def test_a_script_in_a_pdf_encrypted_with_an_empty_password_is_seen(self):
		# a viewer opens this file without asking for anything, and so does pypdf
		writer = PdfWriter()
		writer.add_blank_page(width=72, height=72)
		if not hasattr(writer, "add_js"):
			self.skipTest("this pypdf cannot add a script")
		with warnings.catch_warnings():
			warnings.simplefilter("ignore", DeprecationWarning)
			writer.add_js("app.alert(1);")
			writer.encrypt("", owner_password="owner-password", algorithm="RC4-128")
		buffer = BytesIO()
		writer.write(buffer)
		self.assertTrue(pdf_contains_js(buffer.getvalue()))

	def test_a_script_at_the_end_of_a_very_long_chain_is_seen(self):
		# a document with thousands of bookmarks links its items one after the other
		length = 3000
		chain = [b"<< /Next %d 0 R >>" % (number + 1) for number in range(4, 4 + length - 1)]
		chain.append(b"<< /JS " + SCRIPT + b" >>")
		self.assertTrue(pdf_contains_js(pdf_with(catalog=b"/Extra 4 0 R", more=tuple(chain))))

	def test_a_clean_pdf_is_not_refused(self):
		cases = {
			"blank page made by a PDF library": blank_pdf_from_writer(),
			"blank page written by hand": pdf_with(),
			"link to a web address, and a text that says JavaScript": pdf_with(
				catalog=b"/Lang (JavaScript)",
				page=b"/Annots [4 0 R]",
				more=(
					b"<< /Type /Annot /Subtype /Link /Rect [0 0 10 10] "
					b"/A << /S /URI /URI (https://example.com/JavaScript) >> >>",
				),
			),
			"cycle of references with nothing in it": pdf_with(
				catalog=b"/Extra 4 0 R",
				more=(b"<< /Next 5 0 R >>", b"<< /Prev 4 0 R >>"),
			),
		}
		for name, content in cases.items():
			with self.subTest(name):
				self.assertFalse(pdf_contains_js(content))

	def test_a_very_long_chain_without_script_is_not_refused(self):
		length = 3000
		chain = [b"<< /Next %d 0 R >>" % (number + 1) for number in range(4, 4 + length - 1)]
		chain.append(b"<< >>")
		self.assertFalse(pdf_contains_js(pdf_with(catalog=b"/Extra 4 0 R", more=tuple(chain))))

	def test_nesting_too_deep_to_follow_is_refused(self):
		# the walk cannot say there is no script in what it will not read to the end
		depth = 150
		self.assertTrue(pdf_contains_js(pdf_with(catalog=b"/Deep " + b"[" * depth + b"]" * depth)))
