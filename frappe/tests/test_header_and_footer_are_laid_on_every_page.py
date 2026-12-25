# //// Neoffice — added file (no upstream equivalent). The header and the footer of a print go over every page of its body
# //// (pdf_generator/pdf_merge.py): pypdf 7 refuses to change the pages of a reader. Plain unittest: no site, no database.
import unittest
from io import BytesIO
from types import SimpleNamespace

from pypdf import PdfReader, PdfWriter

from frappe.utils.pdf_generator.pdf_merge import PDFTransformer


def drawn(height: int, *texts: str) -> PdfReader:
	"""A PDF as Chrome hands it over: one page for each text, written 10 points above its bottom."""
	bodies = [
		b"<< /Type /Catalog /Pages 2 0 R >>",
		b"<< /Type /Pages /Count %d /Kids [%s] >>"
		% (len(texts), b" ".join(b"%d 0 R" % (4 + 2 * i) for i in range(len(texts)))),
		b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
	]
	for i, text in enumerate(texts):
		content = b"BT /F1 12 Tf 10 10 Td (%s) Tj ET" % text.encode()
		bodies.append(
			b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 %d] /Resources << /Font << /F1 3 0 R >> >>"
			b" /Contents %d 0 R >>" % (height, 5 + 2 * i)
		)
		bodies.append(b"<< /Length %d >>\nstream\n%s\nendstream" % (len(content), content))
	out, offsets = b"%PDF-1.7\n", []
	for number, body in enumerate(bodies, 1):
		offsets.append(len(out))
		out += b"%d 0 obj\n" % number + body + b"\nendobj\n"
	xref_at = len(out)
	out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(bodies) + 1)
	out += b"".join(b"%010d 00000 n \n" % offset for offset in offsets)
	out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(bodies) + 1, xref_at)
	return PdfReader(BytesIO(out))


def heights(page) -> dict[str, float]:
	"""What is written on a page, and how high."""
	found = {}

	def visit(text, transform, matrix, *_font):
		if text.strip():
			found[text.strip()] = round(matrix[4] * transform[1] + matrix[5] * transform[3] + transform[5])

	page.extract_text(visitor_text=visit)
	return found


class TestHeaderAndFooterAreLaidOnEveryPage(unittest.TestCase):
	def printed(self, header=None, footer=None, dynamic=False, designer=False, output=None, **options):
		browser = SimpleNamespace(
			body_pdf=drawn(100, "body 1", "body 2", "body 3"),
			header_pdf=header,
			footer_pdf=footer,
			is_header_dynamic=dynamic,
			is_footer_dynamic=dynamic,
			is_print_designer=designer,
			options=options,
		)
		return PDFTransformer(browser).transform_pdf(output=output)

	def pages(self, made, password=None):
		return [heights(page) for page in PdfReader(BytesIO(made), password=password).pages]

	def test_one_letterhead_goes_on_every_page_above_and_below_the_body(self):
		made = self.printed(drawn(40, "head"), drawn(30, "foot"))
		self.assertEqual(
			self.pages(made), [{f"body {n}": 40, "head": 140, "foot": 10} for n in (1, 2, 3)]
		)  # the body stands above a footer of 30, the header above a body of 100
		self.assertEqual({float(p.mediabox.top) for p in PdfReader(BytesIO(made)).pages}, {170.0})

	def test_a_letterhead_that_changes_goes_page_by_page(self):
		made = self.printed(
			drawn(40, "head 1", "head 2", "head 3"), drawn(30, "foot 1", "foot 2", "foot 3"), dynamic=True
		)
		self.assertEqual(
			self.pages(made), [{f"body {n}": 40, f"head {n}": 140, f"foot {n}": 10} for n in (1, 2, 3)]
		)

	def test_a_designed_format_has_its_first_and_its_last_page(self):
		made = self.printed(drawn(40, "first", "odd", "even", "last"), designer=True)
		self.assertEqual(
			[sorted(page) for page in self.pages(made)],
			[["body 1", "first"], ["body 2", "odd"], ["body 3", "last"]],
		)

	def test_a_password_closes_the_file(self):
		made = self.printed(drawn(40, "head"), password="secret")
		self.assertTrue(PdfReader(BytesIO(made)).is_encrypted)
		self.assertEqual([len(page) for page in self.pages(made, "secret")], [2, 2, 2])

	def test_several_documents_are_added_to_one_file(self):
		output = PdfWriter()
		for _ in range(2):
			self.assertIs(self.printed(drawn(40, "head"), drawn(30, "foot"), output=output), output)
		made = BytesIO()
		output.write(made)
		self.assertEqual([len(page) for page in self.pages(made.getvalue())], [3] * 6)
