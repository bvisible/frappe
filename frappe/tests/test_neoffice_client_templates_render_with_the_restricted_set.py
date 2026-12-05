# //// Neoffice — added file (no upstream equivalent): what a client writes in its site (a print format, a letter head,
# //// an email template, a newsletter, a webhook, a web template, a print layout) renders with the restricted Jinja set:
# //// it reads, it never writes in the database (neoffice-maintenance#3807).
from jinja2.exceptions import UndefinedError

import frappe
from frappe.integrations.doctype.webhook.webhook import get_webhook_data
from frappe.tests.utils import FrappeTestCase
from frappe.utils.print_format import render_letterhead_for_print
from frappe.utils.weasyprint import PrintFormatGenerator
from frappe.www.printview import get_rendered_template

PREFIX = "_Test Neoffice 3807"
UNTOUCHED = "untouched by any template"
# The write a template tries: a new document. The read-only guard of frappe.render_template refuses an UPDATE
# (set_value, save) but let this INSERT through, from every kind of template. The restricted set has no new_doc:
# the call raises (AttributeError, or an error frappe makes of it when it renders a print format).
WRITE = "{{ frappe.new_doc('Note').update({'title': '%s'}).insert(ignore_permissions=True) }}" % PREFIX
REFUSED = (AttributeError, UndefinedError, frappe.ValidationError)


class TestClientTemplatesRenderWithTheRestrictedSet(FrappeTestCase):
	def setUp(self):
		self.todo = frappe.get_doc({"doctype": "ToDo", "description": UNTOUCHED}).insert(
			ignore_permissions=True
		)
		self.addCleanup(frappe.delete_doc, "ToDo", self.todo.name, force=True, ignore_permissions=True)
		self.addCleanup(frappe.db.delete, "Note", {"title": PREFIX})
		self.write = WRITE

	def assert_untouched(self):
		self.assertEqual(frappe.db.count("Note", {"title": PREFIX}), 0)

	def print_format(self, html, standard="No"):
		return frappe.get_doc(
			{
				"doctype": "Print Format",
				"name": PREFIX,
				"doc_type": "ToDo",
				"standard": standard,
				"custom_format": 1,
				"print_format_type": "Jinja",
				"html": html,
			}
		)

	def render(self, print_format, **kwargs):
		kwargs.setdefault("no_letterhead", 1)
		return get_rendered_template(doc=self.todo, print_format=print_format, **kwargs)

	def test_a_print_format_written_in_the_site_cannot_write(self):
		with self.assertRaises(REFUSED):
			self.render(self.print_format(self.write))
		self.assert_untouched()

	def test_a_print_format_written_in_the_site_still_reads(self):
		html = (
			"<p>{{ doc.description }}|{{ frappe.db.get_value('ToDo', doc.name, 'description') }}"
			"|{{ frappe.get_doc('ToDo', doc.name).description }}</p>"
		)
		self.assertIn(f"{UNTOUCHED}|{UNTOUCHED}|{UNTOUCHED}", self.render(self.print_format(html)))

	def test_a_document_read_in_the_restricted_set_gives_its_child_table(self):
		"""A print format reads an invoice and loops on its rows: `doc.items` is the child table, not dict.items."""
		from frappe.utils.safe_exec import SafeDoc

		jenv = frappe.get_jenv(restrict_globals=True)
		document = SafeDoc({"doctype": "Sales Invoice", "items": [{"item_code": "A"}, {"item_code": "B"}]})
		template = (
			"{% for row in document.items %}{{ row.item_code }}{% endfor %}|{{ totals.items()|list|length }}"
		)
		self.assertEqual(jenv.from_string(template).render(document=document, totals={"net": 1}), "AB|1")

	def test_a_shipped_print_format_keeps_the_full_set(self):
		"""A standard format is the app's (only a developer saves one): it may call the methods of a meta or a
		document, which the restricted set hands over as plain dicts."""
		html = "<p>{{ frappe.get_meta('ToDo').get_label('description') }}</p>"
		self.assertIn("Description", self.render(self.print_format(html, standard="Yes")))

	def test_a_letter_head_cannot_write(self):
		letter_head = frappe.get_doc(
			{"doctype": "Letter Head", "letter_head_name": PREFIX, "source": "HTML", "content": self.write}
		).insert(ignore_permissions=True)
		self.addCleanup(
			frappe.delete_doc, "Letter Head", letter_head.name, force=True, ignore_permissions=True
		)

		with self.assertRaises(REFUSED):
			self.render(
				self.print_format("<p>{{ doc.name }}</p>"), no_letterhead=0, letterhead=letter_head.name
			)
		self.assert_untouched()
		with self.assertRaises(REFUSED):
			render_letterhead_for_print(letter_head.name, {"name": self.todo.name})
		self.assert_untouched()

	def test_an_email_template_cannot_write(self):
		template = frappe.get_doc({"doctype": "Email Template", "subject": "Hello", "response": self.write})
		with self.assertRaises(REFUSED):
			template.get_formatted_email(self.todo.as_dict())
		self.assert_untouched()

	def test_a_newsletter_cannot_write(self):
		newsletter = frappe.get_doc(
			{"doctype": "Newsletter", "subject": "Hello", "content_type": "Rich Text", "message": self.write}
		)
		with self.assertRaises(REFUSED):
			newsletter.get_message()
		self.assert_untouched()

	def test_a_webhook_cannot_write(self):
		webhook = frappe.get_doc({"doctype": "Webhook", "webhook_json": '{"value": "%s"}' % self.write})
		with self.assertRaises(REFUSED):
			get_webhook_data(self.todo, webhook)
		self.assert_untouched()

	def test_a_web_template_written_in_the_site_cannot_write(self):
		web_template = frappe.get_doc({"doctype": "Web Template", "standard": 0, "template": self.write})
		with self.assertRaises(REFUSED):
			web_template.render()
		self.assert_untouched()

	def test_the_text_of_a_print_layout_cannot_write(self):
		generator = frappe._dict(context={"doc": self.todo})
		with self.assertRaises(REFUSED):
			PrintFormatGenerator.process_margin_texts(generator, {"text_top_left": self.write})
		self.assert_untouched()

	def test_a_string_a_shipped_template_renders_cannot_write(self):
		"""An HTML field's options, a letter head or a print heading reach render_template from inside a shipped
		template, which has the full set."""
		jenv = frappe.get_jenv(restrict_globals=False)
		with self.assertRaises(REFUSED):
			jenv.from_string("{{ frappe.render_template(text, {}) }}").render(text=self.write)
		self.assert_untouched()
