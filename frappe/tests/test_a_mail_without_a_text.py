# //// Neoffice — added file (no upstream equivalent): a mail without a text is rendered, as upstream renders it
# Copyright (c) 2027, bVisible and contributors
# License: MIT. See LICENSE
from frappe.email.email_body import get_formatted_html
from frappe.tests import IntegrationTestCase


class TestAMailWithoutAText(IntegrationTestCase):
	def test_it_is_rendered(self):
		# our search for a signature in the text raised « argument of type 'NoneType' is not a container »
		for text in (None, ""):
			rendered = get_formatted_html("A document", text)
			self.assertIn("<", rendered)
			self.assertNotIn(">None<", rendered.replace(" ", "").replace("\n", ""))
