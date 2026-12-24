# //// Neoffice — added file (no upstream equivalent): a page that has been drawn does not hold itself in the web worker.
# //// Upstream puts the context of a page in itself (`_context_dict`), so only Python's collection could free it, and the
# //// desk's page carries every translation of the site: twenty tabs opened took one worker from 310 to 683 MB (Frappe 16,
# //// 24.12.2026). The first test fails without BaseTemplatePage.build_response; the second holds the page that comes from
# //// the cache.
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import set_request
from frappe.website.page_renderers.base_template_page import BaseTemplatePage
from frappe.website.serve import get_response


def forget_the_request():
	if hasattr(frappe.local, "request"):
		del frappe.local.request


class TestNeofficeADrawnPageLetsGoOfItsContext(FrappeTestCase):
	def setUp(self):
		self.addCleanup(frappe.set_user, frappe.session.user)
		self.addCleanup(forget_the_request)
		frappe.set_user("Guest")

	def test_a_page_is_drawn_with_its_whole_context_then_no_longer_holds_itself(self):
		build_response, whole, contexts = BaseTemplatePage.build_response, [], []

		def once_drawn(page, *args, **kwargs):
			whole.append(page.context._context_dict is page.context)  # the navbar and the footer have read it
			contexts.append(page.context)
			return build_response(page, *args, **kwargs)

		set_request(method="GET", path="/login")
		with patch.object(BaseTemplatePage, "build_response", once_drawn):
			response = get_response()
		self.assertEqual((response.status_code, whole), (200, [True]))
		self.assertEqual([key for key, value in contexts[0].items() if value is contexts[0]], [])

	def test_a_page_kept_in_the_cache_is_answered_without_a_context(self):
		set_request(method="GET", path="/a-page")
		page = BaseTemplatePage("a-page")  # as `cache_html` leaves it: nothing was drawn
		self.assertEqual(page.build_response("<p>kept</p>").status_code, 200)
