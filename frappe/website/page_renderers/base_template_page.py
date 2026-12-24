import frappe
from frappe.website.doctype.website_settings.website_settings import get_website_settings
from frappe.website.page_renderers.base_renderer import BaseRenderer
from frappe.website.website_components.metatags import MetaTags


class BaseTemplatePage(BaseRenderer):
	def __init__(self, path, http_status_code=None):
		super().__init__(path=path, http_status_code=http_status_code)
		self.template_path = ""
		self.source = ""

	def init_context(self):
		self.context = frappe._dict()
		self.context.update(get_website_settings())
		self.context.update(frappe.local.conf.get("website_context") or {})
		# //// Neoffice — every page names the build: templates/base.html fetches the icon sprites
		# //// under it, so a new build is a new address and a browser never keeps a stale sprite.
		# //// Only TemplatePage set it (update_context); a DocumentPage, a product page, had none.
		self.context.build_version = frappe.utils.get_build_version()

	def add_csrf_token(self, html):
		if frappe.local.session and getattr(frappe.local.session, "data", None):
			csrf_token = frappe.local.session.data.csrf_token
			return html.replace(
				"<!-- csrf_token -->", f'<script>frappe.csrf_token = "{csrf_token}";</script>'
			)

		return html

	def post_process_context(self):
		self.tags = MetaTags(self.path, self.context).tags
		self.context.metatags = self.tags
		self.set_base_template_if_missing()
		self.set_title_with_prefix()
		self.update_website_context()
		# context sends us a new template path
		self.template_path = self.context.template or self.template_path
		self.context._context_dict = self.context
		self.set_missing_values()

	def build_response(self, data, http_status_code=None, headers=None):
		# //// Neoffice — added: the page is drawn, its context lets go of itself. `_context_dict` (above) is what
		# //// templates/base.html hands to the navbar and the footer, and a dict that holds itself is freed only by Python's
		# //// collection, which goes by the number of objects and never by their size. The desk's page carries every translation
		# //// of the site: each tab opened left some 16 MB in the web worker that served it (one worker, 20 tabs: from 310 to
		# //// 683 MB, and from 297 to 317 with this; Frappe 16, 24.12.2026).
		if context := getattr(self, "context", None):  # none when the page came from the cache
			context.pop("_context_dict", None)
		return super().build_response(data, http_status_code, headers)

	def set_base_template_if_missing(self):
		if not self.context.base_template_path:
			app_base = frappe.get_hooks("base_template")
			self.context.base_template_path = app_base[-1] if app_base else "templates/base.html"

	def set_title_with_prefix(self):
		if (
			self.context.title_prefix
			and self.context.title
			and not self.context.title.startswith(self.context.title_prefix)
		):
			self.context.title = f"{self.context.title_prefix} - {self.context.title}"

	def set_missing_values(self):
		# set using frappe.respond_as_web_page
		if hasattr(frappe.local, "response") and frappe.local.response.get("context"):
			self.context.update(frappe.local.response.context)

		# to be able to inspect the context dict
		# Use the macro "inspect" from macros.html
		# //// Neoffice multi-site: canonical follows the resolved Website Profile's
		# //// domain and the requested path (a per-profile home canonicalizes to "/",
		# //// not to its internal route).
		profile = getattr(frappe.local, "website_profile_doc", None)
		if profile and profile.get("primary_domain"):
			request = getattr(frappe.local, "request", None)
			request_path = (request.path if request is not None else "/" + self.path) or "/"
			self.context.canonical = f"https://{profile['primary_domain']}{frappe.utils.escape_html(request_path)}"
		else:
			self.context.canonical = frappe.utils.get_url(frappe.utils.escape_html(self.path))

		if "url_prefix" not in self.context:
			self.context.url_prefix = ""

		if self.context.url_prefix and self.context.url_prefix[-1] != "/":
			self.context.url_prefix += "/"

		self.context.path = self.path
		self.context.pathname = getattr(frappe.local, "path", None) if hasattr(frappe, "local") else self.path

	def update_website_context(self):
		# apply context from hooks
		update_website_context = frappe.get_hooks("update_website_context")
		for method in update_website_context:
			values = frappe.get_attr(method)(self.context)
			if values:
				self.context.update(values)
