from werkzeug.wrappers import Response

import frappe
from frappe.permissions import handle_does_not_exist_error
from frappe.utils.error import log_error_snapshot  # //// Neoffice — see handle_exception
from frappe.website.page_renderers.error_page import ErrorPage
from frappe.website.page_renderers.not_found_page import NotFoundPage
from frappe.website.page_renderers.not_permitted_page import NotPermittedPage
from frappe.website.page_renderers.redirect_page import RedirectPage
from frappe.website.path_resolver import PathResolver


def get_response(path=None, http_status_code=200) -> Response:
	"""Resolves path and renders page"""
	path = path or frappe.local.request.path
	endpoint = path

	try:
		path_resolver = PathResolver(path, http_status_code)
		endpoint, renderer_instance = path_resolver.resolve()
		return renderer_instance.render()

	except Exception as e:
		return handle_exception(e, endpoint, path, http_status_code)


@handle_does_not_exist_error
def handle_exception(e, endpoint, path, http_status_code):
	if isinstance(e, frappe.Redirect):
		return RedirectPage(endpoint or path, e.http_status_code).render()

	if isinstance(e, frappe.PermissionError):
		return NotPermittedPage(endpoint, http_status_code, exception=e).render()

	if isinstance(e, frappe.PageDoesNotExistError):
		return NotFoundPage(endpoint).render()

	# //// Neoffice — a page the server fails to build leaves a trace. Upstream answers its error page and writes nothing,
	# //// and the page hides the cause where `allow_error_traceback` is off: a 500 seen once could never be explained. It is
	# //// logged as the API does it (deferred: the transaction of a GET is rolled back). A refusal (4xx) says why by itself.
	# //// Not while the search index draws every public page (website_search.py): it has no visitor, so each page that reads
	# //// the session or the form fails there, at every migration. A page that is really broken is written at its first visit.
	# //// Remove if upstream logs here.
	if getattr(e, "http_status_code", 500) >= 500 and not frappe.flags.in_website_index:
		log_error_snapshot(e)

	return ErrorPage(exception=e).render()


def get_response_content(path=None, http_status_code=200) -> str:
	response = get_response(path, http_status_code)
	return str(response.data, "utf-8")


def get_response_without_exception_handling(path=None, http_status_code=200) -> Response:
	"""Resolves path and renders page.

	Note: This doesn't do any exception handling and assumes you'll implement the exception
	handling that's required."""
	path = path or frappe.local.request.path

	path_resolver = PathResolver(path, http_status_code)
	_endpoint, renderer_instance = path_resolver.resolve()
	return renderer_instance.render()
