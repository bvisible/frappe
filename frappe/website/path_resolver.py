import os
import re

import werkzeug.routing.exceptions
from werkzeug.routing import Rule

import frappe
from frappe.website.page_renderers.document_page import DocumentPage
from frappe.website.page_renderers.list_renderer import ListPage
from frappe.website.page_renderers.not_found_page import NotFoundPage
from frappe.website.page_renderers.print_page import PrintPage
from frappe.website.page_renderers.redirect_page import RedirectPage
from frappe.website.page_renderers.static_page import StaticPage
from frappe.website.page_renderers.template_page import TemplatePage
from frappe.website.page_renderers.web_form import WebFormPage
from frappe.website.router import evaluate_dynamic_routes
from frappe.website.utils import can_cache, check_if_webform_exists, get_home_page


def _is_frappe_test_fixture(endpoint: str) -> bool:
	if endpoint != "_test" and not endpoint.startswith("_test/"):
		return False
	www = os.path.join(frappe.get_app_path("frappe"), "www")
	target = os.path.normpath(os.path.join(www, endpoint))
	if os.path.commonpath((www, target)) != www:
		return False
	return any(os.path.exists(target + suffix) for suffix in ("", ".html", ".md", "/index.html", "/index.md"))


# //// Neoffice — what a website in maintenance keeps serving (neoffice-maintenance#2171). A Website Profile in
# //// maintenance (an instance without a showcase site) closed every route but the desk's, and the pages a customer is
# //// SENT to closed with the showcase: the follow-up link of a job, a quotation to accept, a payment, the customer
# //// portal answered « The site will be available soon ». Only the showcase closes now. Stays open:
# ////   · the infrastructure: the desk, the API, files, login;
# ////   · an app mounted by a route rule (`/<app>/<path:app_path>`): an application, not the showcase — the rule
# ////     webshop's own maintenance veil follows for signed-in users since neoffice-maintenance#1325;
# ////   · the customer's service pages (customer_service_route): every route an app declares in its hooks.py,
# ////     `website_maintenance_open_routes` (the pages it sends a customer to; frappe's own are in frappe/hooks.py),
# ////     and the customer portal, the routes of the portal menu (`standard_portal_menu_items`, Portal Settings).
# ////     Webshop's maintenance veil opens these too.
# //// A route opens itself and what follows it (`job` opens /job and /job/<x>, never /jobs); each page then applies its
# //// own permissions. No list of another app's pages lives here: an app installed tomorrow declares its own.
MAINTENANCE_INFRASTRUCTURE_ROUTES = (
	"app",
	"desk",  # //// Neoffice — the desk's address in Frappe 16
	"api",
	"assets",
	"files",
	"private",
	"login",
	"update-password",
	"site-offline",
	"robots.txt",
)
APP_MOUNT_SUFFIX = "<path:app_path>"


def website_route_stays_open(path: str) -> bool:
	"""Whether a website route is still served while its Website Profile is in maintenance."""
	path = (path or "").strip("/ ")
	if path.split("/", 1)[0] in MAINTENANCE_INFRASTRUCTURE_ROUTES:
		return True
	return _under_any(path, app_mount_routes()) or customer_service_route(path)


def customer_service_route(path: str) -> bool:
	"""Whether a route is a page an app sends a customer to, or a page of the customer portal."""
	return _under_any((path or "").strip("/ "), customer_service_routes())


def _under_any(path: str, routes) -> bool:
	return any(path == route or path.startswith(route + "/") for route in routes)


def app_mount_routes() -> set[str]:
	"""The first segment of every app mounted by a route rule (`/helpdesk/<path:app_path>` -> `helpdesk`)."""
	routes = []
	for rule in frappe.get_hooks("website_route_rules") or []:
		from_route = (rule.get("from_route") or "") if isinstance(rule, dict) else ""
		if from_route.endswith(APP_MOUNT_SUFFIX):
			routes.append(from_route[: -len(APP_MOUNT_SUFFIX)])
	return _clean_routes(routes)


def customer_service_routes() -> set[str]:
	"""The routes the apps declare in `website_maintenance_open_routes`, and the routes of the customer portal."""
	routes = list(frappe.get_hooks("website_maintenance_open_routes") or [])
	for hook in ("standard_portal_menu_items", "portal_menu_items"):
		routes.extend(
			(item or {}).get("route") for item in frappe.get_hooks(hook) or [] if isinstance(item, dict)
		)
	settings = frappe.get_cached_doc("Portal Settings")
	routes.extend(row.route for row in (settings.get("custom_menu") or []) if row.get("enabled"))
	return _clean_routes(routes)


def _clean_routes(routes) -> set[str]:
	return {route.strip("/ ") for route in routes if isinstance(route, str) and route.strip("/ ")}


def sees_through_maintenance() -> bool:
	"""Staff keeps seeing the real site behind its maintenance page: that IS the preview.

	Staff was System Manager or Website Manager. In Neoffice System Manager belongs to Administrator alone, so that
	locked every employee out of the pages and apps an instance in maintenance still runs (/pos, /drive, the mail
	page…); a desk user is a member of staff. A customer (Website User) and a visitor meet the maintenance page."""
	# //// Neoffice — the site build's own render sees the page it wrote (2026-11-18): builder's visual check looks at every page
	# //// through the loopback, and neoffice_theme flags that request (server_side_render) only when it comes from the machine
	# //// itself and names its site. The offline switch already honoured the flag; this gate did not, and every page of a site
	# //// built while in maintenance was published without being looked at, the check seeing the maintenance page instead.
	if frappe.local.flags.get("server_side_render"):
		return True
	user = frappe.session.user
	if not user or user == "Guest":
		return False
	roles = frappe.get_roles()
	if "System Manager" in roles or "Website Manager" in roles:
		return True
	return frappe.get_cached_value("User", user, "user_type") == "System User"


class PathResolver:
	__slots__ = ("http_status_code", "path")

	def __init__(self, path, http_status_code=None):
		self.path = path.strip("/ ")
		self.http_status_code = http_status_code

	def resolve(self):
		"""Return endpoint and a renderer instance that can render the endpoint."""
		request = frappe._dict()
		if hasattr(frappe.local, "request"):
			request = frappe.local.request or request

		# WARN: Hardcoded for better performance
		if self.path == "desk" or self.path.startswith("desk/"):
			return "desk", TemplatePage("desk", self.http_status_code)

		# check if the request url is in 404 list
		if request.url and can_cache() and frappe.cache.hget("website_404", request.url):
			return self.path, NotFoundPage(self.path)

		# //// Neoffice per-site maintenance: a Website Profile with maintenance_mode=1
		# //// serves the branded /site-offline page (503) to visitors on the routes of its
		# //// showcase website — other profiles on the same instance keep serving normally, so
		# //// one shop can be under maintenance while the main site stays up. What stays open
		# //// (the customer's service pages, the apps, the portal) and who sees through it:
		# //// website_route_stays_open and sees_through_maintenance above (neoffice-maintenance#2171).
		# //// Placed before redirects/renderers so nothing can leak around it.
		profile = getattr(frappe.local, "website_profile_doc", None)
		if (
			profile is not None
			and profile.get("maintenance_mode")
			and not website_route_stays_open(self.path)
			and not sees_through_maintenance()
		):
			return "site-offline", TemplatePage("site-offline", 503)

		try:
			resolve_redirect(self.path, request.query_string)
		except frappe.Redirect as e:
			return frappe.flags.redirect_location, RedirectPage(self.path, e.http_status_code)

		if frappe.get_hooks("website_path_resolver"):
			for handler in frappe.get_hooks("website_path_resolver"):
				endpoint = frappe.get_attr(handler)(self.path)
		else:
			try:
				endpoint = resolve_path(self.path)
			except werkzeug.routing.exceptions.RequestRedirect as e:
				frappe.flags.redirect_location = e.new_url
				return frappe.flags.redirect_location, RedirectPage(e.new_url, e.code)

		if not (frappe.conf.developer_mode or frappe.conf.allow_tests) and _is_frappe_test_fixture(endpoint):
			return endpoint, NotFoundPage(endpoint)

		custom_renderers = self.get_custom_page_renderers()
		renderers = [
			*custom_renderers,
			StaticPage,
			WebFormPage,
			DocumentPage,
			TemplatePage,
			PrintPage,
			ListPage,
		]

		for renderer in renderers:
			renderer_instance = renderer(endpoint, self.http_status_code)
			if renderer_instance.can_render():
				return endpoint, renderer_instance

		return endpoint, NotFoundPage(endpoint)

	def is_valid_path(self):
		_endpoint, renderer_instance = self.resolve()
		return not isinstance(renderer_instance, NotFoundPage)

	@staticmethod
	def get_custom_page_renderers():
		import click

		custom_renderers = []
		for renderer_path in frappe.get_hooks("page_renderer") or []:
			try:
				renderer = frappe.get_attr(renderer_path)
				if not hasattr(renderer, "can_render"):
					click.echo(f"{renderer.__name__} does not have can_render method")
					continue
				if not hasattr(renderer, "render"):
					click.echo(f"{renderer.__name__} does not have render method")
					continue

				custom_renderers.append(renderer)

			except Exception:
				click.echo(f"Failed to load page renderer. Import path: {renderer_path}")

		return custom_renderers


def resolve_redirect(path, query_string=None):
	"""
	Resolve redirects from hooks

	Example:

	                website_redirect = [
	                                # absolute location
	                                {"source": "/from", "target": "https://mysite/from"},

	                                # relative location
	                                {"source": "/from", "target": "/main"},

	                                # use regex
	                                {"source": r"/from/(.*)", "target": r"/main/\1"}
	                                # use r as a string prefix if you use regex groups or want to escape any string literal
	                ]
	"""

	def raise_redirect(redirect_location, status_code=301, forward_query_params=False):
		if forward_query_params and query_string:
			separator = "&" if "?" in redirect_location else "?"
			redirect_location += separator + frappe.safe_decode(query_string)
		frappe.flags.redirect_location = redirect_location
		raise frappe.Redirect(status_code)

	# //// Neoffice website switch: an offline site (Website Profile.website_online=0,
	# //// the fleet default) serves no public website — its root goes to the desk.
	# //// Keyed on the key EXISTING in the profile dict so a profiles-map cached by a
	# //// pre-switch neoffice_theme keeps the historical behavior instead of going
	# //// dark. Placed before the redirect cache: flipping the switch acts instantly.
	# //// The site build's own render is let through: neoffice_theme flags the loopback
	# //// request that names its profile (frappe.local.flags.server_side_render), and
	# //// builder's website switch reads the same flag. Without it the visual check
	# //// reviewed the login page as the home of two client sites (2026-09-09).
	profile = getattr(frappe.local, "website_profile_doc", None)
	if (
		profile is not None
		and "website_online" in profile
		and not profile.get("website_online")
		and not path.strip("/ ")
		# //// Neoffice — see the block marker above: lets server-side render through (6c7f080a6e)
		and not frappe.local.flags.get("server_side_render")
	):
		frappe.flags.redirect_location = "/desk"  # //// Neoffice — Frappe 16 moved the desk from /app to /desk
		# //// Neoffice — a signed-in customer has no desk: the desk address answered « Not permitted », a dead end
		# //// behind `/` and every « Home » link of an offline site (neoffice-maintenance#2122). /me always exists and
		# //// redirects nowhere: the site's home would be `/` again, and a loop.
		if (
			frappe.session.user != "Guest"
			and frappe.get_cached_value("User", frappe.session.user, "user_type") == "Website User"
		):
			frappe.flags.redirect_location = "/me"
		raise frappe.Redirect

	redirects = frappe.get_hooks("website_redirects")
	use_cache = not (query_string and any(rule.get("match_with_query_string") for rule in redirects))

	# //// Neoffice multi-site: a Website Profile that defines its own home page owns
	# //// its root — app-level "/" redirects (e.g. desk-first apps like suite) must
	# //// not capture the root of secondary websites. Redirect decisions are also
	# //// cached per profile so domains sharing one site never reuse each other's.
	profile = getattr(frappe.local, "website_profile_doc", None)
	skip_root_redirects = bool(profile and profile.get("home_route"))
	cache_scope = f"{getattr(frappe.local, 'website_profile', None) or 'default'}:"

	redirect_to = frappe.cache.hget("website_redirects", cache_scope + (path or "/")) if use_cache else None
	if redirect_to:
		if isinstance(redirect_to, dict):
			raise_redirect(
				redirect_to["path"],
				redirect_to.get("status_code", 301),
				redirect_to.get("forward_query_parameters", False),
			)
		frappe.flags.redirect_location = redirect_to
		raise frappe.Redirect

	if redirect_to is False:
		return

	redirects = redirects + [
		{
			"source": r.source,
			"target": r.target,
			"redirect_http_status": r.redirect_http_status,
			"forward_query_parameters": r.get("forward_query_parameters"),
		}
		for r in (frappe.get_website_settings("route_redirects") or [])
	]

	if not redirects:
		return

	for rule in redirects:
		pattern = rule["source"].strip("/ ") + "$"
		# //// Neoffice — a profile owning its home skips the root redirects (79adeb931a, see above)
		if skip_root_redirects and rule["source"].strip("/ ") == "":
			continue
		path_to_match = path
		if query_string and rule.get("match_with_query_string"):
			path_to_match = path + "?" + frappe.safe_decode(query_string)

		try:
			match = re.match(pattern, path_to_match)
		except re.error:
			frappe.log_error("Broken Redirect: " + pattern)

		if match:
			redirect_to = re.sub(pattern, rule["target"], path_to_match)
			status_code = rule.get("redirect_http_status") or 301

			if use_cache:
				frappe.cache.hset(
					# //// Neoffice — cached per Website Profile, upstream keys by path only (79adeb931a 2026-07-08
					# //// "feat(multi-site): root redirects skipped for profiles owning their home + per-profile redirect cache")
					"website_redirects",
					cache_scope + (path or "/"),
					{
						"path": redirect_to,
						"status_code": status_code,
						"forward_query_parameters": rule.get("forward_query_parameters"),
					},
				)

			raise_redirect(redirect_to, status_code, rule.get("forward_query_parameters"))

	if use_cache:
		# //// Neoffice — the "no redirect here" answer upstream 16 caches is per Website Profile too (79adeb931a)
		frappe.cache.hset("website_redirects", cache_scope + (path or "/"), False)


def resolve_path(path):
	if not path:
		path = "index"

	if path.endswith(".html"):
		path = path[:-5]

	if path == "index":
		path = get_home_page()

	frappe.local.path = path

	if path != "index":
		path = resolve_from_map(path)

	return path


def resolve_from_map(path):
	"""transform dynamic route to a static one from hooks and route defined in doctype"""
	rules = [
		Rule(r["from_route"], endpoint=r["to_route"], defaults=r.get("defaults")) for r in get_website_rules()
	]

	return evaluate_dynamic_routes(rules, path) or path


def get_website_rules():
	"""Get website route rules from hooks and DocType route"""

	def _get():
		rules = list(frappe.get_hooks("website_route_rules"))
		for d in frappe.get_all("DocType", "name, route", dict(has_web_view=1)):
			if d.route:
				rules.append(dict(from_route="/" + d.route.strip("/"), to_route=d.name))

		return rules

	if frappe._dev_server:
		# dont cache in development
		return _get()

	return frappe.cache.get_value("website_route_rules", _get)


def validate_path(path: str):
	if not PathResolver(path).is_valid_path():
		frappe.throw(frappe._("Path {0} it not a valid path").format(frappe.bold(path)))
