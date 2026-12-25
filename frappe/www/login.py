# Copyright (c) 2015, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE


from urllib.parse import urljoin, urlparse

import frappe
import frappe.utils
from frappe import _
from frappe.apps import get_default_path
from frappe.auth import LoginManager  # //// Neoffice — get_app_logo dropped (2bbbac40c0)
from frappe.rate_limiter import rate_limit
from frappe.utils import cint, get_request_host, get_url, get_user_by_email
from frappe.utils.data import escape_html
from frappe.utils.html_utils import get_icon_html
from frappe.utils.jinja import guess_is_path
from frappe.utils.oauth import get_oauth2_authorize_url, get_oauth_keys, redirect_post_login
from frappe.utils.password import get_decrypted_password
from frappe.website.utils import get_home_page

no_cache = True


def get_context(context):
	from frappe.integrations.frappe_providers.frappecloud_billing import get_site_login_url
	from frappe.utils.frappecloud import on_frappecloud

	redirect_to = frappe.local.request.args.get("redirect-to")
	redirect_to = sanitize_redirect(redirect_to)

	# //// Neoffice — ?relogin=1: the escape hatch for « signed in but not
	# //// permitted » (see NotPermittedPage). /login normally bounces a live
	# //// session away, which trapped Website Users on desk 403s in a loop.
	# //// An explicit relogin logs the current session out and falls through
	# //// to the form. The commit is required: a GET request rolls back at
	# //// the end, and the deleted session would silently come back.
	if frappe.session.user != "Guest" and frappe.local.request.args.get("relogin"):
		frappe.local.login_manager.logout()
		frappe.db.commit()
		frappe.set_user("Guest")

	if frappe.session.user != "Guest":
		if not redirect_to:
			if frappe.session.data.user_type == "Website User":
				redirect_to = get_default_path() or get_home_page()
			else:
				redirect_to = get_default_path() or "/desk"

		if redirect_to != "login":
			frappe.local.flags.redirect_location = redirect_to
			raise frappe.Redirect

	context.no_header = True
	context.for_test = "login.html"
	# //// Neoffice — upstream: `context["title"] = "Login"`, never translated. A Builder chrome
	# //// prints the title as is, so every French login page read « LOGIN » (#365).
	context["title"] = _("Login")
	context["hide_login"] = True  # dont show login link on login page again.
	context["provider_logins"] = []
	context["disable_signup"] = cint(frappe.get_website_settings("disable_signup"))
	context["show_footer_on_login"] = cint(frappe.get_website_settings("show_footer_on_login"))
	context["disable_user_pass_login"] = cint(frappe.get_system_settings("disable_user_pass_login"))
	# //// Neoffice — upstream: `get_app_logo()` (Navbar/Website Settings, then the apps' logos), imported from
	# //// navbar_settings. Ours always shows /files/logo-default.png (2bbbac40c0 2026-04-10 "fix(login):
	# //// hardcode logo path and use company name on login page"); the commit gives no other reason.
	context["logo"] = "/files/logo-default.png"
	# //// Neoffice — the login page is titled with the default company; guarded because
	# //// Global Defaults is an erpnext doctype and a bench without erpnext has no such single.
	default_company = None
	if frappe.db.exists("DocType", "Global Defaults"):
		default_company = frappe.db.get_single_value("Global Defaults", "default_company")
	context["app_name"] = (
		# //// Neoffice — the default company comes first, before upstream's chain (2bbbac40c0)
		default_company or frappe.get_website_settings("app_name") or frappe.get_system_settings("app_name") or _("Frappe")
	)

	signup_form_template = frappe.get_hooks("signup_form_template")
	if signup_form_template and len(signup_form_template):
		path = signup_form_template[-1]
		if not guess_is_path(path):
			path = frappe.get_attr(signup_form_template[-1])()
	else:
		path = "frappe/templates/signup.html"

	if path:
		context["signup_form_template"] = frappe.get_template(path).render()

	providers = frappe.get_all(
		"Social Login Key",
		filters={"enable_social_login": 1},
		fields=["name", "client_id", "base_url", "provider_name", "icon"],
		order_by="name",
	)

	for provider in providers:
		client_secret = get_decrypted_password(
			"Social Login Key", provider.name, "client_secret", raise_exception=False
		)
		if not client_secret:
			continue

		icon = None
		if provider.icon:
			if provider.provider_name == "Custom":
				icon = get_icon_html(provider.icon, small=True)
			else:
				icon = f"<img src={escape_html(provider.icon)!r} alt={escape_html(provider.provider_name)!r}>"

		if provider.client_id and provider.base_url and get_oauth_keys(provider.name):
			context.provider_logins.append(
				{
					"name": provider.name,
					"provider_name": provider.provider_name,
					"auth_url": get_oauth2_authorize_url(provider.name, redirect_to),
					"icon": icon,
				}
			)
			context["social_login"] = True

	if cint(frappe.db.get_value("LDAP Settings", "LDAP Settings", "enabled")):
		from frappe.integrations.doctype.ldap_settings.ldap_settings import LDAPSettings

		context["ldap_settings"] = LDAPSettings.get_ldap_client_settings()

	login_label = [_("Email")]

	if frappe.utils.cint(frappe.get_system_settings("allow_login_using_mobile_number")):
		login_label.append(_("Mobile"))

	if frappe.utils.cint(frappe.get_system_settings("allow_login_using_user_name")):
		login_label.append(_("Username"))

	context["login_label"] = " / ".join(login_label)

	# //// Neoffice — offered only where a code can actually be mailed (a default outgoing account exists): a code
	# //// nobody receives would lock out an account that has no password. See frappe/passwordless.py.
	from frappe.passwordless import is_enabled as passwordless_is_enabled

	context["login_with_email_link"] = passwordless_is_enabled()

	return context


@frappe.whitelist(allow_guest=True)
def login_via_token(login_token: str):
	sid = frappe.cache.get_value(f"login_token:{login_token}", expires=True)
	if not sid:
		frappe.respond_as_web_page(_("Invalid Request"), _("Invalid Login Token"), http_status_code=417)
		return

	frappe.local.form_dict.sid = sid
	frappe.local.login_manager = LoginManager()

	redirect_post_login(
		desk_user=frappe.db.get_value("User", frappe.session.user, "user_type") == "System User"
	)


def get_login_with_email_link_ratelimit() -> int:
	return frappe.get_system_settings("rate_limit_email_link_login") or 5


@frappe.whitelist(allow_guest=True, methods=["POST"])  # nosemgrep: guest-whitelisted-method
@rate_limit(limit=get_login_with_email_link_ratelimit, seconds=60 * 60)
def send_login_link(email: str, redirect_to: str | None = None):
	# //// Neoffice — upstream minted a key that `login_via_key` consumes on the GET that opens the link: a mail
	# //// scanner burns it, it skips two-factor authentication, it lands on /me, and the answer told a known address
	# //// from an unknown one. Everything that asks for a link now gets frappe/passwordless.py: a code AND a link
	# //// that only a button signs in with, 2FA users left to their password, the same answer for every address.
	# //// `login_via_key` below stays only for the links already in a mailbox when this shipped (10 minutes); drop it
	# //// with `_generate_temporary_login_link` once the fork stops carrying its test. The upstream body of this
	# //// function (key, `login_with_email_link` template, sendmail) is in frappe/frappe's history of this file.
	from frappe.passwordless import request_code

	# //// Neoffice — 16: the page sends where to go after signing in; passwordless keeps a path of this site only
	return request_code(email, redirect_to)


def _generate_temporary_login_link(email: str, expiry: int, redirect_to: str | None = None):
	assert isinstance(email, str)

	user = get_user_by_email(email, enabled=True)
	if not user:
		frappe.throw(_("No active user found with email address {0}").format(email), frappe.DoesNotExistError)
	key = frappe.generate_hash()
	frappe.cache.set_value(f"one_time_login_key:{key}", user, expires_in_sec=expiry * 60)
	if redirect_to:
		frappe.cache.set_value(f"one_time_login_redirect:{key}", redirect_to, expires_in_sec=expiry * 60)

	return get_url(f"/api/method/frappe.www.login.login_via_key?key={key}", allow_header_override=False)


@frappe.whitelist(allow_guest=True, methods=["GET"])  # nosemgrep: guest-whitelisted-method
@rate_limit(limit=get_login_with_email_link_ratelimit, seconds=60 * 60)
def login_via_key(key: str):
	cache_key = f"one_time_login_key:{key}"
	user = frappe.cache.get_value(cache_key)
	redirect_key = f"one_time_login_redirect:{key}"
	redirect_to = frappe.cache.get_value(redirect_key)

	if user:
		frappe.cache.delete_value([cache_key, redirect_key])
		frappe.local.login_manager.login_as(user)

		redirect_post_login(
			desk_user=frappe.db.get_value("User", frappe.session.user, "user_type") == "System User",
			redirect_to=redirect_to,
		)
	else:
		frappe.respond_as_web_page(
			_("Not Permitted"),
			_("The link you trying to login is invalid or expired."),
			http_status_code=403,
			indicator_color="red",
		)


def sanitize_redirect(redirect: str | None) -> str | None:
	"""Only allow redirect on same domain.

	Allowed redirects:
	- Same host e.g. https://frappe.localhost/path
	- Just path e.g. /app gets converted to https://frappe.localhost/app
	"""
	if not redirect:
		return redirect

	parsed_redirect = urlparse(redirect)

	request_host = get_request_host(frappe.local.request)
	output_parsed_url = parsed_redirect._replace(netloc=request_host, scheme=frappe.local.request.scheme)
	if parsed_redirect.netloc:
		if request_host != parsed_redirect.netloc:
			output_parsed_url = output_parsed_url._replace(path="/desk")
		else:
			output_parsed_url = output_parsed_url._replace(path=parsed_redirect.path)

	return output_parsed_url.geturl()
