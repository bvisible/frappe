# Copyright (c) 2021, Frappe Technologies Pvt. Ltd. and Contributors
# MIT License. See LICENSE
import base64
import binascii
from urllib.parse import quote, unquote, urlencode, urlparse

from werkzeug.wrappers import Response

import frappe
import frappe.database
import frappe.utils
import frappe.utils.user
from frappe import _
from frappe.apps import get_default_app, get_default_path
from frappe.core.doctype.activity_log.activity_log import add_authentication_log
from frappe.sessions import Session, clear_sessions, delete_session, get_expiry_in_seconds
from frappe.translate import get_language
from frappe.twofactor import (
	authenticate_for_2factor,
	confirm_otp_token,
	get_cached_user_pass,
	should_run_2fa,
)
from frappe.utils import cint, date_diff, datetime, get_datetime, today
from frappe.utils.data import get_url_to_workspace  # //// Neoffice — see home_of_a_desk_account
from frappe.utils.password import check_password, get_decrypted_password
from frappe.website.utils import get_home_page, get_role_home_page, get_role_home_page_via_hooks

SAFE_HTTP_METHODS = frozenset(("GET", "HEAD", "OPTIONS", "QUERY"))
UNSAFE_HTTP_METHODS = frozenset(("POST", "PUT", "DELETE", "PATCH"))
MAX_PASSWORD_SIZE = 512


# //// Neoffice — added, for LoginManager.set_user_info: the workspace chosen on the account, the home page of a role (as in
# //// upstream's get_home_page), then the application or the desk as Frappe 15 does. Never a page of the site.
def home_of_a_desk_account():
	if workspace := frappe.get_user().load_user_default_workspace():
		return get_url_to_workspace(workspace["name"], workspace["public"])
	return get_role_home_page() or get_role_home_page_via_hooks() or get_default_path() or "/desk"


class HTTPRequest:
	def __init__(self):
		# set frappe.local.request_ip
		self.set_request_ip()

		# load cookies
		self.set_cookies()

		# login and start/resume user session
		self.set_session()

		# set request language
		self.set_lang()

		# match csrf token from current session
		self.validate_csrf_token()

		# write out latest cookies
		frappe.local.cookie_manager.init_cookies()

	@property
	def domain(self):
		if not getattr(self, "_domain", None):
			self._domain = frappe.request.host
			if self._domain and self._domain.startswith("www."):
				self._domain = self._domain[4:]

		return self._domain

	def set_request_ip(self):
		# bench start serves requests directly, so use the address of the connection itself
		if frappe._dev_server and frappe.request and frappe.request.remote_addr:
			frappe.local.request_ip = frappe.request.remote_addr
			return

		if frappe.get_request_header("X-Forwarded-For"):
			# //// Neoffice — upstream keeps the FIRST entry (`.split(",", 1)[0]`). Only the LAST entry is written
			# //// by the proxy in front of frappe: nginx's `$proxy_add_x_forwarded_for` (the vhosts of the customers'
			# //// website domains) keeps the header as it arrived and appends the address of the connection, so the
			# //// entries before it are not the proxy's. IP restrictions (validate_ip_address, 2FA bypass), the
			# //// per-address login attempt counter and rate limits all read request_ip. Under bench's vhost
			# //// (`X-Forwarded-For $remote_addr`) the header holds one entry, so a site behind one proxy keeps the
			# //// same address. neoffice_theme already re-read it this way in before_request, which runs after the
			# //// login and the session checks done here. (neoffice-maintenance#2296)
			frappe.local.request_ip = (
				frappe.get_request_header("X-Forwarded-For").rsplit(",", 1)[-1]
			).strip()

		elif frappe.get_request_header("REMOTE_ADDR"):
			frappe.local.request_ip = frappe.get_request_header("REMOTE_ADDR")

		elif frappe.request and getattr(frappe.request, "remote_addr", None):
			frappe.local.request_ip = frappe.request.remote_addr

		else:
			frappe.local.request_ip = "127.0.0.1"

	def set_cookies(self):
		frappe.local.cookie_manager = CookieManager()

	def set_session(self):
		frappe.local.login_manager = LoginManager()

	def validate_csrf_token(self):
		# //// Neoffice — measurement only, refuses nothing (tracker #310). The guard below
		# //// returns early on safe methods, so it could never tell us whether a session
		# //// cookie is riding along with a Bearer-authenticated call — which is the actual
		# //// question for the mobile app. This records that, method included.
		_neoffice_observe_session_cookie()
		# //// Neoffice — read before the check below, which pops a form-posted csrf_token.
		_neoffice_sent_token = frappe.get_request_header("X-Frappe-CSRF-Token") or frappe.form_dict.get(
			"csrf_token"
		)
		if (
			not frappe.request
			or frappe.request.method not in UNSAFE_HTTP_METHODS
			or frappe.conf.ignore_csrf
			or not frappe.session
			or not (saved_token := frappe.session.data.csrf_token)
			or (
				(frappe.get_request_header("X-Frappe-CSRF-Token") or frappe.form_dict.pop("csrf_token", None))
				== saved_token
			)
			or self.is_allowed_referrer()
		):
			return

		# //// Neoffice — upstream (v15, v16) refuses the two OAuth token routes too. See the function.
		if _neoffice_is_proven_by_its_body():
			return

		# //// Neoffice — upstream refuses here and now. A request authenticated by an Authorization
		# //// header (the mobile app, whose native cookie jar adds the WebView's sid; integrations)
		# //// is not one a foreign page can forge, but its credential is only checked later by
		# //// validate_auth: the decision waits for it there (neoffice-maintenance#310).
		if _neoffice_carries_header_credentials():
			frappe.local.neoffice_csrf_pending = (_neoffice_sent_token,)
			return
		_neoffice_refuse_csrf(_neoffice_sent_token)

	def set_lang(self):
		frappe.local.lang = get_language()

	def is_allowed_referrer(self):
		referrer = frappe.get_request_header("Referer")
		origin = frappe.get_request_header("Origin")

		# Get the list of allowed referrers from cache or configuration
		allowed_referrers = frappe.cache.get_value(
			"allowed_referrers",
			generator=lambda: frappe.conf.get("allowed_referrers", []),
		)

		# Check if the referrer or origin is in the allowed list
		if referrer:
			referrer_parsed = urlparse(referrer)
			if any(referrer_parsed.netloc == urlparse(allowed).netloc for allowed in allowed_referrers):
				return True

		return origin in allowed_referrers if origin else False


# //// Neoffice — added function (no upstream equivalent): the end of validate_csrf_token, shared
# //// with validate_auth.
def _neoffice_refuse_csrf(sent_token) -> None:
	frappe.flags.disable_traceback = True
	# //// Neoffice — the throw is upstream's, as unconditional as upstream's. This fork had none from its first
	# //// commit (4c842a98fc, 2023-10-30) to September 2026, then one behind a site key while the callers that
	# //// sent no token were found and repaired. Every site is guarded now (neoffice-maintenance#310). Ours is the
	# //// record of what was refused, written before the throw.
	_neoffice_observe_csrf_refusal(sent_token)
	frappe.throw(_("Invalid Request"), frappe.CSRFTokenError)


# //// Neoffice — added function (no upstream equivalent). Bearer and token headers are only sent
# //// by code that holds the secret. Basic is left out: a browser re-sends it by itself.
def _neoffice_carries_header_credentials() -> bool:
	parts = (frappe.get_request_header("Authorization") or "").split(" ")
	return len(parts) == 2 and parts[0].lower() in ("bearer", "token")


# //// Neoffice — added constant and function (no upstream equivalent in v15 and v16). These two routes, and
# //// no other, are proven by what their body names (an authorization code, a refresh token, the token to
# //// revoke): a browser adds none of these by itself, so a foreign page has nothing to send, and neither route
# //// acts as the user of the cookie. The mobile app calls them without an Authorization header while its native
# //// cookie jar adds the web page's `sid`: refused, it took the 400 for a final answer and signed the user out.
# //// `authorize` and `approve` run as the user of the cookie and stay guarded. Drop this with
# //// _neoffice_carries_header_credentials when the fork gets upstream's `is_from_other_origin` (develop), which
# //// lets a request through when no browser marks it as another origin's. (neoffice-maintenance#310)
_NEOFFICE_METHODS_PROVEN_BY_THEIR_BODY = frozenset(
	{
		"frappe.integrations.oauth2.get_token",
		"frappe.integrations.oauth2.revoke_token",
	}
)
_NEOFFICE_METHOD_PREFIXES = ("/api/method/", "/api/v1/method/", "/api/v2/method/")


def _neoffice_is_proven_by_its_body() -> bool:
	# //// Neoffice — a `cmd` among the arguments runs instead of the path's method (app.py): it alone counts then,
	# //// so that the path of a token route never carries another method past the guard.
	method = frappe.form_dict.get("cmd")
	if not method:
		path = frappe.request.path or ""
		prefix = next((p for p in _NEOFFICE_METHOD_PREFIXES if path.startswith(p)), None)
		method = path[len(prefix) :].rstrip("/") if prefix else None
	return isinstance(method, str) and method in _NEOFFICE_METHODS_PROVEN_BY_THEIR_BODY


# //// Neoffice — added function (no upstream equivalent). Records what the CSRF guard refuses,
# //// and never the token. See #310.
# //// Two causes, two answers:
# //// - a token that looks real but belongs to another session comes from a tab opened
# ////   before the session changed (a login in another tab, a new session). Upstream
# ////   refuses it the same way and the user reloads: nothing to fix. Its list views
# ////   refresh every 5 minutes (upstream list_view.js), so one forgotten tab made 288
# ////   refusals a day on osiris, each one an Error Log entry. It is only counted now,
# ////   per route and per day, in the Redis hash neoffice:csrf_stale_token:<date> (kept
# ////   14 days; read it with execute_command("HGETALL", frappe.cache.make_key(...))).
# //// - no token, or a placeholder ("undefined", "None"), is a code path that never
# ////   sends one and breaks for everyone: that one is an Error Log entry, one per route
# ////   per hour.
def _neoffice_observe_csrf_refusal(sent=None) -> None:
	try:
		path = getattr(frappe.request, "path", "") or "?"
		method = getattr(frappe.request, "method", "?")
		sent = str(sent or "")  # //// Neoffice — read by validate_csrf_token before its pop
		if _neoffice_looks_like_a_csrf_token(sent):
			counter = frappe.cache.make_key(f"neoffice:csrf_stale_token:{frappe.utils.today()}")
			frappe.cache.execute_command("HINCRBY", counter, f"{method} {path}", 1)
			frappe.cache.execute_command("EXPIRE", counter, 14 * 24 * 3600)
			return
		key = f"neoffice:csrf_observed:{method}:{path}"
		if frappe.cache.get_value(key):
			return
		frappe.cache.set_value(key, 1, expires_in_sec=3600)  # //// Neoffice — once per route per hour
		agent = (frappe.get_request_header("User-Agent") or "")[:120]
		user = getattr(getattr(frappe, "session", None), "user", None) or "?"
		# //// Neoffice — deferred insert (Redis, flushed every 15 min by save_to_db). The refused
		# //// request rolls its transaction back and an Error Log inserted in it goes too: on our
		# //// test site, guarded since 10.09, not one refusal was ever recorded while
		# //// nginx answered 192 POSTs with a 400 in a day (neoffice-maintenance#310).
		frappe.log_error(
			"CSRF refused this request: no token sent",
			f"route: {method} {path}\n"
			f"sent instead of a token: {sent[:12]!r}\n"  # //// Neoffice — a placeholder, never a token
			f"user: {user}\n"
			f"user-agent: {agent}",
			defer_insert=True,  # //// Neoffice — see the deferred-insert note above the call
		)
	except Exception:  # //// Neoffice — observing must never break a request
		pass


# //// Neoffice — added helper (no upstream equivalent), for _neoffice_observe_csrf_refusal.
def _neoffice_looks_like_a_csrf_token(value: str) -> bool:
	"""A session's csrf_token is a frappe.generate_hash() hex string; "undefined", "None" or
	"null" is what a page sends when it never had one."""
	return len(value) >= 16 and all(c in "0123456789abcdef" for c in value.lower())


# //// Neoffice — added function (no upstream equivalent). Measurement for #310, the question
# //// for the mobile app: does a Bearer/token call also carry a session cookie (two
# //// identities on one request)? Records the route and the method, never the token.
# //// It used to report "would refuse" too, which _neoffice_observe_csrf_refusal already
# //// does, so every refusal made two entries (neoffice-maintenance#380, #310).
# //// Removed with the observation.
def _neoffice_observe_session_cookie() -> None:
	try:
		if not frappe.request or not frappe.session:
			return
		cookie_sid = (frappe.request.cookies or {}).get("sid")
		auth_header = frappe.get_request_header("Authorization") or ""
		if not (auth_header and cookie_sid and cookie_sid != "Guest"):  # //// Neoffice — see above
			return
		method = getattr(frappe.request, "method", "?")
		path = getattr(frappe.request, "path", "") or "?"
		key = f"neoffice:csrf_seen:{method}:{path}"
		if frappe.cache.get_value(key):
			return
		frappe.cache.set_value(key, 1, expires_in_sec=3600)  # //// Neoffice — once per route per hour
		saved = frappe.session.data.get("csrf_token")
		agent = (frappe.get_request_header("User-Agent") or "")[:100]
		frappe.log_error(
			"CSRF observation: session cookie on this request",
			f"method: {method}\n"  # //// Neoffice — no "would refuse" here any more (see above)
			f"route: {path}\n"
			f"Authorization header: {auth_header.split(' ')[0]}\n"
			f"session holds csrf_token: {bool(saved)}\n"
			f"user: {getattr(frappe.session, 'user', '?')}\n"
			f"user-agent: {agent}",
			defer_insert=True,  # //// Neoffice — survives a refused request (see the probe above)
		)
	except Exception:  # //// Neoffice — observing must never break a request
		pass


class LoginManager:
	__slots__ = ("full_name", "info", "resume", "user", "user_lang", "user_type")

	def __init__(self):
		self.user = None
		self.info = None
		self.full_name = None
		self.user_type = None

		if frappe.local.form_dict.get("cmd") == "login" or frappe.local.request.path == "/api/method/login":
			if self.login() is False:
				return
			self.resume = False
		else:
			try:
				self.resume = True
				self.make_session(resume=True)
				self.get_user_info()
				self.set_user_info(resume=True)
			# //// Neoffice — upstream catches AttributeError only (16: and DoesNotExistError) (009d71425d 2026-03-21 "fix: stale cookies
			# //// fallback to Guest, session coexistence"). A stale sid cookie whose user is gone or disabled
			# //// raises a ValidationError (DoesNotExistError is one) on resume: the request now goes on as
			# //// Guest instead of failing.
			except (AttributeError, frappe.ValidationError):
				self.user = "Guest"
				self.get_user_info()
				self.make_session()
				self.set_user_info()

	def login(self):
		self.run_trigger("before_login")

		if frappe.get_system_settings("disable_user_pass_login"):
			frappe.throw(_("Login with username and password is not allowed."), frappe.AuthenticationError)

		user, pwd = get_cached_user_pass()
		self.authenticate(user=user, pwd=pwd)
		frappe.clear_cache(user=self.user)

		if should_run_2fa(self.user):
			authenticate_for_2factor(self.user)
			if not confirm_otp_token(self):
				return False

		if self.force_user_to_reset_password():
			doc = frappe.get_doc("User", self.user)
			doc._reset_password(send_email=True, password_expired=True)
			frappe.local.response["message"] = "Password Reset"
			return False

		frappe.form_dict.pop("pwd", None)
		self.post_login()

	def post_login(self, session_end: str | None = None, audit_user: str | None = None):
		self.run_trigger("on_login")
		validate_ip_address(self.user)
		self.validate_hour()
		self.get_user_info()
		self.make_session(session_end=session_end, audit_user=audit_user)
		# //// Neoffice — a browser that still holds an expired sid is resumed as Guest before its request runs, and that
		# //// resume asks for its cookies to be deleted (sessions.py get_session_record). Upstream keeps that
		# //// deletion when a sign-in follows in the SAME request (a sign-in link, an invitation, a new password, OAuth:
		# //// `login_as`): flush_cookies wrote the new sid, then deleted it, and the person landed on /login though the
		# //// link was spent. A sign-in of a real account cancels it; a sign-out still asks for it afterwards.
		if self.user != "Guest":
			frappe.local.cookie_manager.to_delete.clear()
		self.setup_boot_cache()
		self.set_user_info()

	def get_user_info(self):
		self.info = frappe.get_cached_value(
			"User", self.user, ["user_type", "first_name", "last_name", "user_image"], as_dict=1
		)
		self.user_type = self.info.user_type

	def setup_boot_cache(self):
		# //// Neoffice — upstream counts the rows of every table of the site here, at each sign-in (build_table_count_cache). Nothing
		# //// reads those counts any more: a workspace asks the few tables it needs (desk/desktop.py: _doctype_contains_a_record,
		# //// neoffice-maintenance#3771).
		frappe.cache_manager.build_domain_restricted_doctype_cache()
		frappe.cache_manager.build_domain_restricted_page_cache()

	def set_user_info(self, resume=False):
		# set sid again
		frappe.local.cookie_manager.init_cookies()

		self.full_name = " ".join(filter(None, [self.info.first_name, self.info.last_name]))

		if self.info.user_type == "Website User":
			frappe.local.cookie_manager.set_cookie("system_user", "no", deduplicate=True)
			if not resume:
				frappe.local.response["message"] = "No App"
				# //// Neoffice — upstream: `get_default_path() or "/" + get_home_page()`. get_default_path() can
				# //// answer "/app", which a Website User cannot open (c8ee64ea64 2026-01-05 "fix: Website Users
				# //// always use website home page, not get_default_path()").
				# Website Users don't have desk access, always use website home page
				frappe.local.response["home_page"] = "/" + get_home_page()
		else:
			frappe.local.cookie_manager.set_cookie("system_user", "yes", deduplicate=True)
			if not resume:
				frappe.local.response["message"] = "Logged In"
				home_page = None
				if get_default_app() and not (
					get_role_home_page()
					or get_role_home_page_via_hooks()
					or frappe.get_user().load_user_default_workspace()
				):
					home_page = get_default_path()
				# //// Neoffice — upstream: `home_page or get_home_page() or "/desk"`. get_home_page() is the home page of
				# //// the SITE as soon as one is set (Website Settings): every member of the staff without a default
				# //// application signed in to the public site, where Frappe 15 opened the desk.
				frappe.local.response["home_page"] = home_page or home_of_a_desk_account()

		if not resume:
			frappe.response["full_name"] = self.full_name
			# //// Return session details for app
			frappe.response["sid"] = frappe.local.session.sid
			frappe.response["user_id"] = self.user
			frappe.response["user_image"] = self.info.user_image or ""
			# //// end

		# redirect information
		if not resume and (redirect_to := frappe.cache.hget("redirect_after_login", self.user)):
			frappe.local.response["redirect_to"] = redirect_to
			frappe.cache.hdel("redirect_after_login", self.user)

		frappe.local.cookie_manager.set_cookie("full_name", self.full_name, deduplicate=True)
		frappe.local.cookie_manager.set_cookie("user_id", self.user, deduplicate=True)
		frappe.local.cookie_manager.set_cookie("user_image", self.info.user_image or "", deduplicate=True)
		frappe.local.cookie_manager.set_cookie("user_lang", frappe.local.lang, deduplicate=True)

	def clear_preferred_language(self):
		frappe.local.cookie_manager.delete_cookie("preferred_language")

	def make_session(
		self, resume: bool = False, session_end: str | None = None, audit_user: str | None = None
	):
		# start session
		frappe.local.session_obj = Session(
			user=self.user,
			resume=resume,
			full_name=self.full_name,
			user_type=self.user_type,
			session_end=session_end,
			audit_user=audit_user,
		)

		# reset user if changed to Guest
		self.user = frappe.local.session_obj.user
		frappe.local.session = frappe.local.session_obj.data
		# //// Neoffice — upstream calls self.clear_active_sessions() here on EVERY request, a resumed one
		# //// included; ours only when a session is created, under `if not resume` (9cec338a2c 2026-03-21
		# //// "fix: mobile app sessions coexist with browser sessions").
		if not resume:
			self.clear_active_sessions()
			self.run_trigger("on_session_creation")

	def clear_active_sessions(self):
		"""Clear other sessions of the current user if `deny_multiple_sessions` is not set"""
		# //// Add administrator
		if frappe.session.user == "Guest" or frappe.session.user == "Administrator":
			return

		# Skip for OAuth / mobile app endpoints — these sessions must coexist with browser sessions
		#
		# A device signing in is not a person signing in somewhere else. These
		# endpoints authenticate a phone or a kiosk that runs under a shared
		# account, and evicting "the other session" evicts a human being at a
		# desk who did nothing. `borne_auth` was missed when the bornes were
		# added: pairing one logged the operator out of the Desk, mid-work.
		if frappe.request and hasattr(frappe.request, "path") and frappe.request.path:
			skip_paths = (
				"/api/method/frappe.integrations.oauth2.authorize",
				"/api/method/frappe.integrations.oauth2.get_token",
				"/api/method/frappe.integrations.oauth2.revoke_token",
				"/api/method/neoffice_theme.mobile.mobile_auth",
				"/api/method/neoffice_theme.mobile.get_session_from_bearer_token",
				"/api/method/neoffice_theme.mobile.borne_auth",
			)
			if frappe.request.path in skip_paths:
				return

		# //// Neoffice — the session being opened is a DEVICE (the gym journal signs
		# //// in with `device=mobile`, see sessions.session_device): it evicts nobody.
		# //// The symmetric rule — a desk login never evicts a mobile session — lives
		# //// in sessions.get_sessions_to_clear. Reported 2026-09-09: a staff member's
		# //// phone and desk signed each other out, morning after morning.
		if (frappe.session.data or {}).get("device") == "mobile":
			return

		if not (
			cint(frappe.conf.get("deny_multiple_sessions"))
			or cint(frappe.db.get_system_setting("deny_multiple_sessions"))
		):
			return

		# //// Neoffice — a PORTAL account may be signed in on more than one device.
		# ////
		# //// Same reasoning as the mobile/kiosk exemption above, one step further:
		# //// a club member reads their training journal on their phone and books a
		# //// class from the laptop, and evicting one from the other makes the app
		# //// look broken. What it exposes is bounded — a Website User with no desk
		# //// access reaches their own portal data and nothing else, so a second
		# //// session cannot reach the ERP.
		# ////
		# //// Staff keep the one-session rule untouched: that is what the setting is
		# //// for, and a desk session left open on a phone is a different risk
		# //// entirely.
		# ////
		# //// Reported 2026-08-28: the gym PWA signed itself out whenever the same
		# //// demo account was opened anywhere else — which is also what two people
		# //// sharing a demo account during a trial would hit.
		# //// Both conditions, deliberately: `user_type` states the intent and
		# //// `has_desk_access()` reads the roles actually granted. Either one alone
		# //// has already been wrong here (see neoffice_gym.api.session._sans_desk).
		user = frappe.session.user
		if frappe.db.get_value("User", user, "user_type") == "Website User":
			try:
				if not frappe.get_doc("User", user).has_desk_access():
					return
			except Exception:
				pass

		clear_sessions(frappe.session.user, keep_current=True)

	def authenticate(self, user: str | None = None, pwd: str | None = None):
		from frappe.core.doctype.user.user import User

		if not (user and pwd):
			user, pwd = frappe.form_dict.get("usr"), frappe.form_dict.get("pwd")
		if not (user and pwd):
			self.fail(_("Incomplete login details"), user=user)

		if len(pwd) > MAX_PASSWORD_SIZE:
			self.fail(_("Password size exceeded the maximum allowed size"), user=user)

		_raw_user_name = user
		user = User.find_by_credentials(user, pwd)

		ip_tracker = get_login_attempt_tracker(frappe.local.request_ip)
		if not user:
			ip_tracker and ip_tracker.add_failure_attempt()
			self.fail("Invalid login credentials", user=_raw_user_name)

		user_tracker = get_login_attempt_tracker(user.name)

		if not user.is_authenticated:
			user_tracker.add_failure_attempt()
			ip_tracker and ip_tracker.add_failure_attempt()
			self.fail("Invalid login credentials", user=user.name)
		elif not (user.name == "Administrator" or user.enabled):
			user_tracker.add_failure_attempt()
			ip_tracker and ip_tracker.add_failure_attempt()
			self.fail("User disabled or missing", user=user.name)
		else:
			if not should_run_2fa(user.name):
				user_tracker.add_success_attempt()
			ip_tracker and ip_tracker.add_success_attempt()
		self.user = user.name

	def force_user_to_reset_password(self):
		if not self.user:
			return

		if self.user in frappe.STANDARD_USERS:
			return False

		reset_pwd_after_days = cint(frappe.get_system_settings("force_user_to_reset_password"))

		if reset_pwd_after_days:
			last_password_reset_date = (
				frappe.db.get_value("User", self.user, "last_password_reset_date") or today()
			)

			last_pwd_reset_days = date_diff(today(), last_password_reset_date)

			if last_pwd_reset_days > reset_pwd_after_days:
				return True

	def check_password(self, user, pwd):
		"""check password"""
		try:
			# return user in correct case
			return check_password(user, pwd)
		except frappe.AuthenticationError:
			self.fail("Incorrect password", user=user)

	def fail(self, message, user=None):
		if not user:
			user = _("Unknown User")
		frappe.local.response["message"] = message
		add_authentication_log(message, user, status="Failed")
		frappe.db.commit()
		raise frappe.AuthenticationError

	def run_trigger(self, event="on_login"):
		for method in frappe.get_hooks().get(event, []):
			frappe.call(frappe.get_attr(method), login_manager=self)

	def validate_hour(self):
		"""check if user is logging in during restricted hours"""
		login_before = cint(frappe.db.get_value("User", self.user, "login_before", ignore=True))
		login_after = cint(frappe.db.get_value("User", self.user, "login_after", ignore=True))

		if not (login_before or login_after):
			return

		from frappe.utils import now_datetime

		current_hour = int(now_datetime().strftime("%H"))

		if login_before and current_hour >= login_before:
			frappe.throw(_("Login not allowed at this time"), frappe.AuthenticationError)

		if login_after and current_hour < login_after:
			frappe.throw(_("Login not allowed at this time"), frappe.AuthenticationError)

	def login_as_guest(self):
		"""login as guest"""
		self.login_as("Guest")

	def login_as(self, user: str, session_end: str | None = None, audit_user: str | None = None):
		self.user = user
		self.post_login(session_end, audit_user)

	def impersonate(self, user):
		current_user = frappe.session.user
		session_data = frappe.local.session_obj.data.data
		self.login_as(user, session_end=session_data.session_end, audit_user=session_data.audit_user)
		# Flag this session as impersonated session, so other code can log this.
		frappe.local.session_obj.set_impersonated(current_user)

	def logout(self, arg="", user=None):
		if not user:
			user = frappe.session.user
		self.run_trigger("on_logout")

		if user == frappe.session.user:
			delete_session(frappe.session.sid, user=user, reason="User Manually Logged Out")
			self.clear_cookies()
			if frappe.request:
				self.login_as_guest()
		else:
			clear_sessions(user)

	def clear_cookies(self):
		clear_cookies()


# //// Neoffice — the fourth path that has to agree on a session's own expiry (sessions.py, "a session
# //// may carry ITS OWN expiry", covers the cache, the nightly sweep and the database). `init_cookies`
# //// runs on EVERY request and gave the `sid` cookie the SITE-WIDE max-age: a session stamped longer
# //// (the gym journal's 30-day "stay signed in", neoffice_gym.api.session.remember_me) got its month
# //// on the remember_me response, then six hours again from the very next request. The browser
# //// dropped the cookie six hours after the last request while the session lived on in the database,
# //// orphaned, and the member signed in again and again. Measured on a dev instance on 2026-10-06:
# //// remember_me answered Max-Age=2592000, the next page Max-Age=21600. A session without a stamp,
# //// or with an unreadable one, keeps the site's expiry, as upstream does.
def _session_max_age():
	stamped = (frappe.session.get("data") or {}).get("session_expiry")
	if stamped:
		try:
			return get_expiry_in_seconds(stamped)
		except Exception:
			pass
	return get_expiry_in_seconds()


class CookieManager:
	def __init__(self):
		self.cookies = {}
		self.to_delete = []

	def init_cookies(self):
		if not frappe.local.session.get("sid"):
			return

		if frappe.session.sid:
			# //// Neoffice — the cookie lives as long as THIS session, not the site's default (see _session_max_age).
			self.set_cookie("sid", frappe.session.sid, max_age=_session_max_age(), httponly=True)

	def set_cookie(
		self,
		key,
		value,
		expires=None,
		secure=False,
		httponly=False,
		samesite="Lax",
		max_age=None,
		deduplicate=False,
	):
		request = getattr(frappe.local, "request", None)
		if not secure and request is not None:
			secure = request.scheme == "https"
		if (
			deduplicate
			and not (expires or max_age)
			and request is not None
			and unquote(request.cookies.get(key, "")) == value
		):
			return

		self.cookies[key] = {
			"value": value,
			"expires": expires,
			"secure": secure,
			"httponly": httponly,
			"samesite": samesite,
			"max_age": max_age,
		}

	def delete_cookie(self, to_delete):
		if not isinstance(to_delete, list | tuple):
			to_delete = [to_delete]

		self.to_delete.extend(to_delete)

	def flush_cookies(self, response: Response):
		for key, opts in self.cookies.items():
			response.set_cookie(
				key,
				quote((opts.get("value") or "").encode("utf-8")),
				expires=opts.get("expires"),
				secure=opts.get("secure"),
				httponly=opts.get("httponly"),
				samesite=opts.get("samesite"),
				max_age=opts.get("max_age"),
			)

		# expires yesterday!
		expires = datetime.datetime.now() + datetime.timedelta(days=-1)
		for key in set(self.to_delete):
			response.set_cookie(key, "", expires=expires)


@frappe.whitelist()
def get_logged_user():
	return frappe.session.user


def clear_cookies():
	if hasattr(frappe.local, "session"):
		frappe.session.sid = ""
	frappe.local.cookie_manager.delete_cookie(
		["full_name", "user_id", "sid", "user_image", "user_lang", "system_user"]
	)


def validate_ip_address(user):
	"""
	Method to check if the user has IP restrictions enabled, and if so is the IP address they are
	connecting from allowlisted.

	Certain methods called from our socketio backend need direct access, and so the IP is not
	checked for those
	"""
	request = getattr(frappe.local, "request", None)
	if request is not None and request.path.startswith("/api/method/frappe.realtime."):
		return True

	try:
		user_info = frappe.get_cached_doc("User", user)
	except frappe.DoesNotExistError:
		return

	ip_list = user_info.get_restricted_ip_list()

	if not ip_list:
		return

	check_request_ip()
	for ip in ip_list:
		if frappe.local.request_ip.startswith(ip):
			return

	# check if bypass restrict ip is enabled for all users
	bypass_restrict_ip_check = frappe.get_system_settings("bypass_restrict_ip_check_if_2fa_enabled")

	# check if two factor auth is enabled
	if frappe.get_system_settings("enable_two_factor_auth") and not bypass_restrict_ip_check:
		# check if bypass restrict ip is enabled for login user
		bypass_restrict_ip_check = user_info.bypass_restrict_ip_check_if_2fa_enabled

	if bypass_restrict_ip_check:
		return

	frappe.throw(
		_("Access not allowed from this IP Address") + f": {frappe.local.request_ip}",
		frappe.AuthenticationError,
	)


def get_login_attempt_tracker(key: str, raise_locked_exception: bool = True):
	"""Get login attempt tracker instance.

	:param user_name: Name of the loggedin user
	:param raise_locked_exception: If set, raises an exception incase of user not allowed to login
	"""
	sys_settings = frappe.get_doc("System Settings")
	track_login_attempts = sys_settings.allow_consecutive_login_attempts > 0
	tracker_kwargs = {}

	if track_login_attempts:
		tracker_kwargs["lock_interval"] = sys_settings.allow_login_after_fail
		tracker_kwargs["max_consecutive_login_attempts"] = sys_settings.allow_consecutive_login_attempts

	tracker = LoginAttemptTracker(key, **tracker_kwargs)

	if raise_locked_exception and track_login_attempts and not tracker.is_user_allowed():
		frappe.throw(
			_("Your account has been locked and will resume after {0} seconds").format(
				sys_settings.allow_login_after_fail
			),
			frappe.SecurityException,
		)
	return tracker


class LoginAttemptTracker:
	"""Track login attemts of a user.

	Lock the account for s number of seconds if there have been n consecutive unsuccessful attempts to log in.
	"""

	def __init__(
		self,
		key: str,
		max_consecutive_login_attempts: int = 3,
		lock_interval: int = 5 * 60,
		*,
		user_name: str | None = None,
	):
		"""Initialize the tracker.

		:param user_name: Name of the loggedin user
		:param max_consecutive_login_attempts: Maximum allowed consecutive failed login attempts
		:param lock_interval: Locking interval incase of maximum failed attempts
		"""
		if user_name:
			from frappe.deprecation_dumpster import deprecation_warning

			deprecation_warning("unknown", "v17", "`username` parameter is deprecated, use `key` instead.")
		self.key = key or user_name
		self.lock_interval = datetime.timedelta(seconds=lock_interval)
		self.max_failed_logins = max_consecutive_login_attempts

	@property
	def login_failed_count(self):
		return frappe.cache.hget("login_failed_count", self.key)

	@login_failed_count.setter
	def login_failed_count(self, count):
		frappe.cache.hset("login_failed_count", self.key, count)

	@login_failed_count.deleter
	def login_failed_count(self):
		frappe.cache.hdel("login_failed_count", self.key)

	@property
	def login_failed_time(self):
		"""First failed login attempt time within lock interval.

		For every user we track only First failed login attempt time within lock interval of time.
		"""
		return frappe.cache.hget("login_failed_time", self.key)

	@login_failed_time.setter
	def login_failed_time(self, timestamp):
		frappe.cache.hset("login_failed_time", self.key, timestamp)

	@login_failed_time.deleter
	def login_failed_time(self):
		frappe.cache.hdel("login_failed_time", self.key)

	def add_failure_attempt(self):
		"""Log user failure attempts into the system.

		Increase the failure count if new failure is with in current lock interval time period, if not reset the login failure count.
		"""
		login_failed_time = self.login_failed_time
		login_failed_count = self.login_failed_count  # Consecutive login failure count
		current_time = get_datetime()

		if not (login_failed_time and login_failed_count):
			login_failed_time, login_failed_count = current_time, 0

		if login_failed_time + self.lock_interval > current_time:
			login_failed_count += 1
		else:
			login_failed_time, login_failed_count = current_time, 1

		self.login_failed_time = login_failed_time
		self.login_failed_count = login_failed_count

	def add_success_attempt(self):
		"""Reset login failures."""
		del self.login_failed_count
		del self.login_failed_time

	def is_user_allowed(self) -> bool:
		"""Is user allowed to login

		User is not allowed to login if login failures are greater than threshold within in lock interval from first login failure.
		"""
		login_failed_time = self.login_failed_time
		login_failed_count = self.login_failed_count or 0
		current_time = get_datetime()

		if (
			login_failed_time
			and login_failed_time + self.lock_interval > current_time
			and login_failed_count > self.max_failed_logins
		):
			return False
		return True


def validate_auth():
	"""
	Authenticate and sets user for the request.
	"""
	authorization_header = frappe.get_request_header("Authorization", "").split(" ")
	user_before_auth = frappe.session.user
	# //// Neoffice — who the Authorization header proved to be, set by the two validators below (#310)
	frappe.local.neoffice_header_user = None

	if len(authorization_header) == 2:
		validate_oauth(authorization_header)
		validate_auth_via_api_keys(authorization_header)

	validate_auth_via_hooks()

	# If login via bearer, basic or keypair didn't work then authentication failed and we
	# should terminate here.
	if len(authorization_header) == 2 and frappe.session.user in ("", "Guest"):
		raise frappe.AuthenticationError

	# `restrict_ip` is enforced for interactive logins in `LoginManager.post_login` and for
	# cookie-based requests in `Session.resume`. A request authenticated here takes neither
	# path, so the allowlist has to be enforced explicitly - without this, API keys, tokens
	# and bearer tokens bypass the user's IP restrictions entirely.
	if frappe.session.user != user_before_auth and frappe.session.user not in ("", "Guest"):
		validate_ip_address(frappe.session.user)

	# //// Neoffice — added block: the CSRF decision left open by validate_csrf_token. It is lifted only
	# //// when the header proved to be the very user the request runs as: a wrong bearer or another
	# //// user's key beside a session cookie runs as the cookie's user, and is refused as before (#310).
	if pending := getattr(frappe.local, "neoffice_csrf_pending", None):
		frappe.local.neoffice_csrf_pending = None
		if frappe.local.neoffice_header_user != frappe.session.user:
			_neoffice_refuse_csrf(pending[0])


def validate_oauth(authorization_header):
	"""
	Authenticate request using OAuth and set session user

	Args:
	        authorization_header (list of str): The 'Authorization' header containing the prefix and token
	"""

	from frappe.integrations.oauth2 import get_oauth_server
	from frappe.oauth import get_url_delimiter

	if authorization_header[0].lower() != "bearer":
		return

	form_dict = frappe.local.form_dict
	token = authorization_header[1]
	req = frappe.request
	parsed_url = urlparse(req.url)
	access_token = {"access_token": token}
	uri = parsed_url.scheme + "://" + parsed_url.netloc + parsed_url.path + "?" + urlencode(access_token)
	http_method = req.method
	headers = req.headers
	# //// Neoffice — the body is never read here. Upstream v15 and v16 read it whole and hand it to oauthlib, which
	# //// decodes it as UTF-8: a file sent as it is (a Drive chunk from Neodesk) died on a UnicodeDecodeError, HTTP 500,
	# //// before its handler ran, while a plain text file went through. It also held in memory the body of a streaming
	# //// path, which has no size cap. The token comes from the header, never from the body. Upstream develop skips it on
	# //// a streaming path only, by the request's path, and Suite has renamed that path before this runs: keep ours
	# //// until upstream reads no body at all here.
	body = None

	try:
		required_scopes = frappe.db.get_value("OAuth Bearer Token", token, "scopes").split(
			get_url_delimiter()
		)
		valid, _oauthlib_request = get_oauth_server().verify_request(
			uri, http_method, body, headers, required_scopes
		)
		if valid:
			frappe.set_user(frappe.db.get_value("OAuth Bearer Token", token, "user"))
			frappe.local.form_dict = form_dict
			frappe.local.neoffice_header_user = frappe.session.user  # //// Neoffice — see validate_auth
	# //// Neoffice — upstream catches AttributeError only; widened like LoginManager.__init__ (009d71425d
	# //// 2026-03-21 "fix: stale cookies fallback to Guest, session coexistence"), so a bearer token that
	# //// fails validation leaves the request as it was. The commit does not name the error met here.
	except (AttributeError, frappe.ValidationError):
		pass


def validate_auth_via_api_keys(authorization_header):
	"""
	Authenticate request using API keys and set session user

	Args:
	        authorization_header (list of str): The 'Authorization' header containing the prefix and token
	"""

	try:
		auth_type, auth_token = authorization_header
		authorization_source = frappe.get_request_header("Frappe-Authorization-Source")
		if auth_type.lower() == "basic":
			api_key, api_secret = frappe.safe_decode(base64.b64decode(auth_token)).split(":")
			validate_api_key_secret(api_key, api_secret, authorization_source)
		elif auth_type.lower() == "token":
			api_key, api_secret = auth_token.split(":")
			validate_api_key_secret(api_key, api_secret, authorization_source)
	except binascii.Error:
		frappe.throw(
			_("Failed to decode token, please provide a valid base64-encoded token."),
			frappe.InvalidAuthorizationToken,
		)
	except (AttributeError, TypeError, ValueError):
		pass


def validate_api_key_secret(api_key, api_secret, frappe_authorization_source=None):
	"""frappe_authorization_source to provide api key and secret for a doctype apart from User"""
	if not api_key or not api_secret:
		raise frappe.AuthenticationError

	doctype = frappe_authorization_source or "User"
	try:
		docname = frappe.db.get_value(
			doctype=doctype, filters={"api_key": api_key, "enabled": True}, fieldname=["name"]
		)
	except Exception:
		raise frappe.AuthenticationError

	if not docname:
		raise frappe.AuthenticationError
	form_dict = frappe.local.form_dict
	doc_secret = get_decrypted_password(doctype, docname, fieldname="api_secret", raise_exception=False)
	if doc_secret and api_secret == doc_secret:
		if doctype == "User":
			user = frappe.db.get_value(doctype="User", filters={"api_key": api_key}, fieldname=["name"])
		else:
			user = frappe.db.get_value(doctype, docname, "user")
		if frappe.local.login_manager.user in ("", "Guest"):
			frappe.set_user(user)
		frappe.local.neoffice_header_user = user  # //// Neoffice — see validate_auth
		frappe.local.form_dict = form_dict
	else:
		raise frappe.AuthenticationError


def validate_auth_via_hooks():
	for auth_hook in frappe.get_hooks("auth_hooks", []):
		frappe.get_attr(auth_hook)()


def check_request_ip():
	if frappe.local.request_ip is None:
		frappe.local.request_ip = "127.0.0.1"
