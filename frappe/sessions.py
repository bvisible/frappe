# Copyright (c) 2021, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE
"""
Boot session from cache or build

Session bootstraps info needed by common client side activities including
permission, homepage, default variables, system defaults etc
"""

import json
from datetime import UTC, datetime
from urllib.parse import unquote

import redis

import frappe
import frappe.translate
import frappe.utils
from frappe import _
from frappe.apps import get_apps, get_default_path, is_desk_apps
from frappe.cache_manager import clear_user_cache, reset_metadata_version
from frappe.database import savepoint
from frappe.query_builder import Order
from frappe.utils import cint, cstr, get_assets_build_version, get_assets_json, get_user_display_id
from frappe.utils.change_log import has_app_update_notifications
from frappe.utils.data import add_to_date, sha256_hash
from frappe.utils.island import get_ui_islands


def hash_sid(sid: str) -> str:
	"""Return the stored form of a session id.

	`frappe.session.sid` and the client's cookie both hold the raw sid; only the
	`Sessions` table and the session cache key off this hash, so leaking either
	does not yield usable session tokens. "Guest" is shared and public, so it is
	left as-is.
	"""
	if not sid or sid == "Guest":
		return sid

	return sha256_hash(sid)


@frappe.whitelist()
def clear():
	# updating session causes a commit, explicit commit not needed
	frappe.local.session_obj.update(force=True)
	clear_user_cache(frappe.session.user)
	frappe.response["message"] = _("Cache Cleared")


# //// Neoffice — a session knows which KIND of device opened it.
# ////
# //// Upstream v15 dropped the `device` login parameter but kept the column on
# //// `tabSessions` (default "desktop"): every session reads "desktop", and nothing
# //// can tell a phone from a desk. That matters twice — a device signing in is not
# //// a person signing in somewhere else (get_sessions_to_clear below,
# //// auth.LoginManager.clear_active_sessions), and the gym journal grants its
# //// 30-day "stay signed in" to a phone (neoffice_gym.api.session.remember_me).
# ////
# //// Found 2026-09-09: a staff account using the journal on a phone was signed
# //// out every morning — its own desk login evicted it (deny_multiple_sessions,
# //// simultaneous_sessions = 1), and the phone's login evicted the desk. The
# //// journal now signs in with `device=mobile`. Only "mobile" is honoured;
# //// anything else is a desk, which keeps upstream's behaviour to the letter.
def session_device():
	"""What the sign-in request says it is: "mobile" or "desktop"."""
	return "mobile" if (frappe.form_dict.get("device") or "").lower() == "mobile" else "desktop"


# //// Neoffice — tabSessions.device may be missing on a site updated but not yet
# //// migrated (f4df4f24de "fix(sessions): tabSessions.device exists on every
# //// site, and the code copes when it does not yet"); check once per process.
def sessions_have_device_column():
	"""Whether tabSessions carries `device` — added by our DDL and by the patch
	neoffice_sessions_device_column; a site updated but not yet migrated has not.
	Cached per process: the answer only changes at migrate, which restarts us."""
	cached = frappe.local.flags.get("sessions_have_device_column") if hasattr(frappe.local, "flags") else None
	if cached is None:
		try:
			cached = "device" in [c[0] for c in frappe.db.sql("select column_name from information_schema.columns where table_name = 'tabSessions' and table_schema = %s", (frappe.conf.db_name,))]
		except Exception:
			cached = False
		if hasattr(frappe.local, "flags"):
			frappe.local.flags.sessions_have_device_column = cached
	return cached


def clear_sessions(user=None, keep_current=False, force=False):
	"""Clear other sessions of the current user. Called at login / logout

	:param user: user name (default: current user)
	:param keep_current: keep current session (default: false)
	:param force: triggered by the user (default false)
	"""

	reason = "Logged In From Another Session"
	if force:
		reason = "Force Logged out by the user"

	for sid_hash in get_sessions_to_clear(user, keep_current, force):
		delete_session(sid_hash=sid_hash, reason=reason)


def get_sessions_to_clear(user=None, keep_current=False, force=False):
	"""Return stored (hashed) ids of the user's sessions. Called at login / logout.

	:param user: user name (default: current user)
	:param keep_current: keep current session (default: false)
	:param force: ignore simultaneous sessions count, log the user out of all except current (default: false)
	"""
	if not user:
		user = frappe.session.user

	offset = 0
	if not force and user == frappe.session.user:
		simultaneous_sessions = frappe.db.get_value("User", user, "simultaneous_sessions") or 1
		offset = simultaneous_sessions

	session = frappe.qb.DocType("Sessions")
	session_id = frappe.qb.from_(session).where(session.user == user)
	# //// Neoffice — a phone signed into the gym journal is a device, not a person
	# //// elsewhere: a desk login never evicts it (see session_device). The user's
	# //// own "log out everywhere" (force) still takes every session, phone included.
	if not force and sessions_have_device_column():
		session_id = session_id.where(session.device != "mobile")
	if keep_current:
		if not force:
			offset = max(0, offset - 1)
		# sessions are stored under the hash of the sid
		session_id = session_id.where(session.sid != hash_sid(frappe.session.sid))

	query = session_id.select(session.sid).orderby(session.lastupdate, order=Order.desc)

	return query.run(pluck=True)[offset:]


def delete_session(sid=None, user=None, reason="Session Expired", *, sid_hash=None):
	"""Delete a session.

	:param sid: raw session id, as held by the client
	:param sid_hash: the stored form of the sid, for callers that only have it
		(`get_expired_sessions`, `get_sessions_to_clear` and friends all return
		stored ids). Takes precedence over `sid` if both are given.
	"""
	from frappe.core.doctype.activity_log.feed import logout_feed

	if frappe.flags.read_only:
		# This isn't manually initiated logout, most likely user's cookies were expired in such case
		# we should just ignore it till database is back up again.
		return

	sid_hash = sid_hash or hash_sid(sid)
	if not sid_hash:
		# nothing to delete
		return

	if not user:
		table = frappe.qb.DocType("Sessions")
		user_details = (
			frappe.qb.from_(table).where(table.sid == sid_hash).select(table.user).run(as_dict=True)
		)
		if user_details:
			user = user_details[0].get("user")

	logout_feed(user, reason)
	frappe.db.delete("Sessions", {"sid": sid_hash})
	frappe.db.commit(chain=True)

	frappe.cache.hdel("session", sid_hash)


def clear_all_sessions(reason=None):
	"""This effectively logs out all users"""
	frappe.only_for("Administrator")
	if not reason:
		reason = "Deleted All Active Session"
	for sid_hash in frappe.qb.from_("Sessions").select("sid").run(pluck=True):
		delete_session(sid_hash=sid_hash, reason=reason)


# //// Neoffice — a session may carry ITS OWN expiry, and three code paths have to
# //// agree on it.
# ////
# //// Upstream already stamps `session_expiry` on each session at creation and
# //// honours it in `get_session_data_from_cache`. But the other two paths — the
# //// `clear_expired_sessions` scheduler and `get_session_data_from_db` — filter
# //// on `lastupdate < get_expired_threshold()`, which reads the SITE-WIDE value
# //// only. A session stamped with a longer expiry is therefore respected while it
# //// sits in the Redis cache, and deleted the moment the cache is cleared (a
# //// `bench restart`, a `clear-cache`) or the nightly scheduler runs.
# ////
# //// Found 2026-08-28: the gym journal's "stay signed in" (30 days, set by
# //// `neoffice_gym.api.session.remember_me`) survived until the first
# //// clear-cache. The row said 720:00:00 the whole time — the value was written,
# //// it just was not read here.
# ////
# //// This makes both paths read the stamped value, falling back to the site's
# //// when there is none. Nothing changes for a session without one. Worth
# //// proposing upstream: the intent is theirs, only two call sites were missed.
def _stamped_expiry_in_seconds(sessiondata):
	"""The expiry stamped on THIS session, in seconds — or None if it carries none.

	# //// Neoffice — `tabSessions.sessiondata` holds the INNER dict, flat
	# //// (`insert_session_record` writes self.data["data"]): `session_expiry`
	# //// sits at the top level. The first version of this helper looked for a
	# //// nested "data" key — the shape of the in-memory session object, not of
	# //// the column — so it found nothing, fell back to the site's 6 hours, and
	# //// the nightly sweep kept deleting every "stay signed in" session older
	# //// than 6 hours. Found 2026-09-09 by ageing a real session 26 hours and
	# //// running the sweep. Both shapes are read, so nothing depends on which
	# //// one a caller hands over.
	"""
	try:
		# //// Neoffice — 16 writes the column as JSON (`true`, `null`): safe_eval would refuse it
		data = frappe.parse_json(sessiondata or "{}")
		# //// Neoffice — see the block marker above: flat vs nested shape
		inner = data.get("data") if isinstance(data.get("data"), dict) else data
		stamped = (inner or {}).get("session_expiry")
		return get_expiry_in_seconds(stamped) if stamped else None
	except Exception:
		return None


def has_session_expired(lastupdate, sessiondata):
	"""True when this session is past its own expiry — the site's when it has none."""
	expiry = _stamped_expiry_in_seconds(sessiondata)
	if expiry is None:
		expiry = get_expiry_in_seconds()
	return frappe.utils.time_diff_in_seconds(frappe.utils.now(), lastupdate) > expiry


def get_expired_sessions():
	"""Return stored (hashed) ids of expired sessions."""

	sessions = frappe.qb.DocType("Sessions")
	# //// Neoffice — the site-wide threshold stays as a cheap PRE-filter (it keeps
	# //// this a single indexed scan), then each candidate is judged on its own
	# //// stamped expiry. A session stamped SHORTER than the site default outlives
	# //// its stamp by construction here; upstream has the same behaviour, and no
	# //// caller sets one.
	rows = (
		frappe.qb.from_(sessions)
		.select(sessions.sid, sessions.lastupdate, sessions.sessiondata)
		.where(sessions.lastupdate < get_expired_threshold())
	).run(as_dict=True)

	return [row.sid for row in rows if has_session_expired(row.lastupdate, row.sessiondata)]


def clear_expired_sessions():
	"""This function is meant to be called from scheduler"""
	for sid_hash in get_expired_sessions():
		delete_session(sid_hash=sid_hash, reason="Session Expired")


def get():
	"""get session boot info"""
	from frappe.boot import get_bootinfo
	from frappe.desk.doctype.note.note import get_unseen_notes
	from frappe.flow.lib.model import is_enabled as is_flow_enabled
	from frappe.flow.lib.model import is_turned_off as is_flow_turned_off
	from frappe.utils.change_log import get_change_log
	from frappe.utils.legacy_gravatar_cleanup import (
		should_show_gravatar_deletion_prompt,
	)
	from frappe.utils.new_navigation_nudge import should_show_new_navigation_prompt

	bootinfo = None
	if not getattr(frappe.conf, "disable_session_cache", None):
		# check if cache exists
		bootinfo = frappe.cache.hget("bootinfo", frappe.session.user)
		if bootinfo:
			bootinfo["from_cache"] = 1
			bootinfo["user"]["recent"] = json.dumps(frappe.cache.hget("user_recent", frappe.session.user))

	if not bootinfo:
		# if not create it
		bootinfo = get_bootinfo()
		frappe.cache.hset("bootinfo", frappe.session.user, bootinfo)
		try:
			frappe.cache.ping()
		except redis.exceptions.ConnectionError:
			message = _("Redis cache server not running. Please contact Administrator / Tech support")
			if "messages" in bootinfo:
				bootinfo["messages"].append(message)
			else:
				bootinfo["messages"] = [message]

		# check only when clear cache is done, and don't cache this
		if frappe.local.request:
			bootinfo["change_log"] = get_change_log()

	bootinfo["metadata_version"] = frappe.client_cache.get_value("metadata_version")
	if not bootinfo["metadata_version"]:
		bootinfo["metadata_version"] = reset_metadata_version()

	bootinfo.notes = get_unseen_notes()
	bootinfo.flow_enabled = is_flow_enabled()
	bootinfo.flow_turned_off = is_flow_turned_off()
	bootinfo.notification_unread_count = frappe.db.count(
		"Notification Log", {"read": 0, "for_user": frappe.session.user}
	)
	bootinfo.assets_json = get_assets_json()
	bootinfo.ui_islands = get_ui_islands()
	bootinfo.read_only = bool(frappe.flags.read_only)

	for hook in frappe.get_hooks("extend_bootinfo"):
		frappe.get_attr(hook)(bootinfo=bootinfo)

	bootinfo["lang"] = frappe.translate.get_user_lang()
	bootinfo["disable_async"] = frappe.conf.disable_async

	bootinfo["setup_complete"] = frappe.is_setup_complete()
	bootinfo["apps_data"] = {
		"apps": get_apps() or [],
		"is_desk_apps": 1 if bool(is_desk_apps(get_apps())) else 0,
		"default_path": get_default_path() or "",
	}

	bootinfo["desk_theme"] = frappe.get_cached_value("User", frappe.session.user, "desk_theme") or "Light"
	bootinfo["user"]["impersonated_by"] = frappe.session.data.get("impersonated_by")
	bootinfo["navbar_settings"] = frappe.client_cache.get_doc("Navbar Settings")
	bootinfo.has_app_updates = has_app_update_notifications()
	bootinfo.show_external_link_warning = frappe.get_system_settings("show_external_link_warning")
	bootinfo.show_gravatar_deletion_prompt = should_show_gravatar_deletion_prompt()
	bootinfo.show_new_navigation_prompt = should_show_new_navigation_prompt()

	return bootinfo


@frappe.whitelist()
def get_boot_assets_json():
	return get_assets_json()


@frappe.whitelist(methods=["GET"])
def get_current_build_version() -> str | None:
	"""Version of the assets the site serves now, or None when it is unknown.

	An open page compares it with the `build_version` it booted with, to know that it is outdated.
	"""
	return get_assets_build_version()


def get_csrf_token():
	if not frappe.local.session.data.csrf_token:
		generate_csrf_token()

	return frappe.local.session.data.csrf_token


def generate_csrf_token():
	# //// Neoffice — upstream keeps whatever this request drew. Two pages of one new session opened together (a screen and
	# //// the service worker that keeps a copy of it, two tabs) each drew a token, the session kept the last one, and every
	# //// call of the other page was refused: seen on a kitchen tablet at the moment it is paired (neoffice-maintenance#310).
	frappe.local.session.data.csrf_token = _neoffice_first_csrf_token(frappe.generate_hash())
	if not frappe.in_test:
		frappe.local.session_obj.update(force=True)


# //// Neoffice — added function (no upstream equivalent), for generate_csrf_token. To drop when upstream draws one token
# //// per session.
def _neoffice_first_csrf_token(drawn: str) -> str:
	"""The token of the first request that drew one for this session, for ten minutes; `drawn` when this one is the first."""
	sid = frappe.local.session.sid
	if not sid or sid == "Guest":  # one session for every visitor, and it keeps no token
		return drawn
	try:
		# //// Neoffice — 16: the sid is kept at rest under its hash only
		key = frappe.cache.make_key(f"neoffice:first_csrf_token:{hash_sid(sid)}")
		if frappe.cache.execute_command("SET", key, drawn, "NX", "EX", 600):
			return drawn
		return frappe.as_unicode(frappe.cache.execute_command("GET", key) or drawn)
	except redis.exceptions.RedisError:  # without Redis, as upstream does
		return drawn


class Session:
	__slots__ = ("_update_in_cache", "data", "full_name", "sid", "time_diff", "user", "user_type")

	def __init__(
		self,
		user: str,
		resume: bool = False,
		full_name: str | None = None,
		user_type: str | None = None,
		session_end: str | None = None,
		audit_user: str | None = None,
	):
		request = getattr(frappe.local, "request", None)
		self.sid = cstr(
			frappe.form_dict.pop("sid", None)
			or unquote(request.cookies.get("sid", "Guest") if request is not None else "Guest")
		)
		self.user = user
		self.user_type = user_type
		self.full_name = full_name
		self.data = frappe._dict({"data": frappe._dict({})})
		self.time_diff = None
		self._update_in_cache = False

		# set local session
		frappe.local.session = self.data

		if resume:
			self.resume()
			if self.user != "Guest":
				self.validate_user()

		else:
			if self.user:
				self.validate_user()
				self.start(session_end, audit_user)

	@property
	def sid_hash(self) -> str:
		"""The stored form of `sid`: what the `Sessions` table and the cache key off."""
		return hash_sid(self.sid)

	def validate_user(self):
		if not frappe.get_cached_value("User", self.user, "enabled"):
			frappe.throw(
				_("User {0} is disabled. Please contact your System Manager.").format(
					get_user_display_id(self.user)
				),
				frappe.ValidationError,
			)

	def start(self, session_end: str | None = None, audit_user: str | None = None):
		"""start a new session"""
		# generate sid
		if self.user == "Guest":
			sid = "Guest"
		else:
			sid = frappe.generate_hash()

		self.data.user = self.user
		self.sid = self.data.sid = sid
		self.data.data.user = self.user
		self.data.data.session_ip = frappe.local.request_ip

		if frappe.request:
			self.data.data.user_agent = frappe.request.headers.get("User-Agent")

		if session_end:
			self.data.data.session_end = session_end

		if audit_user:
			self.data.data.audit_user = audit_user

		if self.user != "Guest":
			self.data.data.update(
				{
					"last_updated": frappe.utils.now(),
					"creation": frappe.utils.now(),
					"session_expiry": get_expiry_period(),
					"device": session_device(),  # //// Neoffice — see session_device
					"full_name": self.full_name,
					"user_type": self.user_type,
				}
			)

		# insert session
		if self.user != "Guest":
			self.insert_session_record()

			# update user's login metadata
			now = frappe.utils.now()
			update_user_metadata(
				self.data["user"],
				run_notifications=True,
				last_login=now,
				last_ip=frappe.local.request_ip,
				last_active=now,
			)
			frappe.db.commit()

	def insert_session_record(self):
		Sessions = frappe.qb.DocType("Sessions")
		now = frappe.utils.now()
		# //// Neoffice — device column added to the insert only if the site has it yet
		# //// (f4df4f24de "fix(sessions): tabSessions.device exists on every site, and
		# //// the code copes when it does not yet"), so an unmigrated site can still log in.
		columns = [Sessions.sessiondata, Sessions.user, Sessions.lastupdate, Sessions.sid, Sessions.status]
		values = [
			# //// Neoffice — 16: the session is stored as JSON, under the hash of its sid
			frappe.as_json(self.data["data"], indent=None, separators=(",", ":")),
			self.data["user"],
			now,
			self.sid_hash,
			"Active",
		]
		if sessions_have_device_column():
			columns.append(Sessions.device)
			values.append(self.data["data"].get("device") or "desktop")

		(
			frappe.qb.into(Sessions)
			# //// Neoffice — `device` written too, when the site has the column (our DDL,
			# //// or the patch neoffice_sessions_device_column on older sites).
			.columns(*columns)
			.insert(tuple(values))
		).run()
		frappe.cache.hset("session", self.sid_hash, self.data["data"])

	def resume(self):
		"""non-login request: load a session"""
		import frappe
		from frappe.auth import validate_ip_address

		data = self.get_session_record()

		if data:
			self.data.update({"data": data, "user": data.user, "sid": self.sid})
			self.user = data.user
			validate_ip_address(self.user)
		else:
			self.start_as_guest()

		if self.sid != "Guest":
			frappe.local.lang = frappe.translate.get_user_lang(self.data.user)

	def get_session_record(self):
		"""get session record, or return the standard Guest Record"""
		from frappe.auth import clear_cookies

		r = self.get_session_data()

		if not (r and r.get("user")):
			frappe.response["session_expired"] = 1
			clear_cookies()
			self.sid = "Guest"
			r = self.get_session_data()

		return r

	def get_session_data(self):
		if self.sid == "Guest":
			return frappe._dict({"user": "Guest"})

		data = self.get_session_data_from_cache()
		if not (data and data.get("user")):
			self._update_in_cache = True
			data = self.get_session_data_from_db()
		return data

	def get_session_data_from_cache(self):
		session_data = frappe.cache.hget("session", self.sid_hash)
		if session_data:
			# set user for correct timezone
			self.time_diff = frappe.utils.time_diff_in_seconds(
				frappe.utils.now(), session_data.get("last_updated")
			)
			expiry = get_expiry_in_seconds(session_data.get("session_expiry"))

			if self.time_diff > expiry or (
				(session_end := session_data.get("session_end"))
				and datetime.now(tz=UTC) > datetime.fromisoformat(session_end)
			):
				self._delete_session()
				session_data = None

		return session_data

	def get_session_data_from_db(self):
		sessions = frappe.qb.DocType("Sessions")

		# //// Neoffice — the row is fetched WITHOUT the site-wide threshold, then
		# //// judged on the expiry stamped on the session itself (see
		# //// `has_session_expired`). Upstream filtered in SQL on the global value,
		# //// so a session granted a longer life was dropped here the first time it
		# //// was read from the database rather than from the cache.
		record = (
			frappe.qb.from_(sessions)
			.select(sessions.user, sessions.sessiondata, sessions.lastupdate)
			.where(sessions.sid == self.sid_hash)
			# //// Neoffice — upstream's `.where(sessions.lastupdate > get_expired_threshold())` removed here
			# //// (19aadb658b 2026-08-28 "fix(sessions): a per-session expiry was honoured in one code path out of three")
		).run()

		# //// Neoffice — the expiry test moved out of SQL into has_session_expired() (19aadb658b, see above)
		if record and not has_session_expired(record[0][2], record[0][1]):
			data = frappe.parse_json(record[0][1] or "{}")
			data.user = record[0][0]
		else:
			self._delete_session()
			data = None

		return data

	def _delete_session(self):
		delete_session(sid_hash=self.sid_hash, reason="Session Expired")

	def start_as_guest(self):
		"""all guests share the same 'Guest' session"""
		self.user = "Guest"
		self.start()

	def update(self, force=False):
		"""extend session expiry"""

		if frappe.session.user == "Guest":
			return

		now = frappe.utils.now_datetime()

		# update session in db
		last_updated = self.data.data.last_updated
		time_diff = frappe.utils.time_diff_in_seconds(now, last_updated) if last_updated else None

		threshold = min(get_expiry_in_seconds() / 2, 600) or 600

		# database persistence is secondary, don't update it too often
		updated_in_db = False
		if (
			force or (time_diff is None) or (time_diff > threshold) or self._update_in_cache
		) and not frappe.flags.read_only:
			# //// Neoffice — upstream updates the row without looking whether it is still there, then writes the
			# //// session in the cache: a request that ends after its session was closed put it back, and the sign-out
			# //// was undone (neoffice-maintenance#3902). Without its row, a session is not kept. The row is locked
			# //// until the commit, so a sign-out that comes meanwhile clears the cache after us. To drop when
			# //// upstream's update stops writing a session whose row is gone (still so in develop, December 2026).
			if self.sid != "Guest" and not self._neoffice_row_is_there():
				frappe.cache.hdel("session", self.sid_hash)
				return False

			self.data.data.last_updated = now
			self.data.data.lang = str(frappe.lang)
			self.data.data.session_ip = frappe.local.request_ip

			Sessions = frappe.qb.DocType("Sessions")
			# update sessions table
			(
				frappe.qb.update(Sessions)
				.where(Sessions.sid == self.sid_hash)
				.set(
					Sessions.sessiondata,
					frappe.as_json(self.data["data"], indent=None, separators=(",", ":")),
				)
				.set(Sessions.lastupdate, now)
			).run()

			update_user_metadata(frappe.session.user, last_active=now, last_ip=frappe.local.request_ip)

			# //// Neoffice — the cache is written before the commit, not after as upstream does: the lock above (#3902)
			frappe.cache.hset("session", self.sid_hash, self.data["data"])
			frappe.db.commit(chain=True)
			updated_in_db = True

		return updated_in_db

	# //// Neoffice — added method (no upstream equivalent), for update (#3902).
	def _neoffice_row_is_there(self) -> bool:
		"""Whether this session still has its row, held until the commit."""
		sessions = frappe.qb.DocType("Sessions")
		return bool(
			frappe.qb.from_(sessions).select(sessions.sid).where(sessions.sid == self.sid_hash).for_update().run()
		)

	def set_impersonated(self, original_user):
		self.data.data.impersonated_by = original_user
		# Forcefully flush session
		self.update(force=True)


def update_user_metadata(
	user: str,
	*,
	last_login: str | None = None,
	last_ip: str | None = None,
	last_active: str | None = None,
	run_notifications: bool = False,
):
	"""Best-effort update of a user's session metadata (``last_login``, ``last_ip``, ``last_active``).

	A user can be logged in from many sessions/tabs at once, so these writes frequently
	contend on the same User row and can deadlock. The data is non-critical -- the next
	request refreshes it -- so the write is wrapped in a savepoint and any failure is
	swallowed rather than aborting the surrounding transaction.
	"""
	values = {}
	if last_login is not None:
		values["last_login"] = last_login
	if last_ip is not None:
		values["last_ip"] = last_ip
	if last_active is not None:
		values["last_active"] = last_active

	if user == "Guest" or not values:
		return

	with savepoint(frappe.QueryDeadlockError):
		user_doctype = frappe.qb.DocType("User")
		query = frappe.qb.update(user_doctype).where(user_doctype.name == user)
		for field, value in values.items():
			query = query.set(user_doctype[field], value)
		query.run()

		if run_notifications:
			user_doc = frappe.get_lazy_doc("User", user)
			user_doc.run_notifications("before_change")
			user_doc.run_notifications("on_update")


def get_expiry_period_for_query():
	if frappe.db.db_type == "postgres":
		return get_expiry_period()
	else:
		return get_expiry_in_seconds()


def get_expiry_in_seconds(expiry=None):
	if not expiry:
		expiry = get_expiry_period()

	parts = expiry.split(":")
	return (cint(parts[0]) * 3600) + (cint(parts[1]) * 60) + cint(parts[2])


def get_expired_threshold():
	"""Get cutoff time before which all sessions are considered expired."""

	now = frappe.utils.now()
	expiry_in_seconds = get_expiry_in_seconds()

	return add_to_date(now, seconds=-expiry_in_seconds, as_string=True)


def get_expiry_period():
	exp_sec = frappe.get_system_settings("session_expiry") or "240:00:00"

	# incase seconds is missing
	if len(exp_sec.split(":")) == 2:
		exp_sec = exp_sec + ":00"

	return exp_sec
