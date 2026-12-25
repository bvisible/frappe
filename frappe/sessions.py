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
import frappe.defaults
import frappe.model.meta
import frappe.translate
import frappe.utils
from frappe import _
from frappe.apps import get_apps, get_default_path, is_desk_apps
from frappe.cache_manager import clear_user_cache
from frappe.query_builder import Order
from frappe.utils import cint, cstr, get_assets_json
from frappe.utils.change_log import has_app_update_notifications
from frappe.utils.data import add_to_date


@frappe.whitelist()
def clear():
	frappe.local.session_obj.update(force=True)
	frappe.local.db.commit()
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

	for sid in get_sessions_to_clear(user, keep_current, force):
		delete_session(sid, reason=reason)


def get_sessions_to_clear(user=None, keep_current=False, force=False):
	"""Returns sessions of the current user. Called at login / logout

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
		session_id = session_id.where(session.sid != frappe.session.sid)

	query = session_id.select(session.sid).orderby(session.lastupdate, order=Order.desc)

	return query.run(pluck=True)[offset:]


def delete_session(sid=None, user=None, reason="Session Expired"):
	from frappe.core.doctype.activity_log.feed import logout_feed

	if frappe.flags.read_only:
		# This isn't manually initiated logout, most likely user's cookies were expired in such case
		# we should just ignore it till database is back up again.
		return

	if sid and not user:
		table = frappe.qb.DocType("Sessions")
		user_details = frappe.qb.from_(table).where(table.sid == sid).select(table.user).run(as_dict=True)
		if user_details:
			user = user_details[0].get("user")

	logout_feed(user, reason)
	frappe.db.delete("Sessions", {"sid": sid})
	frappe.db.commit()

	frappe.cache.hdel("session", sid)
	frappe.cache.hdel("last_db_session_update", sid)


def clear_all_sessions(reason=None):
	"""This effectively logs out all users"""
	frappe.only_for("Administrator")
	if not reason:
		reason = "Deleted All Active Session"
	for sid in frappe.qb.from_("Sessions").select("sid").run(pluck=True):
		delete_session(sid, reason=reason)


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
	# //// (`insert_session_record` writes str(self.data["data"])): `session_expiry`
	# //// sits at the top level. The first version of this helper looked for a
	# //// nested "data" key — the shape of the in-memory session object, not of
	# //// the column — so it found nothing, fell back to the site's 6 hours, and
	# //// the nightly sweep kept deleting every "stay signed in" session older
	# //// than 6 hours. Found 2026-09-09 by ageing a real session 26 hours and
	# //// running the sweep. Both shapes are read, so nothing depends on which
	# //// one a caller hands over.
	"""
	try:
		data = frappe.safe_eval(sessiondata or "{}")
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
	"""Returns list of expired sessions"""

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
	for sid in get_expired_sessions():
		delete_session(sid, reason="Session Expired")


def get():
	"""get session boot info"""
	from frappe.boot import get_bootinfo, get_unseen_notes
	from frappe.utils.change_log import get_change_log
	from frappe.utils.legacy_gravatar_cleanup import (
		should_show_gravatar_deletion_prompt,
	)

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

	bootinfo["metadata_version"] = frappe.cache.get_value("metadata_version")
	if not bootinfo["metadata_version"]:
		bootinfo["metadata_version"] = frappe.reset_metadata_version()

	bootinfo.notes = get_unseen_notes()
	bootinfo.assets_json = get_assets_json()
	bootinfo.read_only = bool(frappe.flags.read_only)

	for hook in frappe.get_hooks("extend_bootinfo"):
		frappe.get_attr(hook)(bootinfo=bootinfo)

	bootinfo["lang"] = frappe.translate.get_user_lang()
	bootinfo["disable_async"] = frappe.conf.disable_async

	bootinfo["setup_complete"] = frappe.is_setup_complete()
	apps = get_apps() or []
	bootinfo["apps_data"] = {
		"apps": apps,
		"is_desk_apps": 1 if bool(is_desk_apps(apps)) else 0,
		"default_path": get_default_path(apps) or "",
	}

	bootinfo["desk_theme"] = frappe.db.get_value("User", frappe.session.user, "desk_theme") or "Light"
	bootinfo["user"]["impersonated_by"] = frappe.session.data.get("impersonated_by")
	bootinfo["navbar_settings"] = frappe.get_cached_doc("Navbar Settings")
	bootinfo.has_app_updates = has_app_update_notifications()
	bootinfo.show_gravatar_deletion_prompt = should_show_gravatar_deletion_prompt()

	return bootinfo


@frappe.whitelist()
def get_boot_assets_json():
	return get_assets_json()


def get_csrf_token():
	if not frappe.local.session.data.csrf_token:
		generate_csrf_token()

	return frappe.local.session.data.csrf_token


def generate_csrf_token():
	# //// Neoffice — upstream keeps whatever this request drew. Two pages of one new session opened together (a screen and
	# //// the service worker that keeps a copy of it, two tabs) each drew a token, the session kept the last one, and every
	# //// call of the other page was refused: seen on a kitchen tablet at the moment it is paired (neoffice-maintenance#310).
	frappe.local.session.data.csrf_token = _neoffice_first_csrf_token(frappe.generate_hash())
	if not frappe.flags.in_test:
		frappe.local.session_obj.update(force=True)


# //// Neoffice — added function (no upstream equivalent), for generate_csrf_token. To drop when upstream draws one token
# //// per session.
def _neoffice_first_csrf_token(drawn: str) -> str:
	"""The token of the first request that drew one for this session, for ten minutes; `drawn` when this one is the first."""
	sid = frappe.local.session.sid
	if not sid or sid == "Guest":  # one session for every visitor, and it keeps no token
		return drawn
	try:
		key = frappe.cache.make_key(f"neoffice:first_csrf_token:{sid}")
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
		self.sid = cstr(frappe.form_dict.get("sid") or unquote(frappe.request.cookies.get("sid", "Guest")))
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

	def validate_user(self):
		if not frappe.get_cached_value("User", self.user, "enabled"):
			frappe.throw(
				_("User {0} is disabled. Please contact your System Manager.").format(self.user),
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

			# update user
			user = frappe.get_doc("User", self.data["user"])
			user_doctype = frappe.qb.DocType("User")
			(
				frappe.qb.update(user_doctype)
				.set(user_doctype.last_login, frappe.utils.now())
				.set(user_doctype.last_ip, frappe.local.request_ip)
				.set(user_doctype.last_active, frappe.utils.now())
				.where(user_doctype.name == self.data["user"])
			).run()

			user.run_notifications("before_change")
			user.run_notifications("on_update")
			frappe.db.commit()

	def insert_session_record(self):
		Sessions = frappe.qb.DocType("Sessions")
		now = frappe.utils.now()
		# //// Neoffice — device column added to the insert only if the site has it yet
		# //// (f4df4f24de "fix(sessions): tabSessions.device exists on every site, and
		# //// the code copes when it does not yet"), so an unmigrated site can still log in.
		columns = [Sessions.sessiondata, Sessions.user, Sessions.lastupdate, Sessions.sid, Sessions.status]
		values = [str(self.data["data"]), self.data["user"], now, self.data["sid"], "Active"]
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
		frappe.cache.hset("session", self.data.sid, self.data)

	def resume(self):
		"""non-login request: load a session"""
		import frappe
		from frappe.auth import validate_ip_address

		data = self.get_session_record()

		if data:
			self.data.update({"data": data, "user": data.user, "sid": self.sid})
			self.user = data.user
			self.validate_user()
			validate_ip_address(self.user)
		else:
			self.start_as_guest()

		if self.sid != "Guest":
			frappe.local.user_lang = frappe.translate.get_user_lang(self.data.user)
			frappe.local.lang = frappe.local.user_lang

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
		data = frappe.cache.hget("session", self.sid)
		if data:
			data = frappe._dict(data)
			session_data = data.get("data", {})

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
				data = None

		return data and data.data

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
			.where(sessions.sid == self.sid)
			# //// Neoffice — upstream's `.where(sessions.lastupdate > get_expired_threshold())` removed here
			# //// (19aadb658b 2026-08-28 "fix(sessions): a per-session expiry was honoured in one code path out of three")
		).run()

		# //// Neoffice — the expiry test moved out of SQL into has_session_expired() (19aadb658b, see above)
		if record and not has_session_expired(record[0][2], record[0][1]):
			data = frappe._dict(frappe.safe_eval((record and record[0][1]) or "{}"))
			data.user = record[0][0]
		else:
			self._delete_session()
			data = None

		return data

	def _delete_session(self):
		delete_session(self.sid, reason="Session Expired")

	def start_as_guest(self):
		"""all guests share the same 'Guest' session"""
		self.user = "Guest"
		self.start()

	def update(self, force=False):
		"""extend session expiry"""

		if frappe.session.user == "Guest":
			return

		now = frappe.utils.now()

		Sessions = frappe.qb.DocType("Sessions")

		# update session in db
		last_updated = frappe.cache.hget("last_db_session_update", self.sid)
		time_diff = frappe.utils.time_diff_in_seconds(now, last_updated) if last_updated else None

		threshold = min(get_expiry_in_seconds() / 2, 600) or 600

		# database persistence is secondary, don't update it too often
		updated_in_db = False
		if (force or (time_diff is None) or (time_diff > threshold)) and not frappe.flags.read_only:
			# //// Neoffice — upstream updates the row without looking whether it is still there, then writes the
			# //// session in the cache: a request that ends after its session was closed put it back, and the sign-out
			# //// was undone (neoffice-maintenance#3902). Without its row, a session is not kept. The row is locked
			# //// until the commit, so a sign-out that comes meanwhile clears the cache after us. To drop when
			# //// upstream's update stops writing a session whose row is gone (still so in develop, December 2026).
			if self.sid != "Guest" and not self._neoffice_row_is_there():
				frappe.cache.hdel("session", self.sid)
				frappe.cache.hdel("last_db_session_update", self.sid)
				return False

			self.data.data.last_updated = now
			self.data.data.lang = str(frappe.lang)
			# update sessions table
			(
				frappe.qb.update(Sessions)
				.where(Sessions.sid == self.data["sid"])
				.set(Sessions.sessiondata, str(self.data["data"]))
				.set(Sessions.lastupdate, now)
			).run()

			frappe.db.set_value("User", frappe.session.user, "last_active", now, update_modified=False)

			# //// Neoffice — the cache is written before the commit, not after as upstream does: the lock above (#3902)
			frappe.cache.hset("last_db_session_update", self.sid, now)
			frappe.cache.hset("session", self.sid, self.data)
			frappe.db.commit()
			updated_in_db = True

		return updated_in_db

	# //// Neoffice — added method (no upstream equivalent), for update (#3902).
	def _neoffice_row_is_there(self) -> bool:
		"""Whether this session still has its row, held until the commit."""
		sessions = frappe.qb.DocType("Sessions")
		return bool(
			frappe.qb.from_(sessions).select(sessions.sid).where(sessions.sid == self.sid).for_update().run()
		)

	def set_impersonated(self, original_user):
		self.data.data.impersonated_by = original_user
		# Forcefully flush session
		self.update(force=True)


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
	exp_sec = frappe.defaults.get_global_default("session_expiry") or "240:00:00"

	# incase seconds is missing
	if len(exp_sec.split(":")) == 2:
		exp_sec = exp_sec + ":00"

	return exp_sec


def get_geo_from_ip(ip_addr):
	try:
		from geolite2 import geolite2

		with geolite2 as f:
			reader = f.reader()
			data = reader.get(ip_addr)

			return frappe._dict(data)
	except ImportError:
		return
	except ValueError:
		return
	except TypeError:
		return


def get_geo_ip_country(ip_addr):
	match = get_geo_from_ip(ip_addr)
	if match:
		return match.country
