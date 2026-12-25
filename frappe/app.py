# Copyright (c) 2015, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE

import functools
import gc
import logging
import os
import re

from werkzeug.exceptions import HTTPException, NotFound
from werkzeug.middleware.profiler import ProfilerMiddleware
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.middleware.shared_data import SharedDataMiddleware
from werkzeug.wrappers import Request, Response
from werkzeug.wsgi import ClosingIterator

import frappe
import frappe.api
import frappe.handler
import frappe.monitor
import frappe.rate_limiter
import frappe.recorder
import frappe.utils.response
from frappe import _
from frappe.auth import SAFE_HTTP_METHODS, UNSAFE_HTTP_METHODS, HTTPRequest, validate_auth
from frappe.middlewares import StaticDataMiddleware
from frappe.permissions import handle_does_not_exist_error
from frappe.utils import CallbackManager, cint, get_request_host, get_site_name
from frappe.utils.data import escape_html
from frappe.utils.deprecations import deprecation_warning
from frappe.utils.error import log_error_snapshot
from frappe.website.serve import get_response

_site = None
_sites_path = os.environ.get("SITES_PATH", ".")


# If gc.freeze is done then importing modules before forking allows us to share the memory
if frappe._tune_gc:
	import gettext

	import babel
	import babel.messages
	import bleach
	import num2words
	import pydantic

	import frappe.boot
	import frappe.client
	import frappe.core.doctype.file.file
	import frappe.core.doctype.user.user
	import frappe.database.mariadb.database  # Load database related utils
	import frappe.database.query
	import frappe.desk.desktop  # workspace
	import frappe.desk.form.save
	import frappe.model.db_query
	import frappe.query_builder
	import frappe.utils.background_jobs  # Enqueue is very common
	import frappe.utils.data  # common utils
	import frappe.utils.jinja  # web page rendering
	import frappe.utils.jinja_globals
	import frappe.utils.redis_wrapper  # Exact redis_wrapper
	import frappe.utils.safe_exec
	import frappe.utils.typing_validations  # any whitelisted method uses this
	import frappe.website.path_resolver  # all the page types and resolver
	import frappe.website.router  # Website router
	import frappe.website.website_generator  # web page doctypes

# end: module pre-loading

# better werkzeug default
# this is necessary because frappe desk sends most requests as form data
# and some of them can exceed werkzeug's default limit of 500kb
Request.max_form_memory_size = None


# Callbacks that run after every response, before any deferred during the request
DEFAULT_AFTER_RESPONSE_CALLBACKS = (
	frappe.rate_limiter.update,
	frappe.recorder.dump,
)


def get_after_response_callbacks():
	"""Yield default callbacks, then any deferred during the request, in order of addition.

	The request's queue is consumed as it is yielded, so callbacks registered
	by other callbacks are picked up too."""

	yield from DEFAULT_AFTER_RESPONSE_CALLBACKS

	request = getattr(frappe.local, "request", None)
	if callback_manager := getattr(request, "after_response", None):
		functions = callback_manager._functions
		while functions:
			yield functions.popleft()
	else:
		frappe.logger("after_response").error("No request or after_response callback manager found")


def run_after_response_callbacks():
	"""Run all after-response callbacks.

	The response is already sent by this point, so a failing callback can
	neither be reported to the client nor prevent the rest from running."""

	for func in get_after_response_callbacks():
		try:
			func()
		except Exception:
			frappe.logger("after_response").error(
				f"Failed to run after response callback: {func}", exc_info=True
			)


def after_response_wrapper(app):
	"""Wrap a WSGI application to call after_response hooks after we have responded.

	This is done to reduce response time by deferring expensive tasks."""

	@functools.wraps(app)
	def application(environ, start_response):
		# //// Neoffice — an exception that leaves the request (raised by `sync_database` in the `else:` of application(), by
		# //// handle_exception() when the error page fails like the page it replaces, or by the `finally:`) never reached the
		# //// ClosingIterator below, so frappe.destroy() did not run: the gunicorn worker kept the request's connection open,
		# //// idle, with its transaction and the metadata locks of every table the request had read, until the garbage
		# //// collector freed it (never, in a worker without traffic). A DROP or ALTER on those tables then waited without end:
		# //// the order script of a new instance (neoffice-maintenance#2407), the migrate of an update. Upstream has the same
		# //// path (version-15 and develop); drop this when it closes the connection of a request that raises.
		try:
			response = app(environ, start_response)
		except BaseException:
			close_failed_request()
			raise
		return ClosingIterator(
			# //// Neoffice — the response obtained in the try above (was `app(environ, start_response)` here)
			response,
			(
				run_after_response_callbacks,
				frappe.destroy,
			),
		)

	return application


def close_failed_request():
	"""Close the connection of a request that raised before it had a response, without hiding what it raised."""
	# //// Neoffice — added with the close in after_response_wrapper (neoffice-maintenance#2407)
	try:
		frappe.destroy()
	except Exception:
		frappe.logger().error("Failed to close the connection of a request that raised", exc_info=True)


@after_response_wrapper
@Request.application
def application(request: Request):
	response = None

	try:
		rollback = True

		init_request(request)

		validate_auth()

		if request.method == "OPTIONS":
			response = Response()

		elif frappe.form_dict.cmd:
			deprecation_warning(
				f"{frappe.form_dict.cmd}: Sending `cmd` for RPC calls is deprecated, call REST API instead `/api/method/cmd`"
			)
			frappe.handler.handle()
			response = frappe.utils.response.build_response("json")

		elif request.path.startswith("/api/"):
			response = frappe.api.handle(request)

		elif request.path.startswith("/backups"):
			response = frappe.utils.response.download_backup(request.path)

		# //// Neoffice — the blob routes of Frappe develop (frappe.storage backport), behind the `storage_v2` site key.
		# //// Upstream does not gate them (a blob URL stored while the key was on must keep working after it is turned
		# //// off); here the key stays on for as long as a site holds blobs, and with it off the two branches below
		# //// are the version-15 ones, byte for byte. Delete with the backport (Frappe 17 serves them itself).
		elif request.path.startswith("/private/files/"):
			if frappe.conf.storage_v2:
				from frappe.storage import serve as storage_serve

				response = storage_serve.serve_private_file(request.path)
			else:
				response = frappe.utils.response.download_private_file(request.path)

		elif request.path.startswith("/files/") and frappe.conf.storage_v2:
			# nginx serves the files found on disk; this is everything else
			from frappe.storage import serve as storage_serve

			response = storage_serve.serve_public_file(request.path)

		elif request.path == "/.well-known/security.txt" and request.method == "GET":
			if request.scheme != "https":
				raise NotFound
			security_settings = frappe.get_doc("Security Settings")
			response = Response(security_settings.security_txt, content_type="text/plain")

		elif request.method in ("GET", "HEAD", "POST"):
			response = get_response()

		else:
			raise NotFound

	except HTTPException as e:
		return e

	except Exception as e:
		# //// Neoffice — was `handle_exception(e)`: see answer_exception()
		response = answer_exception(e, request)

	else:
		# //// Neoffice — the commit of a method that answered can be what finds the connection gone: the caller reads an
		# //// error and never the method's answer, since nothing of it was kept. Any other failure leaves the request as
		# //// upstream lets it (the connection is closed by after_response_wrapper).
		try:
			rollback = sync_database(rollback)
		except Exception as e:
			if not is_connection_lost():
				raise
			frappe.local.response.pop("message", None)
			response = answer_exception(e, request)

	finally:
		# Important note:
		# this function *must* always return a response, hence any exception thrown outside of
		# try..catch block like this finally block needs to be handled appropriately.

		# //// Neoffice — the rollback is guarded, as the hooks below already are: on a connection that is gone it raised
		# //// over the response, and the visitor read a bare « Internal Server Error »
		try:
			if rollback and request.method in UNSAFE_HTTP_METHODS and frappe.db:
				frappe.db.rollback()
		except Exception:
			frappe.logger().error(f"Failed to roll back {request.method} {request.path}", exc_info=True)

		try:
			run_after_request_hooks(request, response)
		except Exception:
			# We can not handle exceptions safely here.
			frappe.logger().error("Failed to run after request hook", exc_info=True)

		log_request(request, response)
		process_response(response)

	return response


def is_connection_lost() -> bool:
	"""Whether the driver has given up the connection of this request (killed or timed out by the server, network cut)."""
	# //// Neoffice — added with answer_exception(). pymysql drops its socket when a query finds the server gone, and
	# //// `open` says so; a driver without `open` (psycopg2 has `closed`) is left to upstream's behaviour.
	connection = getattr(frappe.db, "_conn", None) if frappe.db else None
	return connection is not None and not getattr(connection, "open", True)


def answer_exception(e: Exception, request: Request) -> Response:
	"""handle_exception(), on a connection that works: what failed is written before anything asks the database again."""
	# //// Neoffice — added: upstream calls handle_exception() straight. It reads the database to answer (is a traceback
	# //// allowed, the error page), so when the connection was the thing that failed it raised in its turn: the visitor
	# //// read a bare « Internal Server Error », and no log said which request failed nor of what
	# //// (neoffice-maintenance#3558). The log file comes first, with the request and the whole chain of exceptions, then
	# //// a new connection, on which the request is answered and logged like any other. The lost transaction stays lost.
	# //// Drop this when upstream answers a request whose connection died.
	if not is_connection_lost():
		try:
			return handle_exception(e)
		except Exception:
			if not is_connection_lost():
				raise

	frappe.logger().error(
		f"The database connection was lost during {request.method} {request.path}", exc_info=e
	)
	frappe.db.connect()  # the connection it replaces has no socket left to close
	return handle_exception(e)


def run_after_request_hooks(request, response):
	if not getattr(frappe.local, "initialised", False):
		return

	for after_request_task in frappe.get_hooks("after_request"):
		frappe.call(after_request_task, response=response, request=request)


def init_request(request):
	frappe.local.request = request
	frappe.local.request.after_response = CallbackManager()

	frappe.local.is_ajax = frappe.get_request_header("X-Requested-With") == "XMLHttpRequest"

	site = _site or request.headers.get("X-Frappe-Site-Name") or get_site_name(get_request_host(request))
	frappe.init(site=site, sites_path=_sites_path, force=True)

	if not (frappe.local.conf and frappe.local.conf.db_name):
		# site does not exist
		raise NotFound

	# //// Neoffice — frappe.init() above connects by itself when Redis has lost `installed_app_modules` and the global
	# //// defaults (any clear-cache): setup_module_map() → get_installed_apps() → connect(), which reads tabDefaultValue.
	# //// connect() below replaced that connection without closing it, and the worker kept it open, idle, with its
	# //// transaction and metadata lock, until the garbage collector freed it (neoffice-maintenance#2407).
	if frappe.db:
		frappe.db.close()
	frappe.connect(set_admin_as_user=False)
	# //// Neoffice — a site in maintenance still serves the methods it names in `maintenance_open_methods`
	# //// (site_config.json, dotted paths). The hub keeps the relays its client instances call at any hour (their
	# //// mail, SMS, payment and bank bridges) running while its own desk is closed for an update, which is what
	# //// maintenance mode is for (neoffice-maintenance#1785). Only this request sees it lifted, on a copy of its config.
	lifted = bool(frappe.local.conf.maintenance_mode and is_open_during_maintenance(request))
	if lifted:
		frappe.local.conf = frappe._dict(frappe.local.conf, maintenance_mode=0)
	if frappe.local.conf.maintenance_mode:
		if frappe.local.conf.allow_reads_during_maintenance:
			setup_read_only_mode()
		else:
			raise frappe.SessionStopped("Session Stopped")

	# //// Neoffice — v16 lets an app name request paths whose body it reads itself (hook `streaming_request_paths`: the
	# //// Drive's WebDAV PUT, suite/drive/webdav). v15 buffered every body in memory under `max_file_size` (25 MB by
	# //// default) and refused the rest, which made a big WebDAV upload impossible whatever nginx allowed. For those
	# //// paths the cap is lifted and the body is left unread: the app streams it, bounded by the owner's quota. With no
	# //// app naming a path nothing changes. Drop this when the fleet moves to v16.
	streaming = is_streaming_request(request)
	if streaming:
		request.max_content_length = None
	elif request.path.startswith("/api/method/upload_file"):
		from frappe.core.api.file import get_max_file_size

		request.max_content_length = get_max_file_size()
	else:
		request.max_content_length = cint(frappe.local.conf.get("max_file_size")) or 25 * 1024 * 1024
	# //// Neoffice — the body of a streaming path is left unread
	make_form_dict(request, streaming=streaming)
	# //// Neoffice — a `cmd` among the arguments makes application() run that method instead of the path's: the
	# //// maintenance lifted for the path's method does not cover it (neoffice-maintenance#1785)
	if lifted and frappe.form_dict.cmd:
		raise frappe.SessionStopped("Session Stopped")

	if request.method != "OPTIONS":
		frappe.local.http_request = HTTPRequest()

	for before_request_task in frappe.get_hooks("before_request"):
		frappe.call(before_request_task)


# //// Neoffice — added with the maintenance exception, see init_request (neoffice-maintenance#1785)
OPEN_METHOD_PREFIXES = ("/api/method/", "/api/v1/method/", "/api/v2/method/")


def is_open_during_maintenance(request) -> bool:
	"""Whether this request calls a method the site keeps open while in maintenance (`maintenance_open_methods`)."""
	# //// Neoffice — added with the maintenance exception, see init_request
	open_methods = frappe.local.conf.get("maintenance_open_methods") or ()
	if isinstance(open_methods, str):
		open_methods = (open_methods,)
	path = request.path or ""
	for prefix in OPEN_METHOD_PREFIXES:
		if path.startswith(prefix):
			return path[len(prefix) :].rstrip("/") in set(open_methods)
	return False


def is_streaming_request(request) -> bool:
	"""Whether an app reads the body of this request itself (hook `streaming_request_paths`)."""
	# //// Neoffice — added with the hook, see init_request
	# //// Neoffice — a PUT only, as upstream's `is_streaming_request` (frappe/frappe develop). The first version of this
	# //// backport answered for every method, so a POST with a JSON body under a named path (Drive's
	# //// `POST /api/suite/drive/uploads/<id>/finish`) reached its handler with no argument and was refused. Drop this
	# //// line with the whole hook when the fleet moves to v16.
	if request.method != "PUT":
		return False
	paths = frappe.get_hooks("streaming_request_paths")
	return bool(paths) and request.path.startswith(tuple(paths))


def setup_read_only_mode():
	"""During maintenance_mode reads to DB can still be performed to reduce downtime. This
	function sets up read only mode

	- Setting global flag so other pages, desk and database can know that we are in read only mode.
	- Setup read only database access either by:
	    - Connecting to read replica if one exists
	    - Or setting up read only SQL transactions.
	"""
	frappe.flags.read_only = True

	# If replica is available then just connect replica, else setup read only transaction.
	if frappe.conf.read_from_replica:
		frappe.connect_replica()
	else:
		frappe.db.begin(read_only=True)


def log_request(request, response):
	if hasattr(frappe.local, "conf") and frappe.local.conf.enable_frappe_logger:
		frappe.logger("frappe.web", allow_site=frappe.local.site).info(
			{
				"site": frappe.local.site,
				"remote_addr": getattr(request, "remote_addr", "NOTFOUND"),
				"pid": os.getpid(),
				"user": getattr(frappe.local.session, "user", "NOTFOUND"),
				"base_url": getattr(request, "base_url", "NOTFOUND"),
				"full_path": getattr(request, "full_path", "NOTFOUND"),
				"method": getattr(request, "method", "NOTFOUND"),
				"scheme": getattr(request, "scheme", "NOTFOUND"),
				"http_status_code": getattr(response, "status_code", "NOTFOUND"),
			}
		)


def process_response(response):
	if not response:
		return

	# set cookies
	if hasattr(frappe.local, "cookie_manager"):
		frappe.local.cookie_manager.flush_cookies(response=response)

	# rate limiter headers
	if hasattr(frappe.local, "rate_limiter"):
		response.headers.extend(frappe.local.rate_limiter.headers())

	if trace_id := frappe.monitor.get_trace_id():
		response.headers.extend({"X-Frappe-Request-Id": trace_id})

	# CORS headers
	if hasattr(frappe.local, "conf"):
		set_cors_headers(response)


def set_cors_headers(response):
	if not (
		(allowed_origins := frappe.conf.allow_cors)
		and (request := frappe.local.request)
		and (origin := request.headers.get("Origin"))
	):
		return

	if allowed_origins != "*":
		if not isinstance(allowed_origins, list):
			allowed_origins = [allowed_origins]

		if origin not in allowed_origins:
			return

	cors_headers = {
		"Access-Control-Allow-Credentials": "true",
		"Access-Control-Allow-Origin": origin,
		"Vary": "Origin",
	}

	# only required for preflight requests
	if request.method == "OPTIONS":
		cors_headers["Access-Control-Allow-Methods"] = request.headers.get("Access-Control-Request-Method")

		if allowed_headers := request.headers.get("Access-Control-Request-Headers"):
			cors_headers["Access-Control-Allow-Headers"] = allowed_headers

		# allow browsers to cache preflight requests for upto a day
		if not frappe.conf.developer_mode:
			cors_headers["Access-Control-Max-Age"] = "86400"

	response.headers.extend(cors_headers)


# //// Neoffice — `streaming`: see init_request (the hook `streaming_request_paths`)
def make_form_dict(request: Request, streaming: bool = False):
	import json

	# //// Neoffice — a streaming body is the app's to read: only the query string is parsed here (see init_request)
	request_data = "" if streaming else request.get_data(as_text=True)
	if request_data and request.is_json:
		args = json.loads(request_data)
	else:
		args = {}
		args.update(request.args or {})
		if not streaming:  # //// Neoffice — reading the form would read the body
			args.update(request.form or {})

	if isinstance(args, dict):
		frappe.local.form_dict = frappe._dict(args)
		# _ is passed by $.ajax so that the request is not cached by the browser. So, remove _ from form_dict
		frappe.local.form_dict.pop("_", None)
	elif isinstance(args, list):
		frappe.local.form_dict["data"] = args
	else:
		frappe.throw(_("Invalid request arguments"))


@handle_does_not_exist_error
def handle_exception(e):
	response = None
	http_status_code = getattr(e, "http_status_code", 500)
	return_as_message = False
	accept_header = frappe.get_request_header("Accept") or ""
	respond_as_json = (
		frappe.get_request_header("Accept") and (frappe.local.is_ajax or "application/json" in accept_header)
	) or (frappe.local.request.path.startswith("/api/") and not accept_header.startswith("text"))

	if not frappe.session.user:
		# If session creation fails then user won't be unset. This causes a lot of code that
		# assumes presence of this to fail. Session creation fails => guest or expired login
		# usually.
		frappe.session.user = "Guest"

	if respond_as_json:
		# handle ajax responses first
		# if the request is ajax, send back the trace or error message
		response = frappe.utils.response.report_error(http_status_code)

	elif isinstance(e, frappe.SessionStopped):
		response = frappe.utils.response.handle_session_stopped()

	elif (
		http_status_code == 500
		and (frappe.db and isinstance(e, frappe.db.InternalError))
		and (frappe.db and (frappe.db.is_deadlocked(e) or frappe.db.is_timedout(e)))
	):
		http_status_code = 508

	elif http_status_code == 401:
		frappe.respond_as_web_page(
			_("Session Expired"),
			_("Your session has expired, please login again to continue."),
			http_status_code=http_status_code,
			indicator_color="red",
		)
		return_as_message = True

	elif http_status_code == 403:
		frappe.respond_as_web_page(
			_("Not Permitted"),
			_("You do not have enough permissions to complete the action"),
			http_status_code=http_status_code,
			indicator_color="red",
		)
		return_as_message = True

	elif http_status_code == 404:
		frappe.respond_as_web_page(
			_("Not Found"),
			_("The resource you are looking for is not available"),
			http_status_code=http_status_code,
			indicator_color="red",
		)
		return_as_message = True

	elif http_status_code == 429:
		# //// Neoffice — `respond()` alone answers None unless the site-wide limiter refused the request, and a request
		# //// without a response is « Internal Server Error »: every other 429 gets a page (frappe/rate_limiter.py)
		response = frappe.rate_limiter.respond() or frappe.rate_limiter.too_many_requests_page()

	else:
		traceback = "<pre>" + escape_html(frappe.get_traceback()) + "</pre>"
		# disable traceback in production if flag is set
		if frappe.local.flags.disable_traceback or (
			not frappe.utils.response.is_traceback_allowed() and not frappe.local.dev_server
		):
			traceback = ""

		frappe.respond_as_web_page(
			"Server Error", traceback, http_status_code=http_status_code, indicator_color="red", width=640
		)
		return_as_message = True

	if e.__class__ == frappe.AuthenticationError:
		if hasattr(frappe.local, "login_manager"):
			frappe.local.login_manager.clear_cookies()

	if http_status_code >= 500:
		log_error_snapshot(e)

	if return_as_message:
		response = get_response("message", http_status_code=http_status_code)

	if frappe.conf.get("developer_mode") and not respond_as_json:
		# don't fail silently for non-json response errors
		print(frappe.get_traceback())

	return response


def sync_database(rollback: bool) -> bool:
	# if HTTP method would change server state, commit if necessary
	if frappe.db and (frappe.local.flags.commit or frappe.local.request.method in UNSAFE_HTTP_METHODS):
		frappe.db.commit()
		rollback = False
	elif frappe.db:
		frappe.db.rollback()
		rollback = False

	# update session
	if session := getattr(frappe.local, "session_obj", None):
		if session.update():
			rollback = False

	return rollback


# Always initialize sentry SDK if the DSN is sent
if sentry_dsn := os.getenv("FRAPPE_SENTRY_DSN"):
	import sentry_sdk
	from sentry_sdk.integrations.argv import ArgvIntegration
	from sentry_sdk.integrations.atexit import AtexitIntegration
	from sentry_sdk.integrations.dedupe import DedupeIntegration
	from sentry_sdk.integrations.excepthook import ExcepthookIntegration
	from sentry_sdk.integrations.modules import ModulesIntegration
	from sentry_sdk.integrations.wsgi import SentryWsgiMiddleware

	from frappe.utils.sentry import FrappeIntegration, before_send

	integrations = [
		AtexitIntegration(),
		ExcepthookIntegration(),
		DedupeIntegration(),
		ModulesIntegration(),
		ArgvIntegration(),
	]

	experiments = {}
	kwargs = {}

	if os.getenv("ENABLE_SENTRY_DB_MONITORING"):
		integrations.append(FrappeIntegration())
		experiments["record_sql_params"] = True

	if tracing_sample_rate := os.getenv("SENTRY_TRACING_SAMPLE_RATE"):
		kwargs["traces_sample_rate"] = float(tracing_sample_rate)
		application = SentryWsgiMiddleware(application)

	if profiling_sample_rate := os.getenv("SENTRY_PROFILING_SAMPLE_RATE"):
		kwargs["profiles_sample_rate"] = float(profiling_sample_rate)

	sentry_sdk.init(
		dsn=sentry_dsn,
		before_send=before_send,
		attach_stacktrace=True,
		release=frappe.__version__,
		auto_enabling_integrations=False,
		default_integrations=False,
		integrations=integrations,
		include_local_variables=False,
		_experiments=experiments,
		**kwargs,
	)


def serve(
	port=8000,
	profile=False,
	no_reload=False,
	no_threading=False,
	site=None,
	sites_path=".",
	proxy=False,
):
	global application, _site, _sites_path
	_site = site
	_sites_path = sites_path

	from werkzeug.serving import run_simple

	if profile or os.environ.get("USE_PROFILER"):
		application = ProfilerMiddleware(application, sort_by=("cumtime", "calls"))

	if not os.environ.get("NO_STATICS"):
		application = application_with_statics()

	if proxy or os.environ.get("USE_PROXY"):
		application = ProxyFix(application, x_for=1, x_proto=1, x_host=1, x_port=1, x_prefix=1)

	application.debug = True
	application.config = {"SERVER_NAME": "127.0.0.1:8000"}

	log = logging.getLogger("werkzeug")
	log.propagate = False

	in_test_env = os.environ.get("CI")
	if in_test_env:
		log.setLevel(logging.ERROR)

	run_simple(
		"0.0.0.0",
		int(port),
		application,
		exclude_patterns=["test_*"],
		use_reloader=False if in_test_env else not no_reload,
		use_debugger=not in_test_env,
		use_evalex=not in_test_env,
		threaded=not no_threading,
	)


def application_with_statics():
	global application, _sites_path

	application = SharedDataMiddleware(application, {"/assets": str(os.path.join(_sites_path, "assets"))})

	application = StaticDataMiddleware(application, {"/files": str(os.path.abspath(_sites_path))})

	return application


# Remove references to pattern that are pre-compiled and loaded to global scopes.
re.purge()

# Both Gunicorn and RQ use forking to spawn workers. In an ideal world, the fork should be sharing
# most of the memory if there are no writes made to data because of Copy on Write, however,
# python's GC is not CoW friendly and writes to data even if user-code doesn't. Specifically, the
# generational GC which stores and mutates every python object: `PyGC_Head`
#
# Calling gc.freeze() moves all the objects imported so far into permanant generation and hence
# doesn't mutate `PyGC_Head`
#
# Refer to issue for more info: https://github.com/frappe/frappe/issues/18927
if frappe._tune_gc:
	gc.collect()  # clean up any garbage created so far before freeze
	gc.freeze()
