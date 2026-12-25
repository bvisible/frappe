# Copyright (c) 2015, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE

import functools
import logging
import os

import orjson
from werkzeug.exceptions import HTTPException, NotFound
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.middleware.shared_data import SharedDataMiddleware
from werkzeug.wrappers import Request, Response  # nosemgrep: frappe-monkey-patching-not-allowed
from werkzeug.wsgi import ClosingIterator

import frappe
import frappe.api
import frappe.handler
import frappe.monitor
import frappe.rate_limiter
import frappe.recorder
import frappe.utils.response
from frappe import _
from frappe.auth import SAFE_HTTP_METHODS, UNSAFE_HTTP_METHODS, HTTPRequest, check_request_ip, validate_auth
from frappe.integrations.oauth2 import get_resource_url, handle_wellknown, is_oauth_metadata_enabled
from frappe.mcp import access as mcp_access
from frappe.middlewares import StaticDataMiddleware
from frappe.permissions import handle_does_not_exist_error
from frappe.utils import CallbackManager, cint, get_request_host, get_site_name
from frappe.utils.data import escape_html
from frappe.utils.error import log_error, log_error_snapshot
from frappe.website.page_renderers.error_page import ErrorPage
from frappe.website.serve import get_response

_site = None
_sites_path = os.environ.get("SITES_PATH", ".")


# If gc.freeze is done then importing modules before forking allows us to share the memory
from frappe._optimizations import preload_database_drivers, preload_modules

preload_modules()
preload_database_drivers()

# end: module pre-loading

# better werkzeug default
# this is necessary because frappe desk sends most requests as form data
# and some of them can exceed werkzeug's default limit of 500kb
Request.max_form_memory_size = None  # nosemgrep: frappe-monkey-patching-not-allowed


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
		init_request(request)

		validate_auth()

		if request.method == "OPTIONS":
			response = Response()

		elif frappe.form_dict.cmd:
			from frappe.deprecation_dumpster import deprecation_warning

			deprecation_warning(
				"unknown",
				"v17",
				f"{frappe.form_dict.cmd}: Sending `cmd` for RPC calls is deprecated, call REST API instead `/api/method/cmd`",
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

		elif request.path.startswith("/.well-known/") and request.method == "GET":
			response = handle_wellknown(request.path)

		elif request.method in ("GET", "HEAD", "POST"):
			response = get_response()

		else:
			raise NotFound

	except Exception as e:
		# //// Neoffice — upstream answers with `handle_exception(e)`: see answer_exception(). The rollback is guarded, as the
		# //// hooks below already are: on a connection that is gone it raised over the response.
		response = (
			e.get_response(request.environ) if isinstance(e, HTTPException) else answer_exception(e, request)
		)
		try:
			if db := getattr(frappe.local, "db", None):
				db.rollback(chain=True)
		except Exception:
			frappe.logger().error(f"Failed to roll back {request.method} {request.path}", exc_info=True)

	else:
		# //// Neoffice — the commit of a method that answered can be what finds the connection gone: the caller reads an
		# //// error and never the method's answer, since nothing of it was kept. Any other failure leaves the request as
		# //// upstream lets it (the connection is closed by after_response_wrapper).
		try:
			sync_database()
		except Exception as e:
			if not is_connection_lost():
				raise
			frappe.local.response.pop("message", None)
			response = answer_exception(e, request)

	finally:
		# Important note:
		# this function *must* always return a response, hence any exception thrown outside of
		# try..catch block like this finally block needs to be handled appropriately.

		try:
			run_after_request_hooks(request, response)
		except Exception:
			# We can not handle exceptions safely here.
			frappe.logger().error("Failed to run after request hook", exc_info=True)

	log_request(request, response)
	process_response(response)

	return response


# //// Neoffice — CR_SERVER_GONE_ERROR, CR_SERVER_LOST, CR_SERVER_LOST_EXTENDED: see is_connection_lost()
SERVER_IS_GONE = (2006, 2013, 2055)


def is_connection_lost() -> bool:
	"""Whether the connection of this request is gone (killed or timed out by the server, network cut)."""
	# //// Neoffice — added with answer_exception(). Frappe 15 has pymysql, which drops its socket when a query finds the
	# //// server gone: `open` says so. Frappe 16 talks through mysqlclient, whose `open` only says that nobody closed it:
	# //// the server is asked. A driver with neither (psycopg2 has `closed`) is left to upstream's behaviour.
	connection = getattr(frappe.db, "_conn", None) if frappe.db else None
	if connection is None:
		return False
	if not getattr(connection, "open", True):
		return True
	if not type(connection).__module__.startswith("MySQLdb"):
		return False
	try:
		connection.ping()
	except Exception as e:
		return bool(e.args) and e.args[0] in SERVER_IS_GONE
	return False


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
	frappe.db.connect()  # the connection it replaces is dead: mysqlclient frees it with its last reference
	return handle_exception(e)


def run_after_request_hooks(request, response):
	if not getattr(frappe.local, "initialised", False):
		return

	for after_request_task in frappe.get_hooks("after_request"):
		frappe.call(after_request_task, response=response, request=request)


def init_request(request):
	site = _site or request.headers.get("X-Frappe-Site-Name") or get_site_name(get_request_host(request))
	try:
		frappe.init(site, sites_path=_sites_path, force=True, is_request=True)
	finally:
		frappe.local.request = request
		request.after_response = CallbackManager()

	assert frappe.local.conf and frappe.local.conf.db_name, "config should be loaded"

	frappe.local.is_ajax = request.headers.get("X-Requested-With") == "XMLHttpRequest"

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
		# //// Neoffice — upstream: `.get("allow_reads_during_maintenance", True)`. Frappe 16 leaves a site in maintenance
		# //// open for reading unless told otherwise, where Frappe 15 closed it. Our maintenance is an update: the tables
		# //// change under the pages, nobody could save, and neither the maintenance page nor the notice of the desk came
		# //// up, since both wait for this 503. A site that wants the reads still says so in its site_config.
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


NO_CACHE_HEADERS = {"Cache-Control": "no-store,no-cache,must-revalidate,max-age=0"}


def process_response(response: Response):
	if not response:
		return

	# Default for all requests is no-cache unless explicitly opted-in by endpoint
	response.headers.setdefault("Cache-Control", NO_CACHE_HEADERS["Cache-Control"])

	# rate limiter headers
	if hasattr(frappe.local, "rate_limiter"):
		response.headers.update(frappe.local.rate_limiter.headers())

	if trace_id := frappe.monitor.get_trace_id():
		response.headers.update({"X-Frappe-Request-Id": trace_id})

	# CORS headers
	if hasattr(frappe.local, "conf"):
		set_cors_headers(response)

	if response.status_code in (401, 403) and is_oauth_metadata_enabled("resource"):
		set_authenticate_headers(response)

	# Update custom headers added during request processing
	response.headers.update(frappe.local.response_headers)

	# Set cookies, only if response is non-cacheable to avoid proxy cache invalidation
	public_cache = any("public" in h for h in response.headers.getlist("Cache-Control"))
	if hasattr(frappe.local, "cookie_manager") and not public_cache:
		frappe.local.cookie_manager.flush_cookies(response=response)

	if frappe._dev_server:
		response.headers.update(NO_CACHE_HEADERS)


def set_cors_headers(response):
	allowed_origins = frappe.conf.allow_cors
	if hasattr(frappe.local, "allow_cors"):
		allowed_origins = frappe.local.allow_cors

	if not (
		allowed_origins and (request := frappe.local.request) and (origin := request.headers.get("Origin"))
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

	response.headers.update(cors_headers)


def set_authenticate_headers(response: Response):
	metadata_url = f"{get_resource_url()}/.well-known/oauth-protected-resource"
	scope = ""
	if frappe.request.path == mcp_access.MCP_ENDPOINT and mcp_access.additional_roles():
		metadata_url += mcp_access.MCP_ENDPOINT
		scope = f', scope="{mcp_access.MCP_SCOPE}"'
	response.headers["WWW-Authenticate"] = f'Bearer resource_metadata="{metadata_url}"{scope}'


# //// Neoffice — `streaming`: see init_request (the hook `streaming_request_paths`)
def make_form_dict(request: Request, streaming: bool = False):
	# //// Neoffice — a streaming body is the app's to read: only the query string is parsed here (see init_request)
	request_data = "" if streaming else request.get_data(as_text=True)
	if request_data and request.is_json:
		try:
			args = orjson.loads(request_data)
		except orjson.JSONDecodeError:
			frappe.throw(_("Invalid request body"), frappe.DataError)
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
	accept_header = frappe.get_request_header("Accept") or ""
	respond_as_json = (
		frappe.get_request_header("Accept") and (frappe.local.is_ajax or "application/json" in accept_header)
	) or (frappe.local.request.path.startswith("/api/") and not accept_header.startswith("text"))

	if not frappe.session.user:
		# If session creation fails then user won't be unset. This causes a lot of code that
		# assumes presence of this to fail. Session creation fails => guest or expired login
		# usually.
		frappe.session.user = "Guest"

	if getattr(frappe.local, "mcp_request", None):
		from frappe.mcp.transport import error_response

		response = error_response(e)

	elif respond_as_json:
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
		response = ErrorPage(
			http_status_code=http_status_code,
			title=_("Session Expired"),
			message=_("Your session has expired, please login again to continue."),
		).render()

	elif http_status_code == 403:
		response = ErrorPage(
			http_status_code=http_status_code,
			title=_("Not Permitted"),
			message=_("You do not have enough permissions to complete the action"),
		).render()

	elif http_status_code == 404:
		response = ErrorPage(
			http_status_code=http_status_code,
			title=_("Not Found"),
			message=_("The resource you are looking for is not available"),
		).render()

	elif http_status_code == 429:
		# //// Neoffice — `respond()` alone answers None unless the site-wide limiter refused the request, and a request
		# //// without a response is « Internal Server Error »: every other 429 gets a page (frappe/rate_limiter.py)
		response = frappe.rate_limiter.respond() or frappe.rate_limiter.too_many_requests_page()

	else:
		response = ErrorPage(
			http_status_code=http_status_code, title=_("Server Error"), message=_("Uncaught Exception")
		).render()

	if e.__class__ == frappe.AuthenticationError:
		if hasattr(frappe.local, "login_manager"):
			frappe.local.login_manager.clear_cookies()

	if http_status_code >= 500 or frappe.conf.developer_mode:
		log_error_snapshot(e)

	if frappe.conf.get("developer_mode") and not respond_as_json:
		# don't fail silently for non-json response errors
		print(frappe.get_traceback())

	return response


def sync_database():
	db = getattr(frappe.local, "db", None)
	if not db:
		# db isn't initialized, can't commit or rollback
		return

	# if HTTP method would change server state, commit if necessary
	if frappe.local.request.method in UNSAFE_HTTP_METHODS or frappe.local.flags.commit:
		db.commit(chain=True)
	else:
		db.rollback(chain=True)

	# update session
	if session := getattr(frappe.local, "session_obj", None):
		frappe.request.after_response.add(session.update)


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
		from werkzeug.middleware.profiler import ProfilerMiddleware

		application = ProfilerMiddleware(application, sort_by=("cumtime", "calls"), restrictions=(200,))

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


# //// Neoffice — upstream loads its own modules before gunicorn forks (`preload_modules`, above), so that the workers share them.
# //// The code of our applications was left out: each worker loaded it again for itself, 225 MB once it had served the screens of
# //// a day (measured on Frappe 16, 23.12.2026), and the first click in each worker paid for it. The theme loads what the hooks of
# //// the applications name; it does so only for a gunicorn of two workers or more, and never raises. At the end of this module,
# //// because some of ours import `frappe.app`.
try:
	from neoffice_theme.web_preload import load_before_the_workers
except ImportError:
	pass
else:
	load_before_the_workers()
