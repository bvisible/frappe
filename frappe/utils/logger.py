# imports - standard imports
import json
import logging
import os
from copy import deepcopy
from datetime import UTC, datetime
from logging.handlers import RotatingFileHandler
from typing import Literal

# imports - module imports
import frappe
from frappe.utils import get_sites

default_log_level = logging.WARNING if frappe._dev_server else logging.ERROR
stream_logging = os.environ.get("FRAPPE_STREAM_LOGGING")
json_logging = os.environ.get("FRAPPE_LOG_FORMAT") == "json"
log_form_dict = os.environ.get("FRAPPE_LOG_FORM_DICT")

STANDARD_RECORD_KEYS = {*logging.LogRecord("", 0, "", 0, "", (), None).__dict__, "message", "asctime"}


class JSONFormatter(logging.Formatter):
	"""Format each record as a single JSON line."""

	def __init__(self, module):
		super().__init__()
		self.module = module

	def format(self, record) -> str:
		entry = {
			"timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
			"level": record.levelname,
			"logger": self.module,
			"message": record.getMessage(),
		}

		site = getattr(frappe.local, "site", None)
		# //// Neoffice — a site's log is opened to write a line, then closed (#3833).
		if site:
			entry["site"] = site

		if record.exc_info:
			entry["exception"] = self.formatException(record.exc_info)

		if record.stack_info:
			entry["stack"] = self.formatStack(record.stack_info)

		for key, value in record.__dict__.items():
			if key not in STANDARD_RECORD_KEYS:
				entry.setdefault(key, value)

		return json.dumps(entry, default=str)


# //// Neoffice — shared file handlers (#3833), see the block below.
def create_handler(module, site=None, max_size=100_000, file_count=20, stream_only=False, with_more_info=False):
	"""Create and return a Frappe-specific logging handler."""
	if json_logging:
		formatter = JSONFormatter(module)
	else:
		formatter = logging.Formatter(f"%(asctime)s %(levelname)s {module} %(message)s")
	sites_path = getattr(frappe.local, "sites_path", None) or "."

	# //// Neoffice ▼▼▼ — neoffice-maintenance#3833: every (module, site) logger opened its own RotatingFileHandler on
	# //// logs/<module>.log and another on <site>/logs/<module>.log, at once and for the life of the process. A worker
	# //// of a multi-site bench that served 150 sites held 326 descriptors after 9 minutes, past the limit of 1,024
	# //// (Errno 24: jobs failed before they were logged). A bench log now has ONE handler per process, shared by the
	# //// loggers of every site and opened at its first line; a site's log is opened to write a line and closed after
	# //// it. A logger built again (set_log_level empties frappe.loggers) gets the same handlers, not one more each.
	# //// The filter of `with_more_info` is put on the handler here (upstream adds it in get_logger), so a shared
	# //// handler gets it once.
	if stream_only:
		handler = logging.StreamHandler()
		handler.setFormatter(formatter)
		if with_more_info:
			handler.addFilter(SiteContextFilter())
		return [handler]

	# //// Neoffice — one handler per bench log (#3833), see above.
	logfile = f"{module}.log"
	log_filename = os.path.join(sites_path, "..", "logs", logfile)
	handlers = [_file_handler(log_filename, formatter, max_size, file_count, with_more_info, keep_open=True)]

	# //// Neoffice — the site's handler (#3833).
	if site:
		sitelog_filename = os.path.join(sites_path, site, "logs", logfile)
		# //// Neoffice — not kept open: see the block above (#3833).
		handlers.append(
			_file_handler(sitelog_filename, formatter, max_size, file_count, False, keep_open=False)
		)

	return handlers
	# //// Neoffice ▲▲▲


def get_logger(
	module=None,
	with_more_info=False,
	allow_site=True,
	filter=None,
	max_size=100_000,
	file_count=20,
	stream_only=stream_logging,
) -> "logging.Logger":
	"""Return Application Logger for your given module.

	Args:
	        module (str, optional): Name of your logger and consequently your log file. Defaults to None.
	        with_more_info (bool, optional): Will log the form dict using the SiteContextFilter. Defaults to False.
	                Set FRAPPE_LOG_FORMAT=json to emit JSON Lines; the form dict is then only logged if FRAPPE_LOG_FORM_DICT is set.
	        allow_site ((str, bool), optional): Pass site name to explicitly log under it's logs. If True and unspecified, guesses which site the logs would be saved under. Defaults to True.
	        filter (function, optional): Add a filter function for your logger. Defaults to None.
	        max_size (int, optional): Max file size of each log file in bytes. Defaults to 100_000.
	        file_count (int, optional): Max count of log files to be retained via Log Rotation. Defaults to 20.
	        stream_only (bool, optional): Whether to stream logs only to stderr (True) or use log files (False). Defaults to False.

	Return a Python logger object with Site and Bench level logging capabilities.
	"""

	if allow_site is True:
		site = getattr(frappe.local, "site", None)
	elif allow_site in get_sites():
		site = allow_site
	else:
		site = False

	logger_name = "{}-{}".format(module, site or "all")

	try:
		return frappe.loggers[logger_name]
	except KeyError:
		pass

	if not module:
		module = "frappe"
		with_more_info = True

	logger = logging.getLogger(logger_name)
	logger.setLevel(frappe.log_level or default_log_level)
	logger.propagate = False

	# //// Neoffice — with_more_info goes to create_handler, which shares the file handlers (#3833)
	handlers = create_handler(module, site, max_size, file_count, stream_only, with_more_info)
	for handler in handlers:
		logger.addHandler(handler)
# //// Neoffice — upstream adds the filter here; ours does in create_handler (#3833).

	if filter:
		logger.addFilter(filter)

	frappe.loggers[logger_name] = logger

	return logger


# //// Neoffice ▼▼▼ — added (neoffice-maintenance#3833), see create_handler.
_file_handlers: dict[tuple, logging.Handler] = {}


class _LineAtATimeFileHandler(RotatingFileHandler):
	"""A rotating file handler that opens its file to write a line and closes it after: a process that serves
	hundreds of sites keeps no descriptor per site. emit() runs under the handler's lock (Handler.handle)."""

	def emit(self, record):
		try:
			super().emit(record)
		finally:
			if self.stream:
				self.stream.close()
				self.stream = None


def _file_handler(filename, formatter, max_size, file_count, with_more_info, *, keep_open):
	"""The handler of `filename` for this process, made once: every logger that writes to the same file shares it.

	No lock (a lock held by another thread at a fork would block the child): two threads may both make one, the
	dictionary keeps the first, and the other, which never opened its file (delay), is closed."""
	key = (os.path.abspath(filename), max_size, file_count, with_more_info, keep_open, formatter._fmt)
	handler = _file_handlers.get(key)
	if handler is None:
		kind = RotatingFileHandler if keep_open else _LineAtATimeFileHandler
		made = kind(filename, maxBytes=max_size, backupCount=file_count, delay=True)
		made.setFormatter(formatter)
		if with_more_info:
			made.addFilter(SiteContextFilter())
		handler = _file_handlers.setdefault(key, made)
		if handler is not made:
			made.close()
	return handler


# //// Neoffice ▲▲▲


class SiteContextFilter(logging.Filter):
	"""This is a filter which injects request information (if available) into the log."""

	def filter(self, record) -> bool:
		if json_logging:
			if log_form_dict:
				record.form_dict = sanitized_dict(getattr(frappe.local, "form_dict", None))
			return True

		if "Form Dict" not in str(record.msg):
			site = getattr(frappe.local, "site", None)
			form_dict = sanitized_dict(getattr(frappe.local, "form_dict", None))
			record.msg = str(record.msg) + f"\nSite: {site}\nForm Dict: {form_dict}"
			return True


def set_log_level(level: Literal["ERROR", "WARNING", "WARN", "INFO", "DEBUG"]) -> None:
	"""Use this method to set log level to something other than the default DEBUG"""
	frappe.log_level = getattr(logging, (level or "").upper(), None) or default_log_level
	frappe.loggers = {}


def sanitized_dict(form_dict):
	if not isinstance(form_dict, dict):
		return form_dict

	sanitized_dict = deepcopy(form_dict)

	blocklist = [
		"password",
		"passwd",
		"secret",
		"token",
		"key",
		"pwd",
	]

	for k in sanitized_dict:
		for secret_kw in blocklist:
			if secret_kw in k:
				sanitized_dict[k] = "********"
	# //// Neoffice ▼▼▼ — a form save (frappe.desk.form.save.savedocs) sends the whole document as ONE JSON string
	# //// under `doc` (`docs` for some callers): the loop above read only the first level, so a failed save wrote the
	# //// document's Password fields in clear into frappe.log (« Form Dict: … », a mailbox password on the hub on
	# //// 11.11, neoffice-maintenance#2549). The JSON is decoded, its secret keys and its Password fields (child rows
	# //// included) masked, and encoded again. Drop this when upstream masks the nested document.
	for k in ("doc", "docs"):
		if isinstance(sanitized_dict.get(k), str):
			sanitized_dict[k] = _sanitized_json_document(sanitized_dict[k], blocklist)
	# //// Neoffice ▲▲▲
	return sanitized_dict


# //// Neoffice — added function, see sanitized_dict (neoffice-maintenance#2549).
def _sanitized_json_document(value, blocklist):
	"""`value`, a JSON document or list of documents, with its secret keys and its Password fields masked."""
	import json

	try:
		decoded = json.loads(value)
	except ValueError:
		return value
	if not isinstance(decoded, dict | list):
		return value

	def password_fields(doctype):
		try:
			return {df.fieldname for df in frappe.get_meta(doctype).fields if df.fieldtype == "Password"}
		except Exception:
			return set()  # no database at hand (a log written outside a request): the names still decide

	def mask(node):
		if isinstance(node, list):
			return [mask(item) for item in node]
		if not isinstance(node, dict):
			return node
		secret = password_fields(node["doctype"]) if isinstance(node.get("doctype"), str) else set()
		return {
			key: "********"
			if key in secret or any(word in key for word in blocklist)
			else mask(item)
			for key, item in node.items()
		}

	return json.dumps(mask(decoded))
