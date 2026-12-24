# Copyright (c) 2020, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE

import time
from collections.abc import Callable

# //// Neoffice — for `wait_in_words` below
from datetime import timedelta
from functools import wraps

from werkzeug.wrappers import Response

import frappe
from frappe import _
from frappe.utils import cint


def apply():
	rate_limit = frappe.conf.rate_limit
	if rate_limit:
		frappe.local.rate_limiter = RateLimiter(rate_limit["limit"], rate_limit["window"])
		frappe.local.rate_limiter.apply()


def update():
	if hasattr(frappe.local, "rate_limiter"):
		frappe.local.rate_limiter.update()


def respond():
	if hasattr(frappe.local, "rate_limiter"):
		return frappe.local.rate_limiter.respond()


# //// Neoffice — added (`too_many_requests_page`, `seconds_to_wait`, `wait_in_words`). `respond()` above only speaks for
# //// the site-wide limiter (`rate_limit` in the site config). A method past the limit of its own `@rate_limit`, or an app
# //// that raises TooManyRequestsError, got None from it: `handle_exception` answered nothing and the browser read
# //// « Internal Server Error » (500, « 'NoneType' object is not callable ») where the person only had to wait. Upstream
# //// answers a page since develop edf814e4e1, « Please try again later. », and has not taken it to 15 nor 16; ours also
# //// says when. Same text on version-15 and version-16. When upstream's page reaches the branch we merge, keep ours in
# //// its place as long as theirs does not say when.
def too_many_requests_page() -> Response:
	"""The page a person reads past a limit: what happened, and when to come back."""
	from frappe.website.serve import get_response

	if wait := seconds_to_wait():
		message = _(
			"Too many requests were made in a short time, by you or by someone on the same network. Please try again {0}."
		).format(wait_in_words(wait))
	else:
		message = _("Too many requests. Please try again later.")

	frappe.respond_as_web_page(_("Too Many Requests"), message, http_status_code=429, indicator_color="red")
	response = get_response("message", http_status_code=429)
	if wait:
		response.headers["Retry-After"] = str(wait)
	return response


def seconds_to_wait() -> int:
	"""How long the limit that refused this request still lasts, 0 when who refused it did not say. Frappe 16 says it in the
	Retry-After of `frappe.local.response_headers`, which Frappe 15 does not have: there `rate_limit` leaves it beside."""
	headers = getattr(frappe.local, "response_headers", None) or {}
	return cint(headers.get("Retry-After")) or cint(getattr(frappe.local, "retry_after", 0))


def wait_in_words(seconds: int) -> str:
	"""« in 43 minutes » in the reader's language. Rounded up: a page that says 43 must not refuse again at 43."""
	from babel import UnknownLocaleError
	from babel.dates import format_timedelta

	# the unit babel says it in: hours from two hours on, days from two days on
	unit = next((unit for unit in (24 * 60 * 60, 60 * 60) if seconds >= 2 * unit), 60)
	delta = timedelta(seconds=-(-seconds // unit) * unit)
	words = {"granularity": "minute", "threshold": 2, "add_direction": True}
	try:
		return format_timedelta(delta, locale=(frappe.local.lang or "en").replace("-", "_"), **words)
	except (UnknownLocaleError, ValueError):
		return format_timedelta(delta, locale="en", **words)


class RateLimiter:
	__slots__ = (
		"counter",
		"duration",
		"end",
		"key",
		"limit",
		"rejected",
		"remaining",
		"reset",
		"spent",
		"start",
		"window",
		"window_number",
	)

	def __init__(self, limit, window):
		self.limit = int(limit * 1000000)
		self.window = window

		self.start = time.time()

		self.window_number, self.spent = divmod(int(self.start), self.window)
		self.key = frappe.cache.make_key(f"rate-limit-counter-{self.window_number}")
		self.counter = cint(frappe.cache.get(self.key))
		if not self.counter:
			# This is the first request in this window
			frappe.cache.incrby(self.key, 0)
			frappe.cache.expire(self.key, self.window)

		self.remaining = max(self.limit - self.counter, 0)
		self.reset = self.window - self.spent

		self.end = None
		self.duration = None
		self.rejected = False

	def apply(self):
		if self.counter > self.limit:
			self.rejected = True
			self.reject()

	def reject(self):
		raise frappe.TooManyRequestsError

	def update(self):
		self.record_request_end()
		frappe.cache.incrby(self.key, self.duration)

	def headers(self):
		self.record_request_end()
		headers = {
			"X-RateLimit-Reset": self.reset,
			"X-RateLimit-Limit": self.limit,
			"X-RateLimit-Remaining": round(self.remaining, -6),
		}
		if self.rejected:
			headers["Retry-After"] = self.reset

		return headers

	def record_request_end(self):
		if self.end is not None:
			return
		self.end = time.time()
		self.duration = int((self.end - self.start) * 1000000)

	def respond(self):
		if self.rejected:
			return Response(_("Too Many Requests"), status=429)


def rate_limit(
	key: str | None = None,
	limit: int | Callable = 5,
	seconds: int = 24 * 60 * 60,
	methods: str | list = "ALL",
	ip_based: bool = True,
	endpoint: str | None = None,
	user_based: bool = False,
):
	"""Decorator to rate limit an endpoint.

	This will limit Number of requests per endpoint to `limit` within `seconds`.
	Uses redis cache to track request counts.

	:param key: Key is used to identify the requests uniqueness (Optional)
	:param limit: Maximum number of requests to allow with in window time
	:type limit: Callable or Integer
	:param seconds: window time to allow requests
	:param methods: Limit the validation for these methods.
	        `ALL` is a wildcard that applies rate limit on all methods.
	:type methods: string or list or tuple
	:param ip_based: flag to allow ip based rate-limiting
	:param user_based: flag to allow authenticated user based rate-limiting
	:type ip_based: Boolean
	:param endpoint: name of the counter, required when the decorated callable has no stable
	        dotted path of its own, e.g. a `functools.partial`.

	Return: a decorator function that limit the number of requests per endpoint
	"""

	def ratelimit_decorator(fn):
		# `cmd` is only set by the v1 API, deriving the counter from the function keeps a single
		# counter per endpoint no matter which API version was used to reach it.
		counter = endpoint or f"{fn.__module__}.{fn.__qualname__}"

		@wraps(fn)
		def wrapper(*args, **kwargs):
			# Do not apply rate limits if method is not opted to check
			if not frappe.request or (
				methods != "ALL" and frappe.request.method and frappe.request.method.upper() not in methods
			):
				return fn(*args, **kwargs)

			_limit = limit() if callable(limit) else limit

			ip = frappe.local.request_ip if ip_based is True else None
			user_key = frappe.form_dict.get(key, "") if key else None

			if user_based:
				user = frappe.session.user
				if user and user != "Guest":
					identity = user
				elif ip:
					identity = ip
				else:
					identity = getattr(frappe.local, "request_ip", None) or "Guest"

				if key and user_key:
					identity = f"{identity}:{user_key}"

			else:
				identity = None
				if key and ip_based:
					identity = ":".join([ip, user_key])
				identity = identity or ip or user_key

			if not identity:
				frappe.throw(_("Either key, IP flag, or User flag is required."))

			cache_key = frappe.cache.make_key(f"rl:{counter}:{identity}")

			if not callable(seconds):
				cache_key += f":{seconds}".encode()

			frappe.cache.set(cache_key, 0, ex=seconds, nx=True)  # nosemgrep: frappe-cache-breaks-multitenancy
			value = frappe.cache.incrby(cache_key, 1)
			if value > _limit:
				frappe.local.response_headers["Retry-After"] = str(max(frappe.cache.ttl(cache_key), 1))
				frappe.throw(
					_("You hit the rate limit because of too many requests. Please try after sometime."),
					frappe.RateLimitExceededError,
				)

			return fn(*args, **kwargs)

		return wrapper

	return ratelimit_decorator
