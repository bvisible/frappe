# //// Neoffice — added file (no upstream equivalent). A limited method opened as a page (a link in a mail, a file, a
# //// form posted by the browser) answered « Internal Server Error » past its limit: see `too_many_requests_page` in
# //// frappe/rate_limiter.py. Runs on version-15 and on version-16. Nothing is written to the database; every test
# //// counts for an address of its own, because the counters live in Redis and outlive a run.
import re
import uuid
from ipaddress import ip_address
from unittest.mock import patch

import frappe
import frappe.rate_limiter
from frappe.app import handle_exception
from frappe.tests.test_api import FrappeAPITestCase
from frappe.utils import cint, set_request
from frappe.www.login import get_login_with_email_link_ratelimit

LIMITED_LINK = "/api/method/frappe.www.login.login_via_key?key=not-a-key"
BROWSER = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"


class TestThePageOfARateLimit(FrappeAPITestCase):
	def setUp(self):
		super().setUp()
		# a real address of the range kept for examples (2001:db8::/32): frappe reads nothing else in the header
		self.address = str(ip_address((0x20010DB8 << 96) + (uuid.uuid4().int >> 32)))
		self.addCleanup(self.forget_the_counters)

	def forget_the_counters(self):
		for key in frappe.cache.get_keys("rl:"):
			if self.address in frappe.safe_decode(key):
				frappe.cache.delete(key)

	def open_the_link(self, accept=BROWSER):
		headers = {"Accept": accept, "Accept-Language": "en", "X-Forwarded-For": self.address}
		return self.get(LIMITED_LINK, headers=headers)

	def past_the_limit(self, **kwargs):
		limit = get_login_with_email_link_ratelimit()
		for _attempt in range(limit):
			response = self.open_the_link(**kwargs)
			self.assertEqual(response.status_code, 403, "a link nobody was sent is refused, not limited")
		return self.open_the_link(**kwargs)

	def answer_a_browser(self, error):
		"""What the application answers when a request of a browser raises `error`."""
		set_request(method="GET", path="/api/method/ping", headers={"Accept": BROWSER})
		self.addCleanup(delattr, frappe.local, "request")
		with patch.object(frappe.local, "is_ajax", False, create=True):
			return handle_exception(error)

	def test_a_link_opened_past_its_limit_answers_a_page_that_says_when_to_come_back(self):
		response = self.past_the_limit()

		self.assertIsNotNone(
			response, "the application had no answer: the browser reads Internal Server Error"
		)
		self.assertEqual(response.status_code, 429)
		self.assertEqual(response.mimetype, "text/html")
		page = response.get_data(as_text=True)
		self.assertIn("Too Many Requests", page)
		self.assertRegex(page, r"Please try again in (59|60) minutes\.")
		self.assertTrue(3500 < cint(response.headers.get("Retry-After")) <= 3600, response.headers)
		self.assertEqual(len(response.headers.getlist("Retry-After")), 1)
		self.assertNotIn("Traceback", page)

	def test_a_script_past_the_limit_still_reads_json(self):
		response = self.past_the_limit(accept="application/json")

		self.assertEqual(response.status_code, 429)
		self.assertEqual(response.json.get("exc_type"), "RateLimitExceededError")

	def test_the_site_wide_limiter_that_refused_nothing_does_not_swallow_the_page(self):
		"""With `rate_limit` in the site config `respond()` has a limiter, and answers nothing either when it is the
		method's own limit that was passed."""
		limiter = frappe.rate_limiter.RateLimiter(1000, 86400)
		self.addCleanup(frappe.cache.delete, limiter.key)
		frappe.local.rate_limiter = limiter
		self.addCleanup(delattr, frappe.local, "rate_limiter")

		response = self.answer_a_browser(frappe.RateLimitExceededError())

		self.assertIsNotNone(response)
		self.assertEqual(response.status_code, 429)

	def test_a_refusal_that_does_not_say_how_long_says_later(self):
		"""An app that raises TooManyRequestsError by itself gives no delay."""
		response = self.answer_a_browser(frappe.TooManyRequestsError())

		self.assertIsNotNone(response)
		self.assertEqual(response.status_code, 429)
		self.assertNotIn("Retry-After", response.headers)
		text = re.sub(r"\s+", " ", response.get_data(as_text=True))
		self.assertIn(frappe._("Too many requests. Please try again later."), text)

	def test_the_wait_is_rounded_up_and_said_in_the_readers_language(self):
		said = frappe.rate_limiter.wait_in_words
		for seconds, lang, words in (
			(1, "fr", "dans 1 minute"),
			(60, "fr", "dans 1 minute"),
			(61, "fr", "dans 2 minutes"),
			(3600, "fr", "dans 60 minutes"),
			(5401, "fr", "dans 91 minutes"),
			(7200, "fr", "dans 2 heures"),
			(82801, "fr", "dans 24 heures"),
			(172800, "de", "in 2 Tagen"),
			(2580, "it", "tra 43 minuti"),
			(2580, "de-CH", "in 43 Minuten"),
			(2580, "not-a-language", "in 43 minutes"),
		):
			with self.subTest(seconds=seconds, lang=lang), patch.object(frappe.local, "lang", lang):
				self.assertEqual(said(seconds), words)
