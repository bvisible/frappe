# Copyright (c) 2026, Neoffice and Contributors
# License: MIT. See LICENSE
# //// Neoffice — added file (no upstream equivalent)
"""Google's client library is loaded for an account linked to Google, never by the first contact or appointment of a process.

The hooks of Contact and Event live in modules that loaded it at their import: 1 to 5 seconds of the person's time, on a site
that has no Google account at all.
"""

import json
import os
import subprocess
import sys
from unittest.mock import Mock, patch

import frappe
from frappe.integrations.doctype.google_calendar import google_calendar
from frappe.integrations.doctype.google_contacts import google_contacts
from frappe.integrations.google_oauth import GoogleOAuth
from frappe.tests.utils import FrappeTestCase

HOOKS = (
	"frappe.integrations.google_oauth",
	"frappe.integrations.doctype.google_calendar.google_calendar",
	"frappe.integrations.doctype.google_contacts.google_contacts",
)


def refused(status):
	"""A call of Google's service that ends in this error."""
	from googleapiclient.errors import HttpError

	return HttpError(resp=Mock(status=status, reason="refused"), content=b"{}")


class TestGoogleLibraryWaitsForAnAccount(FrappeTestCase):
	def test_the_modules_of_the_hooks_load_nothing_of_google(self):
		"""In a process of its own: here the library may be loaded already."""
		code = (
			"import importlib, json, sys\n"
			f"for name in {HOOKS!r}: importlib.import_module(name)\n"
			"print(json.dumps([m for m in sys.modules if m.split('.')[0] in ('googleapiclient', 'apiclient') or m.startswith('google.oauth2')]))"
		)
		path = os.pathsep.join(p for p in sys.path if p)
		done = subprocess.run(
			[sys.executable, "-W", "ignore", "-c", code],
			capture_output=True,
			text=True,
			timeout=120,
			env={**os.environ, "PYTHONPATH": path},
		)
		self.assertEqual(done.returncode, 0, done.stderr[-500:])
		self.assertEqual(json.loads(done.stdout.strip().splitlines()[-1]), [])

	def test_a_linked_account_gets_the_service_of_its_contacts(self):
		settings = Mock(client_id="client", enable=1)
		settings.get_password.return_value = "secret"
		with (
			patch.object(frappe, "get_single", return_value=settings),
			patch("googleapiclient.discovery.build") as build,
		):
			GoogleOAuth("contacts").get_google_service_object("access", "refresh")
		asked = build.call_args.kwargs
		self.assertEqual((asked["serviceName"], asked["version"]), ("people", "v1"))
		self.assertEqual(
			(asked["credentials"].token, asked["credentials"].refresh_token), ("access", "refresh")
		)

	def test_a_contact_google_refuses_is_told(self):
		service = Mock()
		service.people().createContact().execute.side_effect = refused(403)
		doc = frappe._dict(
			name="C", google_contacts="G", sync_with_google_contacts=1, phone_nos=[], email_ids=[]
		)
		account = frappe._dict(name="G", push_to_google_contacts=1)
		with (
			patch.object(google_contacts, "get_google_contacts_object", return_value=(service, account)),
			patch.object(frappe.db, "exists", return_value="G"),
			patch.object(frappe, "msgprint") as told,
		):
			google_contacts.insert_contacts_to_google_contacts(doc)
		self.assertIn("403", told.call_args.args[0])

	def test_an_appointment_google_refuses_is_told(self):
		service = Mock()
		service.events().insert().execute.side_effect = refused(404)
		doc = frappe._dict(
			name="E",
			subject="Visit",
			google_calendar="G",
			sync_with_google_calendar=1,
			starts_on="2026-12-24 10:00:00",
			event_participants=[],
		)
		account = frappe._dict(name="G", push_to_google_calendar=1)
		with (
			patch.object(google_calendar, "get_google_calendar_object", return_value=(service, account)),
			patch.object(frappe.db, "exists", return_value="G"),
			self.assertRaisesRegex(frappe.ValidationError, "404"),
		):
			google_calendar.insert_event_in_google_calendar(doc)

	def test_an_appointment_without_an_account_asks_google_nothing(self):
		doc = frappe._dict(name="E", google_calendar=None, sync_with_google_calendar=0)
		with patch.object(google_calendar, "get_google_calendar_object") as asked:
			google_calendar.insert_event_in_google_calendar(doc)
			google_calendar.update_event_in_google_calendar(doc)
		asked.assert_not_called()
