# //// Neoffice — added file (no upstream equivalent): get_doctypes_with_read reads every DocPerm and Custom DocPerm of the
# //// reader, and Number Card and Dashboard Chart ask it once per card and per chart (has_permission). A dashboard of eight
# //// cards and seven charts read some 6 000 rows fifteen times, 3 to 4 s of the 6 s an entry page of the desk took. It is
# //// read once per request and per reader, and frappe.clear_cache() forgets it with the rest of the request's cache.
from unittest.mock import patch

import frappe
from frappe import permissions
from frappe.permissions import add_permission, get_doctypes_with_read
from frappe.tests.utils import FrappeTestCase

ROLE = "Neoffice Read Once"
DOCTYPE = "Error Log"  # read by System Manager alone


class TestTheReadersDoctypesAreReadOnce(FrappeTestCase):
	def setUp(self):
		frappe.set_user("Administrator")
		if not frappe.db.exists("Role", ROLE):
			frappe.get_doc({"doctype": "Role", "role_name": ROLE, "desk_access": 1}).insert()
		self.reader = self.make_user("neoffice-read-once@example.com", [ROLE])
		self.other = self.make_user("neoffice-read-once-other@example.com", ["Blogger"])
		# the class rolls back only at its end: a right one test gives must not be there for the next
		self.addCleanup(self.take_the_right_back)
		self.forget()

	def take_the_right_back(self):
		frappe.set_user("Administrator")
		frappe.db.delete("Custom DocPerm", {"parent": DOCTYPE, "role": ROLE})
		frappe.clear_cache(doctype=DOCTYPE)

	def make_user(self, email, roles):
		if not frappe.db.exists("User", email):
			user = frappe.get_doc(
				{"doctype": "User", "email": email, "first_name": "Read", "send_welcome_email": 0}
			).insert(ignore_permissions=True)
			user.add_roles(*roles)
		return email

	def forget(self):
		if hasattr(frappe.local, "request_cache"):
			frappe.local.request_cache.clear()

	def counted(self):
		return patch.object(permissions, "get_valid_perms", wraps=permissions.get_valid_perms)

	def test_a_second_question_of_the_request_reads_nothing_more(self):
		with self.counted() as read:
			first = get_doctypes_with_read(self.reader)
			again = get_doctypes_with_read(self.reader)
		self.assertEqual(read.call_count, 1)
		self.assertEqual(sorted(first), sorted(again))

	def test_the_cards_of_a_dashboard_are_asked_with_one_reading(self):
		cards = [
			frappe._dict(doctype="Number Card", type="Document Type", document_type=DOCTYPE, name=str(i))
			for i in range(8)
		]
		from frappe.desk.doctype.number_card.number_card import has_permission

		with self.set_user(self.reader), self.counted() as read:
			answers = [has_permission(card, "read", self.reader) for card in cards]
		self.assertEqual(answers, [False] * 8)
		self.assertEqual(read.call_count, 1)

	def test_each_reader_has_their_own_answer(self):
		add_permission(DOCTYPE, ROLE, 0)
		with self.set_user(self.reader):
			self.assertIn(DOCTYPE, get_doctypes_with_read())
		with self.set_user(self.other):
			self.assertNotIn(DOCTYPE, get_doctypes_with_read())

	def test_a_right_given_during_the_request_is_seen(self):
		self.assertNotIn(DOCTYPE, get_doctypes_with_read(self.reader))
		add_permission(DOCTYPE, ROLE, 0)
		self.assertIn(DOCTYPE, get_doctypes_with_read(self.reader))

	def test_the_list_given_back_is_the_callers_to_change(self):
		first = get_doctypes_with_read(self.reader)
		first.append(DOCTYPE)
		self.assertNotIn(DOCTYPE, get_doctypes_with_read(self.reader))
