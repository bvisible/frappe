# //// Neoffice — added file (no upstream equivalent): the lines of a document, listed themselves, follow the levels of their
# //// document in every part of a question, as on Frappe 15.
"""A field of a level a person does not read is not found by a question on the lines themselves.

Frappe 16 checks the field of a filter, an order, a group and a function with the permissions of the doctype asked. A child table
has none of its own: the check read « no permissions defined » and let every field through. Whoever reads a document, but not the
level of one field of its lines, got its highest value by MAX and found the others by asking « more than » enough times. Given
plainly, the field was already left out of the answer. Frappe 15 refuses all of it.

Upstream's develop checks such a field with the permissions of the parent (frappe/frappe#46659); its version-16 does not. It also
refuses every field of the lines to whoever may only select the document, where lists of our apps ask for them: here they keep
what they had, but a field of a higher level.
"""

import frappe
from frappe.core.doctype.doctype.test_doctype import new_doctype
from frappe.permissions import add_permission, update_permission_property
from frappe.tests import IntegrationTestCase

ROLE = "Neoffice Reader Of Lines"
READER = "essais+ci-reader-of-lines@neoemail.ch"
COST_LEVEL = 4

QUESTIONS = {
	"a function": lambda field: {"fields": [{"MAX": field, "as": "found"}]},
	"a filter": lambda field: {"fields": ["name"], "filters": {field: [">", 30]}},
	"one filter of several": lambda field: {"fields": ["name"], "or_filters": {field: [">", 30]}},
	"the order": lambda field: {"fields": ["name"], "order_by": f"{field} desc"},
	"the group": lambda field: {"fields": [{"COUNT": "name", "as": "found"}], "group_by": field},
}


class TestLinesFollowTheLevelsOfTheirDocument(IntegrationTestCase):
	def setUp(self):
		frappe.set_user("Administrator")
		self.lines = new_doctype(
			fields=[
				{"fieldname": "price", "fieldtype": "Int", "label": "Price"},
				{"fieldname": "cost", "fieldtype": "Int", "label": "Cost", "permlevel": COST_LEVEL},
			],
			istable=1,
		).insert()
		self.document = new_doctype(
			fields=[
				{"fieldname": "items", "fieldtype": "Table", "options": self.lines.name, "label": "Items"}
			]
		).insert()
		role = frappe.get_doc({"doctype": "Role", "role_name": ROLE}).insert(ignore_if_duplicate=True)
		if not frappe.db.exists("User", READER):
			frappe.get_doc(
				{"doctype": "User", "email": READER, "first_name": "Reader", "send_welcome_email": 0}
			).insert(ignore_permissions=True)
		frappe.get_doc("User", READER).add_roles(role.name)
		add_permission(self.document.name, role.name, 0, ptype="read")
		frappe.get_doc(
			{"doctype": self.document.name, "items": [{"price": 61, "cost": 40}, {"price": 50, "cost": 20}]}
		).insert()
		self.addCleanup(self.clean)

	def clean(self):
		frappe.set_user("Administrator")
		frappe.delete_doc("DocType", self.document.name, force=True)
		frappe.delete_doc("DocType", self.lines.name, force=True)
		frappe.delete_doc("User", READER, force=True)
		frappe.delete_doc("Role", ROLE, force=True)

	def ask(self, question, field):
		with self.set_user(READER):
			return frappe.get_list(
				self.lines.name, parent_doctype=self.document.name, **QUESTIONS[question](field)
			)

	def test_a_field_of_a_level_not_read_is_refused_in_every_part_of_a_question(self):
		for question in QUESTIONS:
			with self.subTest(question):
				self.assertRaises(frappe.PermissionError, self.ask, question, "cost")

	def test_it_is_refused_too_when_the_lines_are_joined_to_their_document(self):
		with self.set_user(READER):
			self.assertRaises(
				frappe.PermissionError,
				frappe.get_list,
				self.document.name,
				fields=["name", "items.price", {"MAX": f"`tab{self.lines.name}`.`cost`", "as": "found"}],
			)

	def test_what_the_person_reads_is_asked_as_before(self):
		for question in QUESTIONS:
			with self.subTest(question):
				self.assertTrue(self.ask(question, "price"))
		self.assertEqual(self.ask("a function", "price")[0].found, 61)

	def test_whoever_reads_the_level_asks_for_it(self):
		add_permission(self.document.name, ROLE, COST_LEVEL, ptype="read")
		self.assertEqual(self.ask("a function", "cost")[0].found, 40)
		self.assertEqual(len(self.ask("a filter", "cost")), 1)

	def test_whoever_only_selects_the_document_keeps_what_they_had_but_the_level(self):
		update_permission_property(self.document.name, ROLE, 0, "select", 1, validate=False)
		update_permission_property(self.document.name, ROLE, 0, "read", 0, validate=False)
		self.assertEqual(len(self.ask("a filter", "price")), 2)
		self.assertRaises(frappe.PermissionError, self.ask, "a filter", "cost")
