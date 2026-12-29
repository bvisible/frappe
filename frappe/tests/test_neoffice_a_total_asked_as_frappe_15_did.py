# //// Neoffice — added file (no upstream equivalent): the phones already installed ask « sum(grand_total) as total », which
# //// Frappe 16 refuses as text (neoffice-maintenance#4081). Goes with _totals_as_frappe_16_reads_them (frappe/client.py).
import json

import frappe
from frappe.client import _totals_as_frappe_16_reads_them, get_list
from frappe.core.doctype.doctype.test_doctype import new_doctype
from frappe.tests import IntegrationTestCase


class TestATotalAskedAsFrappe15Did(IntegrationTestCase):
	def setUp(self):
		self.role = f"Reads Totals {frappe.generate_hash(length=6)}"
		frappe.get_doc(doctype="Role", role_name=self.role, desk_access=1).insert()
		self.doctype = (
			new_doctype(
				fields=[
					{"fieldname": "amount", "fieldtype": "Int", "label": "Amount"},
					{"fieldname": "margin", "fieldtype": "Int", "label": "Margin", "permlevel": 1},
				],
				permissions=[{"role": self.role, "read": 1}],
			)
			.insert()
			.name
		)
		for amount in (5, 7, 30):
			frappe.get_doc(doctype=self.doctype, amount=amount, margin=1).insert()

	def ask(self, *fields, filters=None):
		return get_list(self.doctype, fields=json.dumps(fields), filters=filters, limit_page_length=0)

	def test_the_sum_the_phones_ask_is_the_sum(self):
		rows = self.ask("sum(amount) as total", filters=json.dumps([["amount", ">", 5]]))
		self.assertEqual([dict(row) for row in rows], [{"total": 37}])

	def test_the_other_functions_and_spellings(self):
		for field, value in (
			("count(name) as total", 3),
			("COUNT(name) as total", 3),
			("max(`amount`) as `total`", 30),
			("min( amount ) as total", 5),
			("avg(amount) as total", 14),
		):
			with self.subTest(field):
				self.assertEqual(self.ask(field)[0].total, value)

	def test_what_is_more_than_one_function_of_one_column_stays_refused(self):
		for field in ("sum(amount)", "sum(amount * 2) as total", "sum(amount) as total, name"):
			with self.subTest(field), self.assertRaises(frappe.ValidationError):
				self.ask(field)

	def test_anything_else_is_left_as_it_was_asked(self):
		fields = [
			"name",
			"sum(amount)",
			"sum((select 1 from tabUser)) as total",
			"sleep(5) as total",
			"count(*) as total",
			{"SUM": "amount", "as": "total"},
		]
		self.assertEqual(_totals_as_frappe_16_reads_them(fields), fields)
		self.assertEqual(_totals_as_frappe_16_reads_them("name"), "name")

	def test_a_column_the_person_may_not_read_is_not_summed(self):
		user = frappe.get_doc(
			doctype="User", email=f"{frappe.generate_hash(length=8)}@example.com", first_name="Reader"
		)
		user.flags.no_welcome_mail = True
		user.insert()
		user.add_roles(self.role)
		with self.set_user(user.name):
			self.assertEqual(self.ask("sum(amount) as total")[0].total, 42)
			try:
				rows = self.ask("sum(margin) as total", "sum(amount) as seen")
			except frappe.PermissionError:
				return
			self.assertNotIn("total", rows[0])
