# //// Neoffice — added file (no upstream equivalent): the right of a Contact or an Address reads the doctypes a user
# //// may read only when a Link to Customer, Supplier, Company or Sales Partner is there (address_and_contact.py).
"""The right of a Contact or an Address gives upstream's answer, and reads the doctypes a user may read only when it needs
them.

`get_permitted_and_not_permitted_links` keeps the Link fields to four doctypes. Upstream read every doctype the user may
read (every DocPerm and Custom DocPerm, no cache) before it looked for such a field; Contact and Address have none, so the
list was thrown away at every right of a Contact or an Address. The first test counts that read and is red on upstream's
code.

Without such a field both codes answer True and "" by construction. So the second test gives Contact two Link fields,
to Customer and to Supplier, and compares each answer with upstream's function, kept word for word below: the links, the
right of a Contact (empty, filled with a Customer, with a Supplier, with both) and the conditions of a list, for a reader
refused both doctypes, a reader of Customer alone and a reader of both, which are the three branches of
`get_permission_query_conditions`. A code that gives wrong links turns it red. Where ERPNext is missing (frappe's own CI),
the test makes a Customer and a Supplier of its own, with their readers, and removes them.

Those answers are the session's user's own. The last class asks about somebody else: upstream answered with the rights of
the session's user, whoever was asked about. It needs no database.
"""

import unittest
from unittest.mock import patch

import frappe
import frappe.permissions
from frappe.contacts import address_and_contact as aac
from frappe.custom.doctype.custom_field.custom_field import create_custom_field
from frappe.tests.roles import as_role
from frappe.tests.utils import FrappeTestCase

FOUR = ("Customer", "Supplier", "Company", "Sales Partner")
CUSTOMER, SUPPLIER = "Customer", "Supplier"
FIELDS = {CUSTOMER: "neo_test_aac_customer", SUPPLIER: "neo_test_aac_supplier"}
# Where ERPNext is installed: its personas (frappe/tests/roles.py), who read Customer alone, and both.
PERSONAS = ("sales_user", "head_accountant")
# Where it is not: accounts and roles the test makes, and removes.
ROLE_ONE, ROLE_BOTH = "Neo Test AAC Reads Customer", "Neo Test AAC Reads Both"
USER_ONE, USER_BOTH = "neo-test-aac-one@yopmail.com", "neo-test-aac-both@yopmail.com"


def upstream_links(doctype, user=None):
	"""Upstream's get_permitted_and_not_permitted_links, word for word: the reference of the same answer. It has no `user`
	and reads the session's, who is the one asked about in every comparison here."""
	permitted_links = []
	not_permitted_links = []

	meta = frappe.get_meta(doctype)
	allowed_doctypes = frappe.permissions.get_doctypes_with_read()

	for df in meta.get_link_fields():
		if df.options not in FOUR:
			continue

		if df.options in allowed_doctypes:
			permitted_links.append(df)
		else:
			not_permitted_links.append(df)

	return {"permitted_links": permitted_links, "not_permitted_links": not_permitted_links}


def fieldnames(links):
	return {key: sorted(df.fieldname for df in fields) for key, fields in links.items()}


def counted(doctype):
	"""The links of the doctype, and how many times the doctypes the user may read were listed to give them."""
	real = frappe.permissions.get_doctypes_with_read
	with patch.object(frappe.permissions, "get_doctypes_with_read", side_effect=real) as listed:
		links = aac.get_permitted_and_not_permitted_links(doctype)
	return links, listed.call_count


def upstream(read):
	"""`read` with upstream's links in place of today's."""
	with patch.object(aac, "get_permitted_and_not_permitted_links", upstream_links):
		return read()


def branch(conditions):
	"""Which branch of get_permission_query_conditions gave these conditions."""
	if not conditions:
		return "every link permitted"
	return "some links permitted" if "!=''" in conditions else "no link permitted"


class TestTheRightOfAContact(FrappeTestCase):
	def test_the_doctypes_a_user_reads_are_listed_only_when_a_link_needs_them(self):
		for doctype in ("Contact", "Address"):
			needed = [df for df in frappe.get_meta(doctype).get_link_fields() if df.options in FOUR]
			links, listed = counted(doctype)
			self.assertEqual(listed, 1 if needed else 0, doctype)
			if not needed:
				self.assertEqual(links, {"permitted_links": [], "not_permitted_links": []})

	def test_with_links_every_reader_and_every_contact_get_upstreams_answer(self):
		readers, parties = self.set_the_scenery()
		contacts = {
			"empty": {},
			"a customer": {FIELDS[CUSTOMER]: parties[CUSTOMER]},
			"a supplier": {FIELDS[SUPPLIER]: parties[SUPPLIER]},
			"both": {FIELDS[CUSTOMER]: parties[CUSTOMER], FIELDS[SUPPLIER]: parties[SUPPLIER]},
		}
		branches, verdicts, listings, different = set(), set(), set(), []
		for reader in readers:
			with as_role(reader) as user:
				links, listed = counted("Contact")
				listings.add(listed)
				if fieldnames(links) != fieldnames(upstream_links("Contact")):
					different.append((reader, "links"))

				conditions = aac.get_permission_query_conditions("Contact")
				if conditions != upstream(lambda: aac.get_permission_query_conditions("Contact")):
					different.append((reader, "conditions of a list"))
				branches.add(branch(upstream(lambda: aac.get_permission_query_conditions("Contact"))))

				for case, values in contacts.items():
					contact = frappe.get_doc({"doctype": "Contact", "first_name": "Neo Test", **values})
					now = aac.has_permission(contact, "read", user)
					then = upstream(lambda c=contact, u=user: aac.has_permission(c, "read", u))
					if now != then:
						different.append((reader, f"right of a Contact: {case}"))
					verdicts.add(then)
		# Every answer is upstream's: each one that is not is named.
		self.assertEqual(different, [])
		self.assertEqual(listings, {1})  # with a Link, the list is read, once a call
		# The case tells something only if upstream took each branch and refused some reader a Contact.
		self.assertEqual(branches, {"every link permitted", "some links permitted", "no link permitted"})
		self.assertEqual(verdicts, {True, False})

	def set_the_scenery(self):
		"""Two Link fields on Contact, the parties they name and the readers, by Administrator. Adding a table or a
		column commits (DDL): the cleanup is registered before, and removes what it finds."""
		self.addCleanup(self.remove_the_scenery)
		if all(frappe.db.exists("DocType", party) for party in (CUSTOMER, SUPPLIER)):
			readers = ("Guest", *PERSONAS)
			parties = {party: frappe.db.get_value(party, {}, "name") for party in (CUSTOMER, SUPPLIER)}
			if not all(parties.values()):
				self.fail("a Customer and a Supplier are needed on this site: the case tells nothing")
		else:
			self.made = True
			for role in (ROLE_ONE, ROLE_BOTH):
				frappe.get_doc({"doctype": "Role", "role_name": role, "desk_access": 1}).insert()
			parties = {
				CUSTOMER: self.make_party(CUSTOMER, (ROLE_ONE, ROLE_BOTH)),
				SUPPLIER: self.make_party(SUPPLIER, (ROLE_BOTH,)),
			}
			for email, role in ((USER_ONE, ROLE_ONE), (USER_BOTH, ROLE_BOTH)):
				frappe.get_doc(
					{
						"doctype": "User",
						"email": email,
						"first_name": "Neo Test",
						"send_welcome_email": 0,
						"roles": [{"role": role}],
					}
				).insert()
			readers = ("Guest", USER_ONE, USER_BOTH)
		for party, fieldname in FIELDS.items():
			create_custom_field(
				"Contact", {"fieldname": fieldname, "label": fieldname, "fieldtype": "Link", "options": party}
			)
		frappe.clear_cache(doctype="Contact")
		return readers, parties

	def make_party(self, name, roles):
		"""A doctype under the name of one of the four, read by `roles`, and one record of it."""
		frappe.get_doc(
			{
				"doctype": "DocType",
				"name": name,
				"module": "Custom",
				"custom": 1,
				"fields": [{"fieldname": "party_name", "label": "Party Name", "fieldtype": "Data"}],
				"permissions": [{"role": role, "read": 1} for role in roles],
			}
		).insert()
		return (
			frappe.get_doc({"doctype": name, "party_name": "Neo Test"}).insert(ignore_permissions=True).name
		)

	def remove_the_scenery(self):
		frappe.set_user("Administrator")
		for fieldname in FIELDS.values():
			name = frappe.db.get_value("Custom Field", {"dt": "Contact", "fieldname": fieldname})
			if name:
				frappe.delete_doc("Custom Field", name, ignore_permissions=True, force=True)
			if frappe.db.has_column("Contact", fieldname):
				frappe.db.sql_ddl(f"ALTER TABLE `tabContact` DROP COLUMN `{fieldname}`")
		if getattr(self, "made", False):
			for email in (USER_ONE, USER_BOTH):
				if frappe.db.exists("User", email):
					frappe.delete_doc("User", email, ignore_permissions=True, force=True)
			for party in (CUSTOMER, SUPPLIER):
				if frappe.db.get_value("DocType", party, "custom"):
					frappe.delete_doc("DocType", party, ignore_permissions=True, force=True)
					frappe.db.sql_ddl(f"DROP TABLE IF EXISTS `tab{party}`")
			for role in (ROLE_ONE, ROLE_BOTH):
				if frappe.db.exists("Role", role):
					frappe.delete_doc("Role", role, ignore_permissions=True, force=True)
		frappe.db.commit()  # nosemgrep: tables and columns were committed by their DDL; their removal must be too
		frappe.clear_cache()


class TestTheRightIsTheOneOfTheUserAskedAbout(unittest.TestCase):
	"""A Contact with one Link to a Customer. `reader` reads that Customer, `stranger` reads none; each is asked about under
	the session of the other."""

	def under(self, session_user):
		link = frappe._dict(fieldname="customer", options=CUSTOMER)
		meta = frappe._dict(get_link_fields=lambda: [link])

		def readable(user=None):
			return {"reader": [CUSTOMER], "stranger": []}[user or session_user]

		def may_read(doctype, ptype="read", doc=None, user=None):
			return doctype in readable(user)

		for target, name, stand_in in (
			(frappe, "get_meta", lambda doctype: meta),
			(frappe, "has_permission", may_read),
			(frappe.permissions, "get_doctypes_with_read", readable),
		):
			patcher = patch.object(target, name, stand_in)
			patcher.start()
			self.addCleanup(patcher.stop)

	def test_a_contact_is_judged_by_the_rights_of_the_user_asked_about(self):
		contact = frappe._dict(doctype="Contact", customer="CUST-1")
		self.under("reader")
		self.assertFalse(aac.has_permission(contact, "read", "stranger"))
		self.assertTrue(aac.has_permission(contact, "read", "reader"))

	def test_nor_is_a_right_lost_to_a_session_that_has_less(self):
		contact = frappe._dict(doctype="Contact", customer="CUST-1")
		self.under("stranger")
		self.assertTrue(aac.has_permission(contact, "read", "reader"))

	def test_a_list_is_filtered_for_the_user_asked_about(self):
		self.under("reader")
		for conditions in (
			aac.get_permission_query_conditions_for_contact,
			aac.get_permission_query_conditions_for_address,
		):
			self.assertEqual(conditions("reader"), "")
			self.assertIn("=''", conditions("stranger"))
