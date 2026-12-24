# //// Neoffice — added file (no upstream equivalent): the sites one process serves share the controller classes, not what
# //// their databases say of the doctypes (frappe/model/document.py, _ComputedTable; frappe/config.py, _stamp_served).
from unittest.mock import patch

import frappe
from frappe import _dict, config
from frappe.model import document
from frappe.model.base_document import BaseDocument
from frappe.tests import UnitTestCase


def table(fieldname, is_virtual=1):
	return _dict(fieldname=fieldname, is_virtual=is_virtual, options=None)


class TestTwoSitesOfAProcessShareAController(UnitTestCase):
	def controller(self):
		"""A controller with a computed table, as `User.active_sessions`: each read makes its rows."""

		class Person(BaseDocument):
			reads = 0

			def __init__(self):
				pass

			def set(self, fieldname, value):
				self.__dict__[fieldname] = [("a document", row) for row in value]

			@property
			def sessions(self):
				type(self).reads += 1
				return [1, 2]

		return Person

	def ask(self, class_, *tables):
		"""The controller asked for by a site whose database has these tables in the doctype."""
		meta = _dict(get_table_fields=lambda include_computed=False: list(tables))
		with patch.object(frappe, "get_meta", return_value=meta):
			return document._update_computed_ct_props(class_, "Person")

	def test_a_site_whose_schema_lacks_the_table_does_not_answer_for_the_next_one(self):
		class_ = self.controller()
		self.ask(class_)  # closed, its database still the one of the previous version
		self.ask(class_, table("sessions"))
		self.assertEqual(class_().sessions, [("a document", 1), ("a document", 2)])

	def test_a_table_is_wrapped_once_whatever_the_number_of_sites(self):
		class_ = self.controller()
		for _ in range(3):
			self.ask(class_, table("sessions"), table("roles", is_virtual=0))
		self.assertEqual(class_().sessions, [("a document", 1), ("a document", 2)])
		self.assertEqual(class_.reads, 1)
		self.assertFalse(hasattr(class_, "roles"))

	def test_a_controller_that_extends_another_wraps_the_table_it_writes_itself(self):
		parent = self.controller()
		self.ask(parent, table("sessions"))

		class Same(parent):
			pass

		class Own(parent):
			@property
			def sessions(self):
				return [3]

		for class_ in (Same, Own):
			self.ask(class_, table("sessions"))
		self.assertEqual(Same().sessions, [("a document", 1), ("a document", 2)])
		self.assertEqual(Own().sessions, [("a document", 3)])

	def test_a_site_whose_configuration_was_written_asks_its_controllers_again(self):
		site = "a-site-that-climbed.local"
		learnt = {site: {"User": object}, "a-neighbour.local": {"User": object}}
		with (
			patch.object(frappe.local, "site", site),
			patch.object(frappe, "controllers", dict(learnt)),
			patch.object(frappe, "lazy_controllers", dict(learnt)),
			patch.dict(config._stamp_served, clear=True),
		):
			for stamp, kept in ((("closed",), True), (("closed",), True), (("open",), False)):
				config._forget_controllers_of_a_rewritten_site(stamp)
				self.assertEqual(site in frappe.controllers, kept)
				self.assertEqual(site in frappe.lazy_controllers, kept)
			self.assertIn("a-neighbour.local", frappe.controllers)
