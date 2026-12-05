# //// Neoffice — added file (no upstream equivalent)
"""A site nobody used for `dormant_days` falls asleep off Frappe Cloud only when its bench asks for it.

neoffice-maintenance#3855: upstream's `is_dormant()` answers only on Frappe Cloud, so on our servers every site ran
every scheduled job at each scheduler tick, used or not. A Go multi-site bench sets `neoffice_dormant_sites` in its
common_site_config; without the key nothing changes for any instance.
"""

from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import add_days, cint, get_datetime, now_datetime
from frappe.utils.frappecloud import on_frappecloud
from frappe.utils.scheduler import is_dormant, schedule_jobs_based_on_activity

FAR_FUTURE = get_datetime("2100-01-01 00:00:00")


class TestNeofficeASiteNobodyUsesFallsAsleepBehindAKey(FrappeTestCase):
	def setUp(self):
		self.assertFalse(on_frappecloud(), "this test is about a site that is not on Frappe Cloud")
		self.dormant_days = cint(frappe.get_system_settings("dormant_days"))
		self.assertGreater(self.dormant_days, 0, "dormant_days is 0 on this site: no site ever falls asleep")
		self.last_activity = frappe.db.get_value(
			"User", filters={}, fieldname="last_active", order_by="last_active desc"
		)
		if not self.last_activity:
			# A fresh site nobody signed in to: give it one activity (rolled back with the class).
			frappe.db.set_value("User", "Administrator", "last_active", now_datetime(), update_modified=False)
			self.last_activity = now_datetime()
		self.idle = add_days(self.last_activity, self.dormant_days + 1)
		self._forget()
		self.addCleanup(self._forget)

	def _forget(self):
		# Both answers stay one hour in Redis; each check below must be computed again.
		is_dormant.clear_cache()
		schedule_jobs_based_on_activity.clear_cache()

	def _conf(self, **values):
		values.setdefault("developer_mode", 0)
		return patch.dict(frappe.local.conf, values)

	def test_key_off_an_idle_site_off_frappe_cloud_stays_awake(self):
		with self._conf():
			frappe.local.conf.pop("neoffice_dormant_sites", None)
			self.assertFalse(is_dormant(check_time=self.idle))
			self.assertFalse(is_dormant(check_time=FAR_FUTURE))
			self.assertTrue(schedule_jobs_based_on_activity(check_time=FAR_FUTURE))
		self._forget()
		with self._conf(neoffice_dormant_sites=0):
			self.assertFalse(is_dormant(check_time=FAR_FUTURE))

	def test_key_on_a_site_idle_longer_than_dormant_days_falls_asleep(self):
		with self._conf(neoffice_dormant_sites=1):
			self.assertTrue(is_dormant(check_time=self.idle))
			self._forget()
			self.assertTrue(is_dormant(check_time=FAR_FUTURE))

	def test_key_on_a_site_used_within_dormant_days_stays_awake(self):
		with self._conf(neoffice_dormant_sites=1):
			self.assertFalse(is_dormant(check_time=self.last_activity))
			self._forget()
			self.assertFalse(is_dormant(check_time=add_days(self.last_activity, self.dormant_days - 1)))

	def test_key_on_developer_mode_keeps_a_site_awake(self):
		with self._conf(neoffice_dormant_sites=1, developer_mode=1):
			self.assertFalse(is_dormant(check_time=FAR_FUTURE))

	def test_on_frappe_cloud_an_idle_site_still_falls_asleep_without_the_key(self):
		with self._conf(), patch("frappe.utils.frappecloud.on_frappecloud", return_value=True):
			frappe.local.conf.pop("neoffice_dormant_sites", None)
			self.assertTrue(is_dormant(check_time=self.idle))
			self._forget()
			self.assertFalse(is_dormant(check_time=self.last_activity))
