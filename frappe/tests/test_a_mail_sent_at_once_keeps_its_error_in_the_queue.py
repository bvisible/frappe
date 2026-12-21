# //// Neoffice — added file (no upstream equivalent). Our fork sends every mail right after the caller's commit
# //// (frappe.email.sendmail); when that send fails, the mail must stay in Email Queue for the flush and the caller's
# //// action must go on (maintenance #2488). 16: a caller's own now=True keeps upstream's after-commit send.
"""A mail that Neoffice sends at once keeps its send error in the queue; a caller that asked for now=True gets it.

On 2026-11-10 a fake hub answering 503 then 200 showed it on a test clone: the mail was not lost (the row stayed
"Not Sent" and the next flush sent it), but `frappe.sendmail` raised `ValidationError: NeoMail API HTTP 503` up to
the code that called it, so a save, a notification or a password reset failed during every restart of the hub.

Pure tests: the queue row, the site and the send are replaced, nothing touches a database.
"""

import unittest
from unittest import mock

import frappe
from frappe.email import _neoffice_send_after_commit  # //// Neoffice — 16 moved sendmail to frappe.email
from frappe.email.doctype.email_queue import email_queue
from frappe.email.doctype.email_queue.email_queue import QueueBuilder

HUB_DOWN = frappe.ValidationError("NeoMail API HTTP 503: Service Unavailable")


class FakeQueueRow:
	"""An Email Queue row whose send fails the way SendMailContext lets it fail: the row is updated, the error rises."""

	def __init__(self, error=None):
		self.error = error
		self.sends = 0

	def send(self):
		self.sends += 1
		if self.error:
			raise self.error


def process(row, **kwargs):
	"""QueueBuilder.process for one recipient, with the row it creates replaced by `row`."""
	with (
		mock.patch.object(QueueBuilder, "final_recipients", return_value=["buyer@example.com"]),
		mock.patch.object(QueueBuilder, "final_cc", return_value=[]),
		mock.patch.object(QueueBuilder, "final_bcc", return_value=[]),
		mock.patch.object(QueueBuilder, "as_dict", return_value={"sender": "shop@example.com"}),
		mock.patch.object(email_queue.EmailQueue, "new", return_value=row),
	):
		return QueueBuilder(recipients=["buyer@example.com"], sender="shop@example.com").process(**kwargs)


def sendmail(**kwargs):
	"""frappe.sendmail outside the test runner, with no site: how it asked QueueBuilder to process, and the sends it
	left for after the caller's commit (#2654)."""
	session = frappe._dict(user="Administrator")
	database = mock.MagicMock(get_value=mock.Mock(return_value=None))
	row = frappe._dict(name="the row", send=FakeQueueRow().send)
	with (
		mock.patch.object(frappe, "in_test", False),
		mock.patch.object(frappe, "db", database),
		mock.patch.object(frappe, "session", session),
		mock.patch("frappe.defaults.get_user_default", return_value=None),
		mock.patch("frappe.defaults.get_global_default", return_value=None),
		mock.patch.object(QueueBuilder, "process", autospec=True, return_value=row) as process_call,
	):
		frappe.sendmail(recipients=["buyer@example.com"], subject="Order", message="Thanks", **kwargs)
	return process_call.call_args.kwargs, [each.args[0] for each in database.after_commit.add.call_args_list]


def send_after_commit(row):
	"""The send frappe.sendmail leaves for after the commit, run against `row` (no site, no database)."""
	database = mock.MagicMock(exists=mock.Mock(return_value=True))
	with mock.patch.object(frappe, "db", database):
		_neoffice_send_after_commit(frappe._dict(name="the row"))
		(send,) = [each.args[0] for each in database.after_commit.add.call_args_list]
		with mock.patch.object(email_queue.EmailQueue, "find", return_value=row):
			send()


class TestAMailSentAtOnceKeepsItsErrorInTheQueue(unittest.TestCase):
	def test_a_queue_processed_with_send_now_raises_its_send_error(self):
		with self.assertRaises(frappe.ValidationError):
			process(FakeQueueRow(error=HUB_DOWN), send_now=True)

	# //// Neoffice — #2654: the immediate send that is ours waits for the caller's commit; it was made in the
	# //// caller's transaction, whose savepoints the send's commit erased. 16 asks the queue to send nothing itself.
	def test_sendmail_never_sends_inside_the_callers_transaction(self):
		for kwargs in ({}, {"now": True}, {"delayed": False}):
			self.assertEqual(sendmail(**kwargs)[0], {"send_now": False})

	def test_sendmail_leaves_one_send_for_after_the_commit(self):
		for kwargs in ({}, {"now": True}, {"delayed": False}):
			self.assertEqual(len(sendmail(**kwargs)[1]), 1)

	def test_a_failed_send_after_the_commit_stays_in_the_queue_and_the_caller_goes_on(self):
		row = FakeQueueRow(error=HUB_DOWN)

		send_after_commit(row)

		self.assertEqual(row.sends, 1)


if __name__ == "__main__":
	unittest.main()
