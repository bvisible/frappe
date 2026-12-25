# //// Neoffice — added file (no upstream equivalent): a request whose database connection dies is answered as any other
# //// error, and says in the logs which request it was and what failed first (neoffice-maintenance#3558).
"""A request whose database connection dies leaves a trace, and an answer.

A method met an error, its `except` rolled back, and the rollback found the connection gone. `application()` then asked
that connection what to answer: `handle_exception()` raised in its turn, then the `frappe.db.rollback()` of the `finally:`
did. The visitor read a bare « Internal Server Error », the Error Log had nothing, and the server's log ended on
`InterfaceError: (0, '')` without the request nor the first error.
"""

import json
import os
import socket
import unittest
from unittest.mock import patch

import frappe
from frappe.tests.test_api import make_request
from frappe.tests.utils import FrappeTestCase
from frappe.utils import get_test_client

PING = "/api/method/ping"


def cut_the_connection():
	"""What the server does when it kills a session: the socket is dead, the driver learns it at the next query."""
	frappe.db.sql("select 1")  # the connection opens at the first query
	# //// Neoffice — Frappe 16 only: mysqlclient gives the number of its socket, where pymysql holds the socket itself
	connection = frappe.db._conn
	number = connection._sock.fileno() if hasattr(connection, "_sock") else connection.fileno()
	with socket.socket(fileno=os.dup(number)) as same_socket:
		same_socket.shutdown(socket.SHUT_RDWR)


def fail_then_find_the_connection_gone(*args, **kwargs):
	"""A method as the apps write them: it rolls back what it did, then lets its error go."""
	cut_the_connection()
	try:
		raise ValueError("the first error, the one to find in the logs")
	except Exception:
		frappe.db.rollback()
		raise


def answer_then_lose_the_connection(*args, **kwargs):
	"""The method did its work and answered; the commit that follows finds the connection gone."""
	from frappe.utils.response import build_response

	frappe.response["message"] = "it is written"
	response = build_response("json")
	cut_the_connection()
	return response


def fail_on_a_live_connection(*args, **kwargs):
	raise ValueError("an error on a live connection")


class TestALostConnectionLeavesATrace(FrappeTestCase):
	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		if frappe.conf.db_type not in (None, "mariadb"):
			raise unittest.SkipTest("the connection is cut as the drivers of MariaDB hold it")

	def post(self, handler):
		"""POST PING in a thread of its own (as a worker would), its method replaced by `handler`.

		Returns (the response or what the request raised, the lines of the server's log, the records for the Error Log)."""
		client = get_test_client(use_cookies=False)
		snapshots = []

		def send():
			try:
				return client.post(PING, headers={"Accept": "application/json"}, buffered=True)
			except BaseException as error:
				return error

		def keep(document, *args, **kwargs):
			snapshots.append(document)

		with (
			patch("frappe.api.handle", handler),
			patch("frappe.core.doctype.error_log.error_log.ErrorLog.deferred_insert", keep, create=True),
			self.assertLogs(frappe.logger(), "ERROR") as logs,
		):
			# assertLogs refuses a silent log: the one thing this test must be able to see
			frappe.logger().error("before the request")
			answer = make_request(target=send, args=(), kwargs={}, site=frappe.local.site)
		return answer, logs.output[1:], snapshots

	def assertAnsweredAsAnError(self, answer):
		self.assertNotIsInstance(answer, BaseException, f"the request raised {answer!r}")
		self.assertEqual(answer.status_code, 500)
		body = json.loads(answer.get_data(as_text=True))
		self.assertTrue(body.get("exc_type"), "the visitor reads Frappe's own error, not a bare page")
		self.assertNotIn("message", body)

	def test_the_first_error_and_the_request_are_in_the_log(self):
		answer, lines, snapshots = self.post(fail_then_find_the_connection_gone)
		self.assertAnsweredAsAnError(answer)
		named = [line for line in lines if f"POST {PING}" in line]
		self.assertEqual(len(named), 1, lines)
		self.assertIn("ValueError: the first error, the one to find in the logs", named[0])
		# Frappe writes the last exception of a chain in the Error Log, with its variables: the server's log has the first
		self.assertEqual(len(snapshots), 1, "one entry in the Error Log")

	def test_a_method_whose_commit_finds_the_connection_gone_answers_an_error(self):
		answer, lines, snapshots = self.post(answer_then_lose_the_connection)
		self.assertAnsweredAsAnError(answer)
		self.assertTrue([line for line in lines if f"POST {PING}" in line], lines)
		self.assertEqual(len(snapshots), 1)

	def test_an_error_on_a_live_connection_does_not_speak_of_a_lost_one(self):
		answer, lines, snapshots = self.post(fail_on_a_live_connection)
		self.assertAnsweredAsAnError(answer)
		self.assertFalse([line for line in lines if "connection was lost" in line], lines)
		self.assertEqual(len(snapshots), 1)
