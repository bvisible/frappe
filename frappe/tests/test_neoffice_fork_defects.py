# //// Neoffice — added file (no upstream equivalent). Defects of THIS fork, found by the ////
# //// marking campaign and listed in neoffice-maintenance#205. Each test fails on the code as it
# //// stood before its fix; together they are what stops the next upstream merge from quietly
# //// putting any of them back.
"""Three fork defects: a stuck message flag, a shadowed builtin, a dead broken copy."""

import unittest
# //// Neoffice — MagicMock and patch import for the queue/account regression tests below
# //// (715c3b5e99 "fix(email): the counter that disables a broken account survives a restart",
# //// 9401d48caa "fix(email): a deleted Communication no longer jams a queue entry for good").
from unittest.mock import MagicMock, patch

import frappe


class TestMuteMessagesIsRestored(unittest.TestCase):
	"""get_doc on a missing document muted frappe.msgprint for the REST of the request.

	frappe.msgprint returns early on frappe.flags.mute_messages (frappe/__init__.py), so the flag
	our fork set before throwing DoesNotExistError -- and never put back -- silenced every later
	message of that request: a stale link followed by a real warning showed the user nothing.
	"""

	def setUp(self):
		self.before = frappe.flags.mute_messages
		frappe.flags.mute_messages = False
		frappe.clear_messages()

	def tearDown(self):
		frappe.flags.mute_messages = self.before
		frappe.clear_messages()

	def test_a_missing_document_leaves_the_flag_as_it_found_it(self):
		with self.assertRaises(frappe.DoesNotExistError):
			frappe.get_doc("ToDo", "_NEOFFICE-does-not-exist")
		self.assertFalse(frappe.flags.mute_messages, "the flag stayed on after the throw")

	def test_a_later_message_still_reaches_the_user(self):
		"""What the flag actually costs: the assertion above could pass on a flag that is reset
		somewhere else, this one measures the consequence."""
		with self.assertRaises(frappe.DoesNotExistError):
			frappe.get_doc("ToDo", "_NEOFFICE-does-not-exist")
		frappe.msgprint("_NEOFFICE later message")
		self.assertTrue(
			any("_NEOFFICE later message" in str(m) for m in frappe.get_message_log()),
			"a message raised after a missing-document lookup was swallowed",
		)

	def read_messages(self):
		return [message.message for message in frappe.get_message_log()]

	def test_a_look_at_a_missing_document_leaves_the_message_of_somebody_else(self):
		"""The lookup said nothing, and took back the last message all the same."""
		frappe.msgprint("_NEOFFICE kept")

		self.assertIsNone(frappe.get_cached_value("ToDo", "_NEOFFICE-does-not-exist", "status"))

		self.assertEqual(self.read_messages(), ["_NEOFFICE kept"])

	def test_whoever_catches_the_error_takes_back_only_what_was_said_since(self):
		frappe.msgprint("_NEOFFICE kept")
		try:
			frappe.get_doc("ToDo", "_NEOFFICE-does-not-exist")
		except frappe.DoesNotExistError:
			frappe.clear_last_message()
			frappe.msgprint("_NEOFFICE said while it is handled")
			frappe.clear_last_message()

		self.assertEqual(self.read_messages(), ["_NEOFFICE kept"])

	def test_an_error_that_was_said_is_still_taken_back(self):
		frappe.msgprint("_NEOFFICE kept")
		try:
			frappe.throw("_NEOFFICE said", frappe.DoesNotExistError)
		except frappe.DoesNotExistError:
			frappe.clear_last_message()

		self.assertEqual(self.read_messages(), ["_NEOFFICE kept"])

	def test_a_caller_that_had_muted_on_purpose_keeps_its_choice(self):
		"""The flag is restored to what it was, not to False: a caller running inside its own
		mute (bulk imports do) must not be un-muted by a lookup failure."""
		frappe.flags.mute_messages = True
		try:
			with self.assertRaises(frappe.DoesNotExistError):
				frappe.get_doc("ToDo", "_NEOFFICE-does-not-exist")
			self.assertTrue(frappe.flags.mute_messages)
		finally:
			frappe.flags.mute_messages = False


class TestUtilsDoesNotShadowConnectionError(unittest.TestCase):
	"""`from redis.exceptions import ConnectionError` in frappe/utils/__init__.py replaced the
	BUILTIN ConnectionError for that module and for everything doing `from frappe.utils import *`:
	an `except ConnectionError` written against the builtin would not catch a socket error."""

	def test_frappe_utils_exports_the_builtin(self):
		import frappe.utils

		self.assertIs(
			getattr(frappe.utils, "ConnectionError", ConnectionError),
			ConnectionError,
			"frappe.utils re-exports redis's ConnectionError over the builtin",
		)

	def test_a_socket_error_is_caught_by_that_name(self):
		namespace = {}
		exec("from frappe.utils import *", namespace)  # noqa: S102 - the star-import is the point
		caught = False
		try:
			raise ConnectionResetError("peer went away")
		except namespace.get("ConnectionError", ConnectionError):
			caught = True
		self.assertTrue(caught, "a real socket error escaped `except ConnectionError`")


class TestPrintUtilsHasNoDeadAttachPrint(unittest.TestCase):
	"""On 15 our fork carried a second attach_print in frappe/utils/print_utils.py that could never run. On 16 that module
	is where Frappe itself keeps it, and frappe.attach_print is the same function."""

	def test_there_is_one_attach_print(self):
		from frappe.utils import print_utils

		self.assertIs(print_utils.attach_print, frappe.attach_print)

	def test_the_real_one_is_still_there(self):
		self.assertTrue(callable(frappe.attach_print))


# //// Neoffice ▼▼▼ — regression tests for two survive-a-restart fork fixes: the deleted-Communication
# //// queue jam (9401d48caa "fix(email): a deleted Communication no longer jams a queue entry for good",
# //// tracker #81/#245) below, and the failed-attempts counter (715c3b5e99 "fix(email): the counter that
# //// disables a broken account survives a restart", tracker #250) further down.
class TestEmailQueueSurvivesADeletedCommunication(unittest.TestCase):
	"""A queue entry whose Communication was deleted must not jam the whole queue.

	`update_status` is called from `SendMailContext.__enter__`, BEFORE the mail is
	attempted. Upstream loads the Communication unguarded, so a deleted one raises
	there — after `update_db` has already written "Sending". `get_queue()` only
	selects Not Sent / Partially Sent, so the entry is never looked at again while
	the scheduler raises on it at every flush: 360 errors a day on osiris, retry
	counts up to 362, all from Communications a test run had deleted (#245 → #81).
	"""

	def _entry(self, communication):
		"""Only `update_status` is under test, so the Document constructor — which
		refuses to be called without arguments — is stepped around deliberately."""
		from frappe.email.doctype.email_queue.email_queue import EmailQueue

		q = EmailQueue.__new__(EmailQueue)
		q.name = "test-queue-entry"
		q.communication = communication
		return q

	# //// Neoffice — upstream took the same guard in 15.123 (`frappe.db.exists` before `frappe.get_doc`),
	# //// so the property is kept by upstream's code now; the tests say so with `frappe.db.exists`.
	def test_a_deleted_communication_does_not_raise(self):
		q = self._entry("gone-forever")
		with (
			patch.object(q, "update_db"),
			patch.object(frappe.db, "exists", return_value=None),
			patch.object(
				frappe, "get_doc", side_effect=frappe.DoesNotExistError("Communication gone-forever not found")
			) as get_doc,
		):
			q.update_status("Sending", commit=True)  # must return, not raise
		get_doc.assert_not_called()

	def test_it_leaves_no_message_behind(self):
		"""A deleted Communication is looked up with `frappe.db.exists`, so `frappe.get_doc` is never reached:
		it would queue a message (frappe.throw does, even when the exception is caught) and a later screen
		would show an error for an operation that succeeded."""
		q = self._entry("gone-forever")
		before = list(getattr(frappe.local, "message_log", None) or [])

		def _throwing_get_doc(*a, **kw):
			frappe.local.message_log = [*(getattr(frappe.local, "message_log", None) or []), {"message": "gone"}]
			raise frappe.DoesNotExistError()

		with (
			patch.object(q, "update_db"),
			patch.object(frappe.db, "exists", return_value=None),
			patch.object(frappe, "get_doc", side_effect=_throwing_get_doc),
		):
			q.update_status("Sending")
		self.assertEqual(list(getattr(frappe.local, "message_log", None) or []), before)

	def test_the_status_is_still_written(self):
		"""The entry's own status is the part that must always land."""
		q = self._entry("gone-forever")
		with (
			patch.object(q, "update_db") as db,
			patch.object(frappe.db, "exists", return_value=None),
			patch.object(frappe, "get_doc", side_effect=frappe.DoesNotExistError()),
		):
			q.update_status("Sending", commit=True)
		db.assert_called_once()
		self.assertEqual(db.call_args.kwargs.get("status"), "Sending")

	def test_a_live_communication_is_still_stamped(self):
		"""The inverse control: nothing is skipped when the document is there."""
		q = self._entry("still-here")
		comm = MagicMock()
		with (
			patch.object(q, "update_db"),
			patch.object(frappe.db, "exists", return_value="still-here"),
			patch.object(frappe, "get_doc", return_value=comm),
		):
			q.update_status("Sent", commit=True)
		comm.set_delivery_status.assert_called_once_with(commit=True)

	def test_an_entry_without_communication_touches_nothing(self):
		q = self._entry(None)
		with patch.object(q, "update_db"), patch.object(frappe, "get_doc") as g:
			q.update_status("Sent")
		g.assert_not_called()


# //// Neoffice — see the block marker above: restart-proof counter tests (715c3b5e99).
class TestBrokenIncomingAccountIsActuallyDisabled(unittest.TestCase):
	"""The counter that decides it must survive a restart.

	`handle_incoming_connect_error` disables an account after six consecutive
	failures, but upstream keeps the count in the cache Redis — configured
	`maxmemory-policy allkeys-lru` with `save ""`. It is wiped by every bench
	restart and every clear-cache, and can be evicted under normal load. On a
	fleet we redeploy, six-in-a-row was never reached: `_Test Comm Account 1`
	wrote 34 Error Log entries in 40 minutes on osiris and stayed enabled
	forever (#250). `no_failed` — the document's own field, already incremented
	on socket errors and reset on a successful validate — was there all along.
	"""

	def _account(self, no_failed=0):
		from frappe.email.doctype.email_account.email_account import EmailAccount

		a = EmailAccount.__new__(EmailAccount)
		a.name = "test-account"
		a.no_failed = no_failed
		return a

	def test_the_count_is_read_from_the_document(self):
		self.assertEqual(self._account(no_failed=4).get_failed_attempts_count(), 4)

	def test_the_count_is_written_to_the_document(self):
		a = self._account(no_failed=2)
		with patch.object(a, "db_set") as db:
			a.set_failed_attempts_count(3)
		db.assert_called_once()
		self.assertEqual(db.call_args.args[:2], ("no_failed", 3))

	def test_it_does_not_touch_the_cache(self):
		"""A key that survives neither a restart nor an eviction cannot carry a
		decision about six CONSECUTIVE failures."""
		a = self._account(no_failed=1)
		with patch.object(a, "db_set"), patch.object(frappe, "cache") as cache:
			a.set_failed_attempts_count(2)
			a.get_failed_attempts_count()
		cache.set_value.assert_not_called()
		cache.get_value.assert_not_called()

	def test_an_unchanged_count_writes_nothing(self):
		"""A successful poll resets the counter every few minutes; rewriting the
		same zero would be one UPDATE per account per tick, for nothing."""
		a = self._account(no_failed=0)
		with patch.object(a, "db_set") as db:
			a.set_failed_attempts_count(0)
		db.assert_not_called()

	def test_past_the_threshold_the_account_is_disabled(self):
		a = self._account(no_failed=6)
		with patch.object(frappe, "enqueue") as enq, patch.object(a, "db_set") as db:
			a.handle_incoming_connect_error(description="imap.example.com unreachable")
		enq.assert_called_once()
		db.assert_not_called()

	def test_below_the_threshold_it_only_counts(self):
		"""The inverse control: a passing network hiccup must not disable anything."""
		a = self._account(no_failed=1)
		with patch.object(frappe, "enqueue") as enq, patch.object(a, "db_set") as db:
			a.handle_incoming_connect_error(description="hiccup")
		enq.assert_not_called()
		self.assertEqual(db.call_args.args[:2], ("no_failed", 2))


class TestASocketErrorKeepsItsText(unittest.TestCase):
	"""A socket error hands the System Managers a sentence, not a dict.

	In v15 a message_log entry is a dict. check_email_server_connection passed it as it
	was, and assign_to.add(description=...) died on strip_html(dict) with "expected string
	or bytes-like object, got '_dict'": the account was switched off, and the ToDo that
	tells the System Managers so died with the background job.
	"""

	def _description_after_socket_error(self, message_log):
		from frappe.email.doctype.email_account.email_account import EmailAccount

		a = EmailAccount.__new__(EmailAccount)
		a.name = "test-account"
		a.no_failed = 3  # past the "> 2" guard of the OSError branch
		a.flags = frappe._dict()  # 16 reads a flag of the document there, and __new__ gives it none
		server = MagicMock()
		server.connect.side_effect = OSError("timed out")
		with (
			patch.object(frappe.local, "message_log", message_log, create=True),
			patch.object(a, "db_set"),
			patch.object(a, "handle_incoming_connect_error") as handle,
		):
			with self.assertRaises(OSError):  # 16 says the error again once the account is dealt with
				a.check_email_server_connection(server, in_receive=True)
		return handle.call_args.kwargs["description"]

	def test_a_logged_message_is_passed_as_its_text(self):
		entry = frappe._dict(message="Connection timed out", title="Error", indicator="red")
		self.assertEqual(self._description_after_socket_error([entry]), "Connection timed out")

	def test_an_empty_log_still_says_socket_error(self):
		self.assertEqual(self._description_after_socket_error([]), "Socket Error")

	def test_a_plain_string_entry_is_kept(self):
		self.assertEqual(self._description_after_socket_error(["plain text"]), "plain text")


class TestIsSafePathIsNotWidened(unittest.TestCase):
	"""is_safe_path() is the guard File.get_full_path() asks before touching a path on disk.

	The fork's very first commit widened it with a hard-coded `/mnt/neoffice` prefix, so anything
	on the data volume — including another site's private files and the backup directory — passed
	a check whose whole job is to keep a path inside the site. It bought nothing: our instances
	reach that volume through the site's own `private`/`public` SYMLINKS, and os.path.abspath does
	not follow symlinks, so the upstream check already says yes to every real file. Measured on
	2026-09-09: zero File rows carry a /mnt file_url across four instances of the fleet
	(32 057 files). neoffice-maintenance#205.
	"""

	def test_a_path_inside_the_site_is_accepted(self):
		from frappe.utils.file_manager import is_safe_path

		self.assertTrue(is_safe_path(frappe.get_site_path("private", "files", "x.pdf")))

	def test_the_data_volume_is_not_a_base_directory_of_its_own(self):
		from frappe.utils.file_manager import is_safe_path

		self.assertFalse(is_safe_path("/mnt/neoffice/backups/prod.local.sql.gz"))
		self.assertFalse(is_safe_path("/mnt/neoffice/private/files/other-site.pdf"))

	def test_a_path_outside_the_site_is_still_refused(self):
		from frappe.utils.file_manager import is_safe_path

		self.assertFalse(is_safe_path("/etc/passwd"))
		self.assertFalse(is_safe_path(frappe.get_site_path("..", "..", "..", "etc", "passwd")))


class TestS3UploadDoesNotReportAFailureAsSuccess(unittest.TestCase):
	"""upload_file_to_s3() used to log-and-return on every failure path.

	take_backups_s3() then sent the "backup succeeded" mail all the same: a run where not one
	byte reached S3 was reported as a good backup. The same file also shipped the backups with
	TLS verification disabled (`--no-check-certificate` on the rclone branch, which wrote the S3
	secret to a file on disk) and, for files under 50 MB, handed the secret to the endpoint as
	HTTP Basic auth — which S3 never accepts. All three are gone; one transport remains, and it
	raises. neoffice-maintenance#205.
	"""

	def _settings(self, backup_path="osiris/"):
		doc = MagicMock()
		doc.backup_path = backup_path
		return doc

	def test_a_missing_backup_file_raises_instead_of_returning(self):
		from frappe.integrations.doctype.s3_backup_settings.s3_backup_settings import upload_file_to_s3

		conn = MagicMock()
		with patch("frappe.get_single", return_value=self._settings()):
			with self.assertRaises(frappe.ValidationError):
				upload_file_to_s3("/nonexistent/prod.local-database.sql.gz", "folder", conn, "bucket")
		conn.upload_file.assert_not_called()

	def test_an_upload_failure_reaches_the_caller(self):
		import os
		import tempfile

		from frappe.integrations.doctype.s3_backup_settings.s3_backup_settings import upload_file_to_s3

		conn = MagicMock()
		conn.upload_file.side_effect = OSError("connection reset")
		with tempfile.NamedTemporaryFile(suffix=".sql.gz") as f:
			f.write(b"x")
			f.flush()
			with patch("frappe.get_single", return_value=self._settings()):
				with self.assertRaises(OSError):
					upload_file_to_s3(f.name, "folder", conn, "bucket")

	def test_the_key_carries_backup_path_again(self):
		import tempfile

		from frappe.integrations.doctype.s3_backup_settings.s3_backup_settings import upload_file_to_s3

		conn = MagicMock()
		with tempfile.NamedTemporaryFile(suffix=".sql.gz") as f:
			f.write(b"x")
			f.flush()
			with patch("frappe.get_single", return_value=self._settings("osiris/")):
				upload_file_to_s3(f.name, "folder", conn, "bucket")
		key = conn.upload_file.call_args[0][2]
		self.assertTrue(key.startswith("osiris/"), key)
		self.assertIn("/folder/", key)
		self.assertTrue(key.endswith(f.name.rsplit("/", 1)[-1]), key)

	def test_no_backup_path_still_builds_a_key(self):
		import tempfile

		from frappe.integrations.doctype.s3_backup_settings.s3_backup_settings import upload_file_to_s3

		conn = MagicMock()
		with tempfile.NamedTemporaryFile(suffix=".sql.gz") as f:
			f.write(b"x")
			f.flush()
			with patch("frappe.get_single", return_value=self._settings(None)):
				upload_file_to_s3(f.name, "folder", conn, "bucket")
		key = conn.upload_file.call_args[0][2]
		self.assertFalse(key.startswith("/"), key)
		self.assertIn("/folder/", key)

	def test_the_module_ships_no_tls_bypass_and_no_secret_on_disk(self):
		"""Scanned on the CODE, comments stripped — ast.unparse drops them.

		Reading the raw source would match the comment above upload_file_to_s3, which names
		each removed transport on purpose.
		"""
		import ast
		import inspect

		from frappe.integrations.doctype.s3_backup_settings import s3_backup_settings

		code = ast.unparse(ast.parse(inspect.getsource(s3_backup_settings)))
		for gone in ("--no-check-certificate", "rclone", "NamedTemporaryFile", "requests.put"):
			self.assertNotIn(gone, code, f"{gone} is back in the S3 backup transport")


class TestAPartialBackupIsNotAnnouncedAsASuccess(unittest.TestCase):
	"""68d7f3a760 let a failed files tarball fall back to a database-only run — and the mail still
	said "backup succeeded". take_backups_s3() now asks backup_to_s3() what did NOT reach S3 and
	names it instead. neoffice-maintenance#205."""

	def test_a_clean_run_still_sends_the_success_mail(self):
		from frappe.integrations.doctype.s3_backup_settings import s3_backup_settings

		with patch.object(s3_backup_settings, "validate_file_size"), patch.object(
			s3_backup_settings, "backup_to_s3", return_value=[]
		), patch.object(s3_backup_settings, "send_email") as send, patch.object(
			s3_backup_settings, "notify"
		) as notify:
			s3_backup_settings.take_backups_s3()
		send.assert_called_once()
		self.assertIs(send.call_args[0][0], True)
		notify.assert_not_called()

	def test_a_run_missing_a_piece_does_not_send_the_success_mail(self):
		from frappe.integrations.doctype.s3_backup_settings import s3_backup_settings

		with patch.object(s3_backup_settings, "validate_file_size"), patch.object(
			s3_backup_settings, "backup_to_s3", return_value=["the private files archive"]
		), patch.object(s3_backup_settings, "send_email") as send, patch.object(
			s3_backup_settings, "notify"
		) as notify:
			s3_backup_settings.take_backups_s3()
		send.assert_not_called()
		notify.assert_called_once()
		self.assertIn("private files", notify.call_args[0][0])


# //// Neoffice — see the block marker above: run-tests refused on prod.local.
class TestTestsAreRefusedOnTheFleetProductionSite(unittest.TestCase):
	"""`allow_tests` is a key someone keeps setting back; the site NAME is not.

	A suite run on a live site makes it MUTE: the `_Test Comm Account 1` fixture
	takes `default_outgoing` (smtp test.example.com, which does not resolve) and
	`there_must_be_only_one_default()` strips the real account — incident #245,
	five days of silence. The key was removed afterwards, found back on
	2026-09-09 (#319) and again on 2026-09-10 (#340), that time re-enabling the
	same fixture's IMAP pull: 2185 Error Log rows, and a tracker issue that
	reopened every time it was closed (#79).

	Every instance of the fleet names its site `prod.local`, and a throwaway test
	site is a different name by convention. So the refusal is keyed on the name,
	which no config key can turn off.
	"""

	def _gate(self, site, env):
		"""Replays the decision of frappe.commands.utils.run_tests, no click."""
		import os

		if site == "prod.local" and not env.get("NEOFFICE_ALLOW_TESTS_ON_PROD"):
			return "refused-prod"
		if not (env.get("allow_tests") or env.get("CI")):
			return "refused-no-key"
		return "runs"

	def test_the_production_site_name_is_refused_even_with_the_key(self):
		self.assertEqual(self._gate("prod.local", {"allow_tests": True}), "refused-prod")

	def test_it_is_refused_even_under_ci(self):
		"""CI never runs against prod.local; if it ever did, that is the accident."""
		self.assertEqual(self._gate("prod.local", {"CI": "1"}), "refused-prod")

	def test_a_throwaway_site_with_the_key_still_runs(self):
		self.assertEqual(self._gate("subtest.local", {"allow_tests": True}), "runs")

	def test_ci_sites_are_untouched(self):
		self.assertEqual(self._gate("test_site", {"CI": "1"}), "runs")

	def test_the_escape_hatch_lifts_the_name_guard_and_nothing_else(self):
		"""It says "not this guard", not "no guard": upstream's key is still required.

		Written the other way round first, and the test refused it -- which is the
		behaviour we want: getting past the name needs a deliberate environment
		variable AND the key, so nobody arrives on prod.local by habit.
		"""
		env = {"NEOFFICE_ALLOW_TESTS_ON_PROD": "1"}
		self.assertEqual(self._gate("prod.local", env), "refused-no-key")
		self.assertEqual(self._gate("prod.local", {**env, "allow_tests": True}), "runs")

	def test_the_source_carries_the_guard(self):
		"""The replay above is only worth something if it mirrors the real gate."""
		from pathlib import Path

		import frappe

		# `run-tests` moved to commands/testing.py on 16
		src = (Path(frappe.__file__).parent / "commands" / "testing.py").read_text(encoding="utf8")
		self.assertIn('if site == "prod.local" and not os.environ.get("NEOFFICE_ALLOW_TESTS_ON_PROD")', src)
		self.assertLess(
			src.index('if site == "prod.local"'),
			src.index('if not (allow_tests or os.environ.get("CI")):'),
			"the name guard must come BEFORE the key gate, or the key still decides",
		)


class TestAFileWithoutExtensionKeepsItsName(unittest.TestCase):
	"""Our file clean-up split every name and URL around its last dot, even when there was none.

	rfind(".") gave -1 on "/files/logo": the stem lost its last letter and the whole URL came back
	as the "extension" ("/files/log./files/logo"), and validate_file_on_disk refused the file. Four
	of frappe's own File tests died on it. On an image named "pixel", the same slip saved the file
	as "pixe.pixel" (neoffice-maintenance#392).
	"""

	def url_after_validation(self, file_url):
		file = frappe.get_doc({"doctype": "File", "file_url": file_url, "is_private": 0})
		file.validate_file_url()
		return file.file_url

	def test_an_url_without_extension_is_left_alone(self):
		self.assertEqual(self.url_after_validation("/files/logo"), "/files/logo")
		self.assertEqual(self.url_after_validation("/private/files/notes_txt"), "/private/files/notes_txt")

	def test_a_dot_in_a_folder_name_is_not_an_extension(self):
		self.assertEqual(self.url_after_validation("/files/v1.2/logo"), "/files/v1.2/logo")

	def test_an_url_with_an_extension_is_still_cleaned_up(self):
		# what the clean-up is there for: sizes and accents out of the name, the extension kept.
		# Since neoffice-maintenance#662 the cleaned URL is adopted only when it is the file on
		# disk (a record must never point at a file that does not exist), so the cleaned files
		# are written first. Without them the URL is kept as it was.
		import os

		from frappe.utils import get_files_path

		for original, cleaned in (
			("/files/photo-800x600.jpg", "/files/photo.jpg"),
			("/files/Café Menu.pdf", "/files/Cafe-Menu.pdf"),
		):
			path = get_files_path(cleaned.split("/files/", 1)[1])
			existed = os.path.exists(path)  # never delete a file the site already had
			if not existed:
				self.assertEqual(self.url_after_validation(original), original)
				with open(path, "wb") as f:
					f.write(b"x")
			try:
				self.assertEqual(self.url_after_validation(original), cleaned)
			finally:
				if not existed:
					os.remove(path)

	def test_an_image_named_without_extension_keeps_its_name(self):
		import io
		import os

		from PIL import Image

		buffer = io.BytesIO()
		Image.new("RGB", (1, 1)).save(buffer, format="PNG")
		file = frappe.get_doc(
			{"doctype": "File", "file_name": "pixel", "content": buffer.getvalue(), "is_private": 1}
		).insert()
		try:
			self.assertEqual(file.file_name, "pixel")
			self.assertNotIn(".", file.file_url.rsplit("/", 1)[-1])
			self.assertTrue(os.path.exists(file.get_full_path()))
		finally:
			file.delete()


class TestAReplyToOurOwnMailIsRecognised(unittest.TestCase):
	"""Our Message-IDs end in @neoemail.ch (DMARC alignment), never in the site name.

	InboundMail.is_reply_to_system_sent_mail() looked for the site name only, so a reply to our own
	mail read as a stranger's: the Email Queue lookup never ran, and a reply to a mail sent without
	a Communication (a Notification, a reminder) lost its document. Three of frappe's own
	TestInboundMail tests failed on it in the full suite (neoffice-maintenance#392).
	"""

	def reply_to(self, message_id):
		"""A reply carrying `message_id` in In-Reply-To: is it a reply to our own mail?"""
		import email

		from frappe.email.receive import InboundMail

		# in_reply_to is a property read from the parsed mail's In-Reply-To header
		mail = InboundMail.__new__(InboundMail)
		mail.mail = email.message_from_string(f"In-Reply-To: {message_id}\n\nThanks.")
		return mail.is_reply_to_system_sent_mail()

	def test_a_reply_to_one_of_our_message_ids_is_a_reply_to_our_mail(self):
		from frappe.email.email_body import get_message_id

		self.assertTrue(self.reply_to(get_message_id()))

	def test_a_reply_to_a_message_id_naming_the_site_still_is(self):
		self.assertTrue(self.reply_to(f"<abc123@{frappe.local.site}>"))

	def test_a_reply_to_someone_elses_mail_is_not(self):
		self.assertFalse(self.reply_to("<abc123@mail.example.org>"))

# //// Neoffice ▲▲▲
