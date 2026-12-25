# //// Neoffice — added file (no upstream equivalent): the commits of a suite, held (held_commits.py, neoffice-maintenance#3976).
import contextlib
import unittest
from unittest.mock import patch

from frappe.tests.utils import FrappeTestCase

import frappe
from frappe.tests.held_commits import CannotBeHeld, HeldCommits, hold_commits, is_held

MARK = "_Test Held Commits"


@contextlib.contextmanager
def another_connection():
	"""What anybody else reads of the site: only what is committed for real."""
	ours = frappe.local.db
	frappe.connect(set_admin_as_user=False)
	theirs, frappe.local.db = frappe.local.db, ours
	try:
		yield theirs
	finally:
		theirs.close()


def on_the_site() -> int:
	with another_connection() as db:
		return db.sql("select count(*) from `tabToDo` where `description` like %s", f"{MARK}%")[0][0]


def write(what: str) -> str:
	return (
		frappe.get_doc({"doctype": "ToDo", "description": f"{MARK} {what}"})
		.insert(ignore_permissions=True)
		.name
	)


def there(name: str) -> bool:
	return bool(frappe.db.sql("select 1 from `tabToDo` where `name` = %s", name))


class TestHeldCommits(unittest.TestCase):
	def setUp(self):
		frappe.set_user("Administrator")
		frappe.db.rollback()
		self.assertEqual(on_the_site(), 0)
		self.commits = hold_commits()
		self.addCleanup(frappe.db.rollback)
		self.addCleanup(self.commits.release)

	def test_what_is_committed_outlives_a_rollback_and_never_reaches_the_site(self):
		kept = write("committed")
		frappe.db.commit()
		lost = write("not committed")
		frappe.db.rollback()
		self.assertEqual((there(kept), there(lost)), (True, False))
		self.assertEqual(on_the_site(), 0)
		self.commits.release()
		self.assertFalse(there(kept))
		self.assertEqual(on_the_site(), 0)

	def test_a_commit_asked_in_sql_is_held_too(self):
		for statement in ("commit", "COMMIT AND CHAIN", " start transaction", "begin"):
			with self.subTest(statement=statement):
				kept = write(statement)
				frappe.db.sql(statement)
				frappe.db.rollback()
				self.assertTrue(there(kept))
		self.assertEqual(on_the_site(), 0)

	def test_two_suites_on_the_same_site_do_not_wait_for_each_other(self):
		"""The line each writes is its own. The wait is seen where the table is InnoDB, the names are read everywhere."""
		written = []
		connection = self.commits._class
		real = connection.sql

		def noted(db, query, values=(), *args, **kwargs):
			if str(query).startswith("insert into `__global_search`"):
				written.append(values)
			return real(db, query, values, *args, **kwargs)

		with patch.object(connection, "sql", noted), another_connection() as one, another_connection() as two:
			held = []
			for theirs in (two, one):
				theirs.sql("set session innodb_lock_wait_timeout = 1")
				held.append(hold_commits(theirs))
			for commits in held:
				commits.release()
		self.assertTrue(is_held())
		self.assertEqual(len(set(written)), 2)

	def test_a_statement_replaced_while_it_was_held_is_the_connections_own_after(self):
		"""pytest's monkeypatch puts back what it found by writing it on the connection, where it stays."""
		db = frappe.local.db
		self.addCleanup(vars(db).pop, "sql", None)
		found, db.sql = db.sql, lambda *args, **kwargs: ()
		db.sql = found
		kept = write("committed")
		frappe.db.commit()
		self.commits.release()
		self.assertFalse(there(kept))
		self.assertEqual(on_the_site(), 0)

	def test_a_statement_replaced_before_does_not_hide_the_guard(self):
		db = frappe.local.db
		self.commits.release()
		db.sql = db.sql
		commits = hold_commits()
		self.addCleanup(frappe.db.commit)
		self.addCleanup(frappe.db.delete, "ToDo", {"description": ("like", f"{MARK}%")})
		self.addCleanup(vars(db).pop, "sql", None)
		self.addCleanup(commits.release)
		write("committed")
		frappe.db.commit()
		self.assertEqual(on_the_site(), 0)

	def test_a_savepoint_taken_before_a_commit_is_gone_after_it(self):
		"""The mistake a held commit must not hide: with a real one, MariaDB refuses to go back to that savepoint."""
		frappe.db.savepoint("before_the_commit")
		write("committed")
		frappe.db.commit()
		with self.assertRaises(frappe.db.OperationalError) as refused:
			frappe.db.rollback(save_point="before_the_commit")
		self.assertEqual(refused.exception.args[0], 1305)

	def test_a_savepoint_taken_since_the_last_commit_still_serves(self):
		kept = write("kept")
		frappe.db.savepoint("since_the_commit")
		lost = write("lost")
		frappe.db.rollback(save_point="since_the_commit")
		self.assertEqual((there(kept), there(lost)), (True, False))

	def test_a_document_cached_while_it_was_held_is_not_served_after(self):
		kept = write("committed")
		frappe.db.commit()
		self.assertEqual(frappe.get_cached_doc("ToDo", kept).name, kept)
		self.commits.release()
		with self.assertRaises(frappe.DoesNotExistError):
			frappe.get_cached_doc("ToDo", kept)

	def test_the_callbacks_and_the_counter_of_a_transaction_live_as_with_a_real_one(self):
		seen = []
		frappe.db.before_commit.add(lambda: seen.append("before the commit"))
		frappe.db.after_commit.add(lambda: seen.append("after the commit"))
		frappe.db.after_rollback.add(lambda: seen.append("never: the commit forgets it"))
		write("committed")
		self.assertGreater(frappe.db.transaction_writes, 0)
		frappe.db.commit()
		self.assertEqual(frappe.db.transaction_writes, 0)
		frappe.db.after_commit.add(lambda: seen.append("never: the rollback forgets it"))
		frappe.db.after_rollback.add(lambda: seen.append("after the rollback"))
		frappe.db.rollback()
		self.assertEqual(seen, ["before the commit", "after the commit", "after the rollback"])

	def test_a_statement_that_commits_by_itself_is_refused_and_written_down(self):
		write("not committed")
		for statement in (
			"alter table `tabToDo` add column `held` int",
			"create table `held_commits` (`a` int)",
			"truncate `tabToDo`",
			"start transaction read only",
		):
			with self.subTest(statement=statement), self.assertRaises(CannotBeHeld):
				frappe.db.sql_ddl(statement)
		self.assertEqual(len(self.commits.refused), 4)
		self.assertIn("test_held_commits.py", self.commits.refused[0])
		self.assertEqual(on_the_site(), 0)
		self.assertNotIn("held", frappe.db.get_table_columns("ToDo"))

	def test_a_temporary_table_commits_nothing_and_is_let_through(self):
		kept = write("committed")
		frappe.db.commit()  # Frappe refuses any `create` after a write
		frappe.db.sql("create temporary table `held_commits` (`a` int)")
		frappe.db.sql("drop temporary table `held_commits`")
		self.assertTrue(there(kept))
		self.assertEqual(on_the_site(), 0)

	def test_it_says_who_asked_and_the_connection_is_held_once(self):
		frappe.db.commit()
		frappe.db.commit()
		self.assertRegex(self.commits.told(), r"^2 commits, the most by .*test_held_commits\.py:\d+$")
		with self.assertRaises(RuntimeError):
			hold_commits()

	def test_released_the_connection_commits_for_real_again(self):
		self.commits.release()
		self.assertFalse(is_held())
		name = write("committed for real")
		frappe.db.commit()
		self.addCleanup(frappe.db.commit)
		self.addCleanup(frappe.db.delete, "ToDo", {"name": name})
		self.assertEqual(on_the_site(), 1)

	def test_the_transaction_writes_in_a_full_text_table_before_its_first_savepoint(self):
		"""Without it MariaDB crashes on a line of a full-text table deleted twice around a savepoint (#3784). Read in the
		statements alone: a test that crashed the server would take every site of the machine with it."""
		self.commits.release()
		sent = []
		connection = type(frappe.local.db)
		real = connection.sql

		def noted(db, query, *args, **kwargs):
			sent.append(str(query))
			return real(db, query, *args, **kwargs)

		with patch.object(connection, "sql", noted):
			commits = hold_commits()
		commits.release()
		self.assertIn("insert into `__global_search`", sent[1])
		self.assertTrue(sent[3].startswith("savepoint"), sent)


class TestTheClassesOfAnApp(unittest.TestCase):
	"""`HeldCommits` before `FrappeTestCase`, in the bases of a class that commits."""

	def play(self, *bases) -> None:
		names = []

		def test_it_commits(case):
			names.append(write("by a class"))
			frappe.db.commit()
			frappe.db.rollback()
			case.assertTrue(there(names[0]))

		case = type("Committing", bases, {"test_it_commits": test_it_commits})
		result = unittest.TestResult()
		unittest.TestSuite([case("test_it_commits")]).run(result)
		self.assertTrue(result.wasSuccessful(), result.errors + result.failures)
		self.addCleanup(frappe.db.commit)
		self.addCleanup(frappe.db.delete, "ToDo", {"name": ("in", names)})
		self.assertFalse(is_held())

	def test_a_class_that_holds_its_commits_leaves_nothing(self):
		self.play(HeldCommits, FrappeTestCase)
		self.assertEqual(on_the_site(), 0)

	def test_a_class_that_does_not_leaves_what_it_wrote(self):
		"""Upstream's own classes, and what a held one must be told from."""
		self.play(FrappeTestCase)
		self.assertEqual(on_the_site(), 1)

	def test_in_a_suite_its_runner_holds_a_class_ends_nothing_of_the_others(self):
		frappe.set_user("Administrator")
		commits = hold_commits()
		self.addCleanup(commits.release)
		kept = write("by the class before")
		frappe.db.commit()

		def test_it_commits(case):
			frappe.db.commit()

		case = type("Committing", (HeldCommits, FrappeTestCase), {"test_it_commits": test_it_commits})
		unittest.TestSuite([case("test_it_commits")]).run(unittest.TestResult())
		self.assertTrue(is_held() and there(kept))
