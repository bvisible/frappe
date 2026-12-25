# //// Neoffice — added file (no upstream equivalent): a suite that commits leaves nothing on the site it runs on.
"""What the tests commit is held: it reads as committed while they run, and nothing of it stays on the site.

Our suites also run on a site several people share, a copy of a real one. A test that commits, or calls code that commits,
as it must in real life, left its scenery there for good, and with it everything the tests before it had written in the same
transaction (neoffice-maintenance#3171: 5,194 commits in one run of a suite; #3976).

A class holds its commits by naming `HeldCommits` first:

	class TestOrders(HeldCommits, FrappeTestCase):

A runner holds a whole suite with `hold_commits()`, and `release()` at its end (nora/tests/conftest.py). In between:

  * `COMMIT` becomes a savepoint. The callbacks before and after a commit run, the counters start again, and every savepoint
    taken before it is gone, as after a real one: to go back to one of them fails with MariaDB's own words.
  * `ROLLBACK` goes back to the last commit held, and no further.
  * `release()` takes everything back.

What cannot be held is refused, and written in `refused`, for a caller that swallows the error: a statement around which
MariaDB commits by itself (a column added, a table made or emptied), and a transaction that only reads. Lay the schema before
the tests begin, or let these tests commit for real.

What it does not see: another connection. It reads nothing of what is held, and waits for the rows the tests have locked. A
test that plays two people at once commits for real, and takes away what it made. Nor a table without transactions: what goes
in the Error Log stays there.

It lives here because every app of the fleet has frappe, in its CI, on the clone and on an instance, and only here.
"""

import re
import sys
from collections import Counter
from typing import NoReturn

import frappe

LAST_COMMIT = "the_last_commit_of_the_tests"
OUR_FILES = ("/frappe/database/", "/frappe/tests/held_commits.py", "/unittest/mock.py")

TRANSACTION = re.compile(
	r"\s*(commit|rollback(?!\s+(?:work\s+)?to\b)|start\s+transaction|begin(?!\s+not\s+atomic\b))\b",
	re.IGNORECASE,
)
READ_ONLY = re.compile(r"\s*start\s+transaction\s+read\s+only\b", re.IGNORECASE)
# The statements around which MariaDB commits by itself, those on a temporary table apart
COMMITS_BY_ITSELF = re.compile(
	r"\s*(?:(?:create|drop)(?!(?:\s+or\s+replace)?\s+temporary\b)|alter|truncate|rename|lock\s+tables?|grant|revoke"
	r"|analyze|optimize|repair|flush)\b",
	re.IGNORECASE,
)


class CannotBeHeld(Exception):
	"""A statement that would leave on the site everything the tests have written so far."""


class HeldCommits:
	"""Before `FrappeTestCase` in the bases of a class: what its tests commit is held, and taken back when the class ends."""

	@classmethod
	def setUpClass(cls) -> None:
		super().setUpClass()
		if not is_held():  # the runner may hold the whole suite
			cls.addClassCleanup(hold_commits().release)


class Commits:
	"""The commits asked of one connection, held."""

	def __init__(self, db):
		self.db = db
		self.asked = Counter()  # who asked -> how many times
		self.refused = []
		self._class = type(db)
		# A test that replaced `db.sql` with pytest's monkeypatch leaves the method it found on the connection itself, where it
		# would hide ours: every commit would be a real one
		if getattr(vars(db).get("sql"), "__func__", None) is self._class.sql:
			del db.sql
		# MariaDB crashes when a line of a full-text table is deleted twice around a savepoint, unless the transaction wrote in
		# such a table before its first savepoint (neoffice-maintenance#3784). This writes, and leaves no line. The line bears the
		# number of the connection: with one name for all, a second suite on the same site waited for the first one to end.
		line = f"{LAST_COMMIT}_{db.sql('select connection_id()')[0][0]}"
		db.sql(
			"insert into `__global_search` (`doctype`, `name`, `content`) values ('DocType', %s, 'held')",
			line,
		)
		db.sql("delete from `__global_search` where `doctype` = 'DocType' and `name` = %s", line)
		db.sql(f"savepoint {LAST_COMMIT}")
		db.transaction_writes = 0
		db.__class__ = type(self._class.__name__, (_Held, self._class), {"_commits": self})

	def release(self) -> None:
		"""The connection commits for real again. What was held is taken back, and what was cached of it forgotten."""
		if type(self.db) is self._class:
			return
		self.db.__class__ = self._class
		self.db.rollback()
		frappe.clear_cache()

	def refuse(self, query: str, why: str) -> NoReturn:
		self.refused.append(f"{' '.join(query.split())[:120]} (asked by {_who_asked()})")
		raise CannotBeHeld(
			f"{why}: {self.refused[-1]}. Lay it before the tests begin, or let these tests commit for real."
		)

	def told(self) -> str:
		"""« 12 commits, the most by crm/api/doc.py:109 », or nothing."""
		if not self.asked:
			return ""
		count = sum(self.asked.values())
		return f"{count} commit{'s' if count > 1 else ''}, the most by {self.asked.most_common(1)[0][0]}"


class _Held:
	"""Laid over the class of a connection: every way to end a transaction comes down to a statement, and passes here."""

	_commits: Commits

	def sql(self, query, *args, **kwargs):
		if not isinstance(self, _Held):  # released, and this method left on the connection the same way
			return type(self).sql(self, query, *args, **kwargs)
		if isinstance(query, str):
			if asked := TRANSACTION.match(query):
				if READ_ONLY.match(query):
					self._commits.refuse(
						query, "In a transaction that only reads, what the tests write next would be refused"
					)
				return self._end_the_transaction(asked[1].split()[0].lower())
			if COMMITS_BY_ITSELF.match(query):
				self._commits.refuse(
					query,
					"MariaDB commits by itself around this statement, and all the tests have written would stay on the site",
				)
		return super().sql(query, *args, **kwargs)

	def _end_the_transaction(self, word: str) -> tuple:
		if word == "commit":
			self._commits.asked[_who_asked()] += 1
		if word == "rollback":
			super().sql(f"rollback to savepoint {LAST_COMMIT}")
		elif word == "commit" or self.transaction_writes:
			# To release it takes away every savepoint taken since, as a commit does
			super().sql(f"release savepoint {LAST_COMMIT}")
			super().sql(f"savepoint {LAST_COMMIT}")
		self.transaction_writes = 0
		return ()


def hold_commits(db=None) -> Commits:
	"""Hold every commit asked of this connection until `release()`. What it has written and not committed yet is taken back
	with the rest: commit first what must stay."""
	db = db or frappe.local.db
	if db.db_type != "mariadb":
		raise NotImplementedError("Only the commits of a MariaDB connection are held")
	if is_held(db):
		raise RuntimeError("The commits of this connection are held already")
	return Commits(db)


def is_held(db=None) -> bool:
	return isinstance(db or frappe.local.db, _Held)


def _who_asked() -> str:
	frame = sys._getframe(2)
	while frame:
		name = frame.f_code.co_filename
		if not any(ours in name for ours in OUR_FILES):
			return f"{name.split('/apps/')[-1]}:{frame.f_lineno}"
		frame = frame.f_back
	return "?"
