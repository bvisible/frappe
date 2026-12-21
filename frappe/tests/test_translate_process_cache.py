# //// Neoffice — added file (no upstream equivalent): the merged translation dictionary is held by the process.
# License: MIT. See LICENSE
"""The merged translation dictionary (about 100,000 entries in French) is read once by a process, not once by a request.

Upstream reads it from Redis and unpickles it (40 to 70 ms) for every request that translates a string, because the
copy a request makes dies with the request. A process now keeps it as long as two things hold: the small token stored
beside the dictionary in Redis is the one the process loaded it under, and the dictionary is still in Redis. Every way
the dictionary can change has to reach every process, and none may serve a dictionary that is no longer the one in
Redis: a `Translation` saved, a `.mo` compiled and the cache cleared, `bench clear-cache`, a Redis that lost the key,
another process that rebuilt the dictionary, a language that changes between two requests of the same worker.

A "process" here is the module-level dictionary of `frappe.translate`: a test swaps it to be another process.
"""

import os
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import redis
from babel.messages.catalog import Catalog
from babel.messages.mofile import write_mo
from babel.messages.pofile import write_po

import frappe
import frappe.core.doctype.translation.translation as translation_controller
import frappe.translate
from frappe.database import get_db
from frappe.gettext.translate import _compile_translation
from frappe.tests.roles import as_role
from frappe.tests.utils import FrappeTestCase
from frappe.translate import MERGED_TRANSLATION_KEY

APP = "probeapp"
SOURCE = "Neoffice cache probe"
TRANSLATOR = "translation-cache-probe@example.com"
MERGED_REDIS_NAME = b"|" + MERGED_TRANSLATION_KEY.encode()


def write_mo_catalogue(locale_dir: str, locale: str, messages: dict[str, str]):
	catalog = Catalog(locale=locale)
	for source, translation in messages.items():
		catalog.add(source, translation)

	mo_path = Path(locale_dir) / locale / "LC_MESSAGES" / f"{APP}.mo"
	mo_path.parent.mkdir(parents=True, exist_ok=True)
	with open(mo_path, "wb") as f:
		write_mo(f, catalog)


def write_po_catalogue(po_dir: str, locale: str, messages: dict[str, str]):
	catalog = Catalog(locale=locale)
	for source, translation in messages.items():
		catalog.add(source, translation)

	with open(Path(po_dir) / f"{locale}.po", "wb") as f:
		write_po(f, catalog)


class TestTranslationDictionaryHeldByTheProcess(FrappeTestCase):
	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		# The scenery. The act under test, saving a Translation, is played by whoever may do it in real life, and not
		# by System Manager: the roles the doctype gives its rights to here (the client's own administrator on an
		# instance, the translators on a site with the standard rights).
		roles = sorted(
			{
				perm.role
				for perm in frappe.get_meta("Translation").permissions
				if perm.permlevel == 0 and perm.create and perm.write and perm.delete
			}
			- {"System Manager"}
		)
		assert roles, "Translation has no right for anybody but System Manager"
		if not frappe.db.exists("User", TRANSLATOR):
			frappe.get_doc(
				doctype="User",
				email=TRANSLATOR,
				first_name="Translation cache probe",
				send_welcome_email=0,
				roles=[{"role": role} for role in roles],
			).insert()

	def setUp(self):
		self.locale_dir = self.enterContext(tempfile.TemporaryDirectory())
		self.po_dir = self.enterContext(tempfile.TemporaryDirectory())
		self.write_catalogues(
			fr={SOURCE: "Sonde du cache", "Hello": "Bonjour"},
			de={SOURCE: "Cache-Sonde", "Hello": "Hallo"},
			es={SOURCE: "Sonda del cache", "Hello": "Hola"},
		)
		from_the_probe_app_only = frappe.translate.get_translations_from_apps
		self.enterContext(
			patch(
				"frappe.translate.get_translations_from_apps",
				lambda lang, apps=None: from_the_probe_app_only(lang, apps=[APP]),
			)
		)
		self.enterContext(patch("frappe.translate.get_translations_from_csv", return_value={}))
		self.enterContext(
			patch("frappe.gettext.translate.get_locale_dir", return_value=Path(self.locale_dir))
		)
		self.enterContext(patch("frappe.gettext.translate.get_po_dir", return_value=Path(self.po_dir)))
		self.addCleanup(self.forget_everything)

	def forget_everything(self):
		frappe.set_user("Administrator")
		frappe.db.delete("Translation", {"source_text": SOURCE})
		frappe.db.commit()  # a test that committed its row must not leave it behind
		frappe.translate.clear_cache()

	def write_catalogues(self, **messages_by_locale):
		for locale, messages in messages_by_locale.items():
			write_mo_catalogue(self.locale_dir, locale, messages)

	# ------------------------------------------------------------------------------------------ the scenery

	def request(self, lang="fr"):
		"""What `frappe.init` does at the start of a request: a new request cache, and the language of the account."""
		frappe.local.cache = {}
		frappe.local.lang = lang

	@contextmanager
	def a_process(self, held=None):
		"""The code that follows runs in a process whose dictionaries are `held` (a new, empty process by default)."""
		held = {} if held is None else held
		with patch.object(frappe.translate, "_process_dictionaries", held, create=True):
			yield held

	@contextmanager
	def another_worker(self):
		"""The code that follows runs in another worker: a process of its own, on a connection of its own, which sees
		only what has been committed."""
		conf = frappe.local.conf
		with self.a_process():
			own = frappe.local.db
			frappe.local.db = get_db(
				socket=conf.db_socket,
				host=conf.db_host,
				port=conf.db_port,
				user=conf.db_name,
				password=conf.db_password,
				cur_db_name=conf.db_name,
			)
			try:
				yield
			finally:
				frappe.local.db.close()
				frappe.local.db = own

	@contextmanager
	def another_worker_reads_as_the_cache_is_cleared(self, sees, commit_meanwhile=False):
		"""A request of another worker comes in right after the cache of a Translation has been cleared, and before the
		change is committed: it rebuilds the dictionary from a database that does not show the change yet, and `sees`
		is the text it finds. Whatever the saving request does afterwards, the window is that one.

		With `commit_meanwhile`, the rebuild is still going on when the change is committed: the other worker has read
		the database, and writes the dictionary in Redis after the commit."""
		from frappe.geo.country_info import get_translated_countries as countries

		clear = translation_controller.clear_user_translation_cache

		def clear_then_another_worker_reads(lang):
			clear(lang)
			saving_request = frappe.local.db
			committed = []

			def commit_the_change_then_countries(country_lang):
				if not committed:
					committed.append(True)
					saving_request.commit()
				return countries(country_lang)

			with self.another_worker():
				if commit_meanwhile:
					with patch(
						"frappe.geo.country_info.get_translated_countries", commit_the_change_then_countries
					):
						self.says(sees, lang=lang)
				else:
					self.says(sees, lang=lang)

		with patch.object(
			translation_controller, "clear_user_translation_cache", clear_then_another_worker_reads
		):
			yield

	@contextmanager
	def watching_redis(self):
		"""The fields of the merged hash the code reads, and the fields it asks the existence of."""
		seen = frappe._dict(fields=[], exists=[])
		hget, hexists = redis.Redis.hget, redis.Redis.hexists

		def counting_hget(client, name, key, *args, **kwargs):
			if isinstance(name, bytes) and name.endswith(MERGED_REDIS_NAME):
				seen.fields.append(key)
			return hget(client, name, key, *args, **kwargs)

		def counting_hexists(client, name, key, *args, **kwargs):
			if isinstance(name, bytes) and name.endswith(MERGED_REDIS_NAME):
				seen.exists.append(key)
			return hexists(client, name, key, *args, **kwargs)

		with (
			patch.object(redis.Redis, "hget", counting_hget),
			patch.object(redis.Redis, "hexists", counting_hexists),
		):
			yield seen

	def translator_saves(self, translated_text):
		with as_role(TRANSLATOR):
			return frappe.get_doc(
				doctype="Translation", language="fr", source_text=SOURCE, translated_text=translated_text
			).insert()

	def says(self, expected, lang="fr", source=SOURCE):
		"""A new request asks for the translation of `source`."""
		self.request(lang)
		self.assertEqual(frappe._(source, lang=lang), expected)

	# ---------------------------------------------------------------------------------- read once, then held

	def test_a_second_request_does_not_read_the_dictionary_again(self):
		with self.a_process(), self.watching_redis() as seen:
			self.says("Bonjour", source="Hello")
			self.says("Bonjour", source="Hello")
			self.says("Bonjour", source="Hello")
		self.assertEqual(seen.fields.count("fr"), 1)

	def test_a_request_asks_redis_twice_at_most_whatever_the_number_of_strings(self):
		with self.a_process():
			self.says("Bonjour", source="Hello")
			with self.watching_redis() as seen:
				self.request("fr")
				for _count in range(2000):
					frappe._("Hello")
			self.assertLessEqual(len(seen.fields) + len(seen.exists), 2, seen)
			self.assertNotIn("fr", seen.fields)

	def test_a_change_of_language_between_two_requests_keeps_both_dictionaries(self):
		with self.a_process() as held, self.watching_redis() as seen:
			for lang, expected in (("fr", "Bonjour"), ("de", "Hallo"), ("fr", "Bonjour"), ("de", "Hallo")):
				self.says(expected, lang=lang, source="Hello")
		self.assertEqual((seen.fields.count("fr"), seen.fields.count("de")), (1, 1))
		self.assertEqual(len(held), 2)

	def test_a_process_keeps_two_dictionaries_at_most(self):
		with self.a_process() as held, self.watching_redis() as seen:
			for lang, expected in (("fr", "Bonjour"), ("de", "Hallo"), ("es", "Hola")):
				self.says(expected, lang=lang, source="Hello")
			self.assertEqual(len(held), 2)
			self.says("Bonjour", source="Hello")  # French was the oldest: it was let go, it is read again
		self.assertEqual(seen.fields.count("fr"), 2)

	def test_the_dictionary_is_held_under_the_site_and_the_language(self):
		with self.a_process() as held:
			self.says("Bonjour", source="Hello")
		self.assertEqual(list(held), [(frappe.local.site, "fr")])

	# ------------------------------------------------------------------------- a change reaches the next request

	def test_a_translation_added_by_a_user_reaches_the_next_request(self):
		with self.a_process():
			self.says("Sonde du cache")
			translation = self.translator_saves("Sonde de l'utilisateur")
			self.says("Sonde de l'utilisateur")

			with as_role(TRANSLATOR):
				translation.translated_text = "Sonde corrigée"
				translation.save()
			self.says("Sonde corrigée")

			with as_role(TRANSLATOR):
				frappe.delete_doc("Translation", translation.name)
			self.says("Sonde du cache")

	def test_a_translation_added_in_one_process_reaches_the_other(self):
		process_a, process_b = {}, {}
		for process in (process_a, process_b):
			with self.a_process(process):
				self.says("Sonde du cache")

		with self.a_process(process_a):
			self.translator_saves("Sonde de l'utilisateur")  # and this process reads nothing afterwards

		with self.a_process(process_b):
			self.says("Sonde de l'utilisateur")

	def test_a_dictionary_rebuilt_by_another_process_replaces_the_one_held(self):
		process_a, process_b = {}, {}
		with self.a_process(process_a):
			self.says("Sonde du cache")

		self.write_catalogues(fr={SOURCE: "Sonde, deuxième version"})
		frappe.cache.hdel(
			MERGED_TRANSLATION_KEY, "fr"
		)  # whatever empties it: the next process to ask rebuilds it
		with self.a_process(process_b):
			self.says("Sonde, deuxième version")

		with self.a_process(process_a):
			self.says("Sonde, deuxième version")

	def test_a_dictionary_removed_from_redis_alone_is_read_again(self):
		with self.a_process():
			self.says("Sonde du cache")
			self.write_catalogues(fr={SOURCE: "Sonde, deuxième version"})
			frappe.cache.hdel(MERGED_TRANSLATION_KEY, "fr")
			self.says("Sonde, deuxième version")

	def test_a_dictionary_removed_in_the_request_is_read_again_in_the_same_request(self):
		with self.a_process():
			self.says("Sonde du cache")
			self.write_catalogues(fr={SOURCE: "Sonde, deuxième version"})
			frappe.cache.hdel(MERGED_TRANSLATION_KEY, "fr")
			self.assertEqual(frappe._(SOURCE, lang="fr"), "Sonde, deuxième version")

	def test_a_translation_deleted_while_another_worker_rebuilds_the_dictionary_is_not_kept(self):
		with self.a_process():
			translation = self.translator_saves("Sonde de l'utilisateur")
			frappe.db.commit()
			self.says("Sonde de l'utilisateur")

			# Not committed yet, the others still see the row: that is the text the other worker puts in Redis.
			with (
				self.another_worker_reads_as_the_cache_is_cleared("Sonde de l'utilisateur"),
				as_role(TRANSLATOR),
			):
				frappe.delete_doc("Translation", translation.name)

			frappe.db.commit()
			self.says("Sonde du cache")

	def test_a_translation_added_while_another_worker_rebuilds_the_dictionary_is_not_kept(self):
		with self.a_process():
			self.says("Sonde du cache")

			# Not committed yet, the others do not see the row: the other worker puts the old text in Redis.
			with self.another_worker_reads_as_the_cache_is_cleared("Sonde du cache"):
				self.translator_saves("Sonde de l'utilisateur")

			frappe.db.commit()
			self.says("Sonde de l'utilisateur")

	def test_a_dictionary_made_across_the_commit_of_a_new_translation_is_not_kept(self):
		with self.a_process():
			self.says("Sonde du cache")

			# The other worker read the database before the commit and writes the dictionary after it.
			with self.another_worker_reads_as_the_cache_is_cleared("Sonde du cache", commit_meanwhile=True):
				self.translator_saves("Sonde de l'utilisateur")

			self.says("Sonde de l'utilisateur")

	def test_a_dictionary_made_across_the_commit_of_a_deleted_translation_is_not_kept(self):
		with self.a_process():
			translation = self.translator_saves("Sonde de l'utilisateur")
			frappe.db.commit()
			self.says("Sonde de l'utilisateur")

			with (
				self.another_worker_reads_as_the_cache_is_cleared(
					"Sonde de l'utilisateur", commit_meanwhile=True
				),
				as_role(TRANSLATOR),
			):
				frappe.delete_doc("Translation", translation.name)

			self.says("Sonde du cache")

	# ------------------------------------------------------------------------ the ways the cache is cleared

	def test_a_mo_file_compiled_is_seen_once_the_translation_cache_is_cleared(self):
		with self.a_process():
			write_po_catalogue(self.po_dir, "fr", {SOURCE: "Sonde, version un"})
			_compile_translation(APP, "fr", force=True)
			self.says("Sonde, version un")

			write_po_catalogue(self.po_dir, "fr", {SOURCE: "Sonde, version deux"})
			_compile_translation(APP, "fr", force=True)
			# Nothing told the cache: the `.mo` is read once and kept until the cache is cleared, as before.
			self.says("Sonde, version un")

			frappe.translate.clear_cache()
			self.says("Sonde, version deux")

	def test_clear_cache_of_frappe_reaches_the_next_request(self):
		with self.a_process():
			self.says("Sonde du cache")
			self.write_catalogues(fr={SOURCE: "Sonde, deuxième version"})
			self.says("Sonde du cache")
			frappe.clear_cache()
			self.says("Sonde, deuxième version")

	def test_the_bench_command_clear_cache_reaches_a_process_that_held_the_dictionary(self):
		with self.a_process():
			self.says("Sonde du cache")
			self.write_catalogues(fr={SOURCE: "Sonde, deuxième version"})
			self.says("Sonde du cache")
			command = subprocess.run(
				["bench", "--site", frappe.local.site, "clear-cache"],
				cwd=os.path.dirname(os.path.dirname(os.path.abspath(frappe.get_site_path()))),  # the bench
				# the command runs with the bench's own apps, whatever copy of an app this run reads
				env={name: value for name, value in os.environ.items() if name != "PYTHONPATH"},
				capture_output=True,
				text=True,
				timeout=240,
			)
			self.assertEqual(command.returncode, 0, command.stderr[-1500:])
			self.says("Sonde, deuxième version")

	def test_a_redis_that_lost_the_key_is_rebuilt_without_error(self):
		with self.a_process(), self.watching_redis() as seen:
			self.says("Sonde du cache")
			frappe.cache.delete_value(MERGED_TRANSLATION_KEY)
			self.says("Sonde du cache")
			self.says("Sonde du cache")
		self.assertEqual(seen.fields.count("fr"), 2)  # the first request, and the one that found nothing

	# ------------------------------------------------------------------------ the token beside the dictionary

	def test_a_missing_token_is_made_again_and_the_dictionary_is_still_held_afterwards(self):
		with self.a_process(), self.watching_redis() as seen:
			self.says("Sonde du cache")
			frappe.cache.hdel(MERGED_TRANSLATION_KEY, frappe.translate.process_token_field("fr"))
			self.says("Sonde du cache")
			self.says("Sonde du cache")
		self.assertEqual(seen.fields.count("fr"), 2)

	def test_a_token_another_process_wrote_makes_the_process_read_the_dictionary_again(self):
		with self.a_process(), self.watching_redis() as seen:
			self.says("Sonde du cache")
			frappe.cache.hset(MERGED_TRANSLATION_KEY, frappe.translate.process_token_field("fr"), "another")
			self.says("Sonde du cache")
			self.says("Sonde du cache")
		self.assertEqual(seen.fields.count("fr"), 2)

	# ------------------------------------------------------------------------------- what callers get

	def test_the_boot_gets_a_copy_it_may_change(self):
		with self.a_process():
			self.request("fr")
			messages = frappe.translate.get_messages_for_boot()
			messages["Hello"] = "Changed by a boot hook"
			self.assertEqual(frappe._("Hello", lang="fr"), "Bonjour")
			self.says("Bonjour", source="Hello")
