# Copyright (c) 2015, Frappe Technologies and contributors
# License: MIT. See LICENSE

import frappe
from frappe.model.document import Document
# //// Neoffice — `cleared_field`: the marker that `forget_user_translations` changes (see below).
from frappe.translate import MERGED_TRANSLATION_KEY, USER_TRANSLATION_KEY, cleared_field
from frappe.utils import sanitize_html


class Translation(Document):
	# begin: auto-generated types
	# This code is auto-generated. Do not modify anything in this block.

	from typing import TYPE_CHECKING

	if TYPE_CHECKING:
		from frappe.types import DF

		context: DF.Data | None
		contributed: DF.Check
		contribution_docname: DF.Data | None
		contribution_status: DF.Literal["", "Pending", "Verified", "Rejected"]
		language: DF.Link
		source_text: DF.Code
		translated_text: DF.Code
	# end: auto-generated types

	def validate(self):
		self.translated_text = sanitize_html(self.translated_text)

	def on_update(self):
		clear_user_translation_cache(self.language)
		if self.has_value_changed("language") and (doc_before_save := self.get_doc_before_save()):
			clear_user_translation_cache(doc_before_save.language)

	def on_trash(self):
		clear_user_translation_cache(self.language)


def clear_user_translation_cache(lang):
	forget_user_translations(lang)
	# //// Neoffice — the two dictionaries are forgotten a second time, once the change is committed. Upstream
	# forgets them only here, before the commit: a request of another worker that comes in between rebuilds them from
	# a database that does not show the change yet (a row just deleted is still there, a row just added is not) and
	# puts the old text back in Redis, where it stays until the next full clear. Remove when upstream clears these
	# two keys after the commit too.
	frappe.db.after_commit.add(lambda: forget_user_translations(lang))


# //// Neoffice — the two `hdel` of the function above, kept apart so that they can run again after the commit. The
# //// marker changes first: a rebuild that read the database before the change and writes the dictionary after the
# //// `hdel` finds that it changed (see `frappe.translate._merged_translations`) and takes its dictionary out again.
def forget_user_translations(lang):
	frappe.cache.hset(MERGED_TRANSLATION_KEY, cleared_field(lang), frappe.generate_hash(length=16))
	frappe.cache.hdel(USER_TRANSLATION_KEY, lang)
	frappe.cache.hdel(MERGED_TRANSLATION_KEY, lang)
