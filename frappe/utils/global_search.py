# Copyright (c) 2021, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE

import json
import os
import re

import redis

import frappe
from frappe.model.document import get_controller
from frappe.utils import cint, strip_html_tags
from frappe.utils.data import cstr
from frappe.utils.html_utils import unescape_html

HTML_TAGS_PATTERN = re.compile(r"(?s)<[\s]*(script|style).*?</\1>")
SQLITE_LEGACY_PARAMETER_LIMIT = 999
GLOBAL_SEARCH_COLUMN_COUNT = 6


def setup_global_search_table():
	"""
	Creates __global_search table
	:return:
	"""
	frappe.db.create_global_search_table()


def reset():
	"""
	Deletes all data in __global_search
	:return:
	"""
	frappe.db.delete("__global_search")


def get_doctypes_with_global_search(with_child_tables=True):
	"""
	Return doctypes with global search fields
	:param with_child_tables:
	:return:
	"""

	def _get():
		global_search_doctypes = []
		filters = {}
		if not with_child_tables:
			filters = {"istable": ["!=", 1], "issingle": ["!=", 1]}
		for d in frappe.get_all("DocType", fields=["name", "module"], filters=filters):
			meta = frappe.get_meta(d.name)
			if len(meta.get_global_search_fields()) > 0:
				global_search_doctypes.append(d)

		installed_apps = frappe.get_installed_apps()
		module_app = frappe.local.module_app

		doctypes = [
			d.name
			for d in global_search_doctypes
			if module_app.get(frappe.scrub(d.module)) and module_app[frappe.scrub(d.module)] in installed_apps
		]

		return doctypes

	return frappe.cache.get_value("doctypes_with_global_search", _get)


def rebuild_for_doctype(doctype):
	"""
	Rebuild entries of doctype's documents in __global_search on change of
	searchable fields
	:param doctype: Doctype
	"""
	if frappe.local.conf.get("disable_global_search"):
		return

	def _get_filters():
		filters = frappe._dict({"docstatus": ["!=", 2]})
		if meta.has_field("enabled"):
			filters.enabled = 1
		if meta.has_field("disabled"):
			filters.disabled = 0

		return filters

	meta = frappe.get_meta(doctype)

	if cint(meta.issingle) == 1:
		return

	if cint(meta.istable) == 1:
		parent_doctypes = frappe.get_all(
			"DocField",
			fields="parent",
			filters={"fieldtype": ["in", frappe.model.table_fields], "options": doctype},
		)
		for p in parent_doctypes:
			rebuild_for_doctype(p.parent)

		return

	# Delete records
	delete_global_search_records_for_doctype(doctype)

	parent_search_fields = meta.get_global_search_fields()
	fieldnames = get_selected_fields(meta, parent_search_fields)

	# Get all records from parent doctype table
	all_records = frappe.get_all(doctype, fields=fieldnames, filters=_get_filters())

	# Children data
	all_children, child_search_fields = get_children_data(doctype, meta)
	all_contents = []

	for doc in all_records:
		content = []
		for field in parent_search_fields:
			value = doc.get(field.fieldname)
			if value:
				content.append(get_formatted_value(value, field))

		# get children data
		for child_doctype, records in all_children.get(doc.name, {}).items():
			for field in child_search_fields.get(child_doctype):
				for r in records:
					if r.get(field.fieldname):
						content.append(get_formatted_value(r.get(field.fieldname), field))

		if content:
			# if doctype published in website, push title, route etc.
			published = 0
			title, route = "", ""
			try:
				if hasattr(get_controller(doctype), "is_website_published") and meta.allow_guest_to_view:
					d = frappe.get_doc(doctype, doc.name)
					published = 1 if d.is_website_published() else 0
					title = d.get_title()
					route = d.get("route")
			except ImportError:
				# some doctypes has been deleted via future patch, hence controller does not exists
				pass

			all_contents.append(
				{
					"doctype": frappe.db.escape(doctype),
					"name": frappe.db.escape(doc.name),
					"content": frappe.db.escape(" ||| ".join(content or "")),
					"published": published,
					"title": frappe.db.escape((title or "")[: int(frappe.db.VARCHAR_LEN)]),
					"route": frappe.db.escape((route or "")[: int(frappe.db.VARCHAR_LEN)]),
				}
			)
	if all_contents:
		insert_values_for_multiple_docs(all_contents)


def delete_global_search_records_for_doctype(doctype):
	frappe.db.delete("__global_search", {"doctype": doctype})


def get_selected_fields(meta, global_search_fields):
	fieldnames = [df.fieldname for df in global_search_fields]
	if meta.istable == 1:
		fieldnames.append("parent")
	elif "name" not in fieldnames:
		fieldnames.append("name")

	if meta.has_field("is_website_published"):
		fieldnames.append("is_website_published")

	return fieldnames


def get_children_data(doctype, meta):
	"""
	Get all records from all the child tables of a doctype

	all_children = {
	        "parent1": {
	                "child_doctype1": [
	                        {
	                                "field1": val1,
	                                "field2": val2
	                        }
	                ]
	        }
	}

	"""
	all_children = frappe._dict()
	child_search_fields = frappe._dict()

	for child in meta.get_table_fields():
		child_meta = frappe.get_meta(child.options)
		search_fields = child_meta.get_global_search_fields()
		if search_fields:
			child_search_fields.setdefault(child.options, search_fields)
			child_fieldnames = get_selected_fields(child_meta, search_fields)
			child_records = frappe.get_all(
				child.options,
				fields=child_fieldnames,
				filters={"docstatus": ["!=", 2], "parenttype": doctype},
			)

			for record in child_records:
				all_children.setdefault(record.parent, frappe._dict()).setdefault(child.options, []).append(
					record
				)

	return all_children, child_search_fields


def insert_values_for_multiple_docs(all_contents):
	values = [
		"({doctype}, {name}, {content}, {published}, {title}, {route})".format(**content)
		for content in all_contents
	]
	batch_size = 50000
	for i in range(0, len(values), batch_size):
		batch_values = values[i : i + batch_size]
		# ignoring duplicate keys for doctype_name
		frappe.db.multisql(
			{
				"mariadb": """INSERT INTO `__global_search`
				(doctype, name, content, published, title, route)
				VALUES {}
				ON DUPLICATE KEY UPDATE
					content=VALUE(content),
					published=VALUE(published),
					title=VALUE(title),
					route=VALUE(route)
				""".format(", ".join(batch_values)),
				"postgres": """INSERT INTO `__global_search`
				(doctype, name, content, published, title, route)
				VALUES {}
				ON CONFLICT("name", "doctype") DO NOTHING""".format(", ".join(batch_values)),
				"sqlite": """INSERT OR IGNORE INTO `__global_search`
				(doctype, name, content, published, title, route)
				VALUES {} """.format(", ".join(batch_values)),
			}
		)


def update_global_search(doc):
	"""
	Add values marked with `in_global_search` to
	`global_search_queue` from given doc
	:param doc: Document to be added to global search
	"""
	if frappe.local.conf.get("disable_global_search"):
		return

	if doc.docstatus > 1 or (doc.meta.has_field("enabled") and not doc.get("enabled")) or doc.get("disabled"):
		return

	content = [
		get_formatted_value(doc.get(field.fieldname), field)
		for field in doc.meta.get_global_search_fields()
		if doc.get(field.fieldname) and field.fieldtype not in frappe.model.table_fields
	]

	# Get children
	for child in doc.meta.get_table_fields():
		for d in doc.get(child.fieldname):
			if d.parent == doc.name:
				content.extend(
					get_formatted_value(d.get(field.fieldname), field)
					for field in d.meta.get_global_search_fields()
					if d.get(field.fieldname)
				)
	if content:
		published = 0
		if hasattr(doc, "is_website_published") and doc.meta.allow_guest_to_view:
			published = 1 if doc.is_website_published() else 0

		title = (cstr(doc.get_title()) or "")[: int(frappe.db.VARCHAR_LEN)]
		route = doc.get("route") if doc else ""

		value = dict(
			doctype=doc.doctype,
			name=doc.name,
			content=" ||| ".join(content or ""),
			published=published,
			title=title,
			route=route,
		)

		sync_value_in_queue(value)


def update_global_search_for_all_web_pages():
	if frappe.conf.get("disable_global_search"):
		return

	print("Update global search for all web pages...")
	routes_to_index = get_routes_to_index()
	for route in routes_to_index:
		add_route_to_global_search(route)
	sync_global_search()


def get_routes_to_index():
	apps = frappe.get_installed_apps()

	routes_to_index = []
	for app in apps:
		base = frappe.get_app_path(app, "www")
		path_to_index = frappe.get_app_path(app, "www")

		for dirpath, _, filenames in os.walk(path_to_index, topdown=True):
			for f in filenames:
				if f.endswith((".md", ".html")):
					filepath = os.path.join(dirpath, f)

					route = os.path.relpath(filepath, base)
					route = route.split(".", 1)[0]

					if route.endswith("index"):
						route = route.rsplit("index", 1)[0]

					routes_to_index.append(route)

	return routes_to_index


def add_route_to_global_search(route):
	from bs4 import BeautifulSoup

	from frappe.utils import set_request
	from frappe.website.serve import get_response_content

	frappe.set_user("Guest")
	frappe.local.no_cache = True

	try:
		set_request(method="GET", path=route)
		content = get_response_content(route)
		soup = BeautifulSoup(content, "html.parser")
		page_content = soup.find(class_="page_content")
		text_content = page_content.text if page_content else ""
		title = soup.title.text.strip() if soup.title else route

		value = dict(
			doctype="Static Web Page",
			name=route,
			content=text_content,
			published=1,
			title=title,
			route=route,
		)
		sync_value_in_queue(value)
	except Exception:
		pass

	frappe.set_user("Administrator")


def get_formatted_value(value, field):
	"""
	Prepare field from raw data
	:param value:
	:param field:
	:return:
	"""

	if getattr(field, "fieldtype", None) in ["Text", "Text Editor"]:
		value = unescape_html(frappe.safe_decode(value))
		value = HTML_TAGS_PATTERN.subn("", str(value))[0]
		value = " ".join(value.split())
	return field.label + " : " + strip_html_tags(str(value))


def sync_global_search():
	"""
	Inserts / updates values from `global_search_queue` to __global_search.
	This is called via job scheduler
	:param flags:
	:return:
	"""
	from itertools import islice

	def get_search_queue_item_generator():
		while value := frappe.cache.rpop("global_search_queue"):
			yield value

	item_generator = get_search_queue_item_generator()
	while search_items := tuple(islice(item_generator, 1000)):
		values = _get_deduped_search_item_values(search_items)
		sync_values(values)


def _get_deduped_search_item_values(items):
	from collections import OrderedDict

	values_dict = OrderedDict()
	for item in items:
		item_json = item.decode("utf-8")
		item_dict = json.loads(item_json)
		key = (item_dict["doctype"], item_dict["name"])
		values_dict[key] = tuple(item_dict.values())

	return values_dict.values()


def sync_values(values: list):
	from pypika import Tuple
	from pypika.terms import Values

	GlobalSearch = frappe.qb.Table("__global_search")
	conflict_fields = ["content", "published", "title", "route"]

	if frappe.db.db_type == "sqlite":
		values = list(values)
		# Each key uses two bound parameters. Keep batches below SQLite's legacy
		# limit of 999 parameters while avoiding one DELETE query per search item.
		for batch in frappe.utils.create_batch(values, 400):
			keys = [(value[0], value[1]) for value in batch]
			(
				frappe.qb.from_(GlobalSearch)
				.delete()
				.where(Tuple(GlobalSearch.doctype, GlobalSearch.name).isin(keys))
			).run()
		insert_batch_size = SQLITE_LEGACY_PARAMETER_LIMIT // GLOBAL_SEARCH_COLUMN_COUNT
		for batch in frappe.utils.create_batch(values, insert_batch_size):
			(frappe.qb.into(GlobalSearch).columns(["doctype", "name", *conflict_fields]).insert(*batch)).run()
		return

	query = frappe.qb.into(GlobalSearch).columns(["doctype", "name", *conflict_fields]).insert(*values)

	if frappe.db.db_type == "postgres":
		query = query.on_conflict(GlobalSearch.doctype, GlobalSearch.name)

	for field in conflict_fields:
		if frappe.db.db_type == "mariadb":
			query = query.on_duplicate_key_update(GlobalSearch[field], Values(field))
		elif frappe.db.db_type == "postgres":
			query = query.do_update(GlobalSearch[field])
		else:
			raise NotImplementedError

	query.run()


def sync_value_in_queue(value):
	try:
		# append to search queue if connected
		frappe.cache.lpush("global_search_queue", json.dumps(value))
	except redis.exceptions.ConnectionError:
		# not connected, sync directly
		assert not frappe.flags.in_test, "Should not fail silently in tests"
		sync_value(value)


def sync_value(value: dict):
	"""
	Sync a given document to global search
	:param value: dict of { doctype, name, content, published, title, route }
	"""

	if frappe.db.db_type == "sqlite":
		sync_values(
			[
				(
					value["doctype"],
					value["name"],
					value["content"],
					value["published"],
					value["title"],
					value["route"],
				)
			]
		)
		return

	frappe.db.multisql(
		{
			"mariadb": """INSERT INTO `__global_search`
			(`doctype`, `name`, `content`, `published`, `title`, `route`)
			VALUES (%(doctype)s, %(name)s, %(content)s, %(published)s, %(title)s, %(route)s)
			ON DUPLICATE key UPDATE
				`content`=%(content)s,
				`published`=%(published)s,
				`title`=%(title)s,
				`route`=%(route)s
		""",
			"postgres": """INSERT INTO `__global_search`
			(`doctype`, `name`, `content`, `published`, `title`, `route`)
			VALUES (%(doctype)s, %(name)s, %(content)s, %(published)s, %(title)s, %(route)s)
			ON CONFLICT("doctype", "name") DO UPDATE SET
				`content`=%(content)s,
				`published`=%(published)s,
				`title`=%(title)s,
				`route`=%(route)s
		""",
		},
		value,
	)


def delete_for_document(doc):
	"""
	Delete the __global_search entry of a document that has
	been deleted
	:param doc: Deleted document
	"""
	# //// Neoffice — upstream deletes the row here, in the transaction of the caller:
	# //// `frappe.db.delete("__global_search", {"doctype": doc.doctype, "name": doc.name})`. MariaDB (10.11 to 12.1) stops,
	# //// `fts0fts.cc`, `result != FTS_INVALID`, when a transaction deletes a row of an InnoDB table that has a full-text
	# //// index, goes back to a savepoint, then writes that row again: a document deleted twice around a savepoint left every
	# //// site of the server without a database for 40 s (maintenance#3784). The row goes once the deletion is committed, in a
	# //// transaction of its own, which no savepoint of the caller reaches. Remove when MariaDB is mended.
	frappe.db.__dict__.setdefault("_search_rows_to_drop", []).append((doc.doctype, doc.name))
	frappe.db.after_commit.add(_drop_search_rows_of_deleted_documents)


# //// Neoffice — added functions (maintenance#1893), run daily (hooks.py, daily_maintenance) and by the
# //// patch v15_0.neoffice_global_search_prune. Upstream removes a row of __global_search only through
# //// delete_doc(), so the index keeps the documents a bulk delete removed (Log Settings' clean-up of the
# //// logs, ERPNext's Transaction Deletion Record), the ones a rolled-back request had queued
# //// (sync_value_in_queue pushes to Redis before the commit) or deleted before the 15-minute sync, and
# //// the doctypes that index nothing any more: 2.7 M of the 3.7 M rows of osiris pointed to no document.
# //// Remove if upstream cleans its index.
def doctype_indexed(doctype: str) -> bool:
	"""Whether the documents of the doctype have a row in __global_search (Meta.get_global_search_fields)."""
	if not frappe.db.exists("DocType", doctype):
		return False
	return bool(frappe.get_meta(doctype).get_global_search_fields())


def prune_global_search(doctypes: list[str] | None = None):
	"""Remove the rows of __global_search no search returns: those of a doctype that indexes nothing, and
	those whose document no longer exists. `doctypes` limits it to these doctypes."""
	if frappe.local.conf.get("disable_global_search"):
		return
	if doctypes is None:
		doctypes = frappe.db.sql_list("select distinct doctype from `__global_search`")
	for doctype in doctypes:
		if doctype == "Static Web Page":
			# The routes of add_route_to_global_search(), no document behind them
			continue
		try:
			indexed = doctype_indexed(doctype)
			meta = frappe.get_meta(doctype) if indexed else None
		except Exception:
			frappe.log_error("Global search prune skipped a doctype", f"{doctype}\n{frappe.get_traceback()}")
			continue
		if not indexed:
			_delete_search_rows(doctype)
		elif not (meta.issingle or meta.is_virtual):
			_delete_search_rows(doctype, _missing_documents(doctype))


def _missing_documents(doctype: str) -> list[str]:
	"""The names in the index of the doctype that have no document."""
	names = frappe.db.sql_list("select name from `__global_search` where doctype = %s", doctype)
	missing = []
	for i in range(0, len(names), 1000):
		chunk = names[i : i + 1000]
		# Compared case-blind, as the database compares names
		existing = {
			cstr(n).casefold() for n in frappe.get_all(doctype, filters={"name": ("in", chunk)}, pluck="name")
		}
		missing.extend(n for n in chunk if cstr(n).casefold() not in existing)
	return missing


def _delete_search_rows(doctype: str, names: list[str] | None = None):
	"""Delete the rows of the doctype (all of them, or those of `names`), committed by batches of 1000."""
	if names is None:
		names = frappe.db.sql_list("select name from `__global_search` where doctype = %s", doctype)
	for i in range(0, len(names), 1000):
		frappe.db.delete("__global_search", {"doctype": doctype, "name": ("in", names[i : i + 1000])})
		frappe.db.commit()


# //// Neoffice — added function, see delete_for_document()
def _drop_search_rows_of_deleted_documents():
	"""Queued once per deleted document: the first call takes them all, and the others find nothing. A document that is
	there after all (a deletion taken back at a savepoint, a name used again) keeps its row. It writes, and commits, only
	when the index holds one of them: most kinds of documents are not in it, and whoever runs this queue by hand inside a
	savepoint would lose it to a commit made for nothing."""
	gone = {}
	for doctype, name in frappe.db.__dict__.pop("_search_rows_to_drop", ()):
		gone.setdefault(doctype, []).append(name)
	for doctype, names in gone.items():
		try:
			# //// Neoffice — looked for first: no row, no commit (maintenance#3784)
			indexed = frappe.db.sql_list(
				"select name from `__global_search` where doctype = %s and name in %s",
				(doctype, [str(name) for name in names]),
			)
			_delete_search_rows(doctype, [name for name in indexed if not frappe.db.exists(doctype, name)])
		except Exception:
			# the deletion itself is committed: its caller is not told of a search row, which the daily prune takes
			frappe.log_error(f"Search rows of deleted documents left: {doctype}", defer_insert=True)


# //// Neoffice — the entity doctypes of the search (5ca9112574 / 599cca5304 / cfaa702efe), shown
# //// before the transactional ones; a module constant since maintenance#822, which also gives
# //// them a pool of their own in search().
# Entity doctypes shown first — these are the "who/what" that users
# care about most. Transactional doctypes come after.
ENTITY_PRIORITY = [
	"Item", "Customer", "Supplier", "Contact", "Employee", "Lead",
	"Address", "User", "Voice Note", "Document Scan", "Archived Document",
]


# //// Neoffice — every word goes into MATCH ... AGAINST ('+word*' IN BOOLEAN MODE) (query_builder/custom.py),
# //// escaped for SQL but not for the boolean parser: « (test) », « <img », « %%%% » or a lone « - » were a
# //// syntax error (1064) for every caller, the search page included (maintenance#1892). The operators that need
# //// balancing or never belong in a name ( ) " * ~ < > go; any other mark stays only between two word
# //// characters (SINV-2026-0001, info@example.com). Remove if upstream sanitises the boolean query.
BOOLEAN_ONLY = re.compile(r'[()"*~<>]')
LONE_MARKS = re.compile(r"(?<!\w)[^\w\s]+|[^\w\s]+(?!\w)")


def search_words(text: str) -> str:
	"""The text a boolean full-text query can take: operators without a word around them removed."""
	return " ".join(LONE_MARKS.sub(" ", BOOLEAN_ONLY.sub(" ", text or "")).split())


@frappe.whitelist()
def search(text: str, start: int = 0, limit: int = 20, doctype: str = ""):
	"""
	Search for given text in __global_search
	:param text: phrase to be searched
	:param start: start results at, default 0
	:param limit: number of results to return, default 20
	:return: Array of result objects
	"""
	from frappe.desk.doctype.global_search_settings.global_search_settings import (
		get_doctypes_for_global_search,
	)
	from frappe.query_builder.functions import Match

	results = []
	sorted_results = []

	can_read = set(frappe.get_user().get_can_read())
	allowed_doctypes = [d for d in get_doctypes_for_global_search() if d in can_read]
	if not allowed_doctypes or (doctype and doctype not in allowed_doctypes):
		return []

	for word in set(text.split("&")):
		# //// Neoffice — upstream: `word = word.strip()`; see the marker on search_words() (maintenance#1892).
		word = search_words(word)
		if not word:
			continue

		global_search = frappe.qb.Table("__global_search")
		rank = Match(global_search.content).Against(word)
		query = (
			frappe.qb.from_(global_search)
			.select(global_search.doctype, global_search.name, global_search.content, rank.as_("rank"))
			.where(rank)
			.orderby("rank", order=frappe.qb.desc)
			# //// Neoffice — upstream: `.limit(limit)`. Widened to at least 100 rows by e9da79644d so the
			# //// per-doctype diversification below has a pool to draw from — see the block marker there.
			.limit(max(cint(limit), 100))
		)

		if doctype:
			query = query.where(global_search.doctype == doctype)
		else:
			query = query.where(global_search.doctype.isin(allowed_doctypes))

		if cint(start) > 0:
			query = query.offset(start)

		result = query.run(as_dict=True)

		# //// Neoffice — the entities rank below their own documents: a customer named in 257
		# //// invoices had them fill the pool above, and the customer itself never reached the
		# //// per-doctype diversification below - searching a customer's name did not find the
		# //// customer (maintenance#822, search R4). A second, small pool of entities only.
		if not doctype and not cint(start):
			entities = [dt for dt in ENTITY_PRIORITY if dt in allowed_doctypes]
			if entities:
				seen = {(r.doctype, r.name) for r in result}
				extra = (
					frappe.qb.from_(global_search)
					.select(global_search.doctype, global_search.name, global_search.content, rank.as_("rank"))
					.where(rank)
					.where(global_search.doctype.isin(entities))
					.orderby("rank", order=frappe.qb.desc)
					.limit(20)
				).run(as_dict=True)
				result.extend(r for r in extra if (r.doctype, r.name) not in seen)

		results.extend(result)

	# //// Neoffice ▼▼▼ — upstream sorts the fulltext hits by the order of the doctypes in Global Search
	# //// Settings, then by rank (sort_search_results), without a quota. Three of our commits replaced
	# //// it, all for the Awesome Bar V2:
	# ////   • b6f135ea30 (2026-04-02 "improve Awesome Bar with direct document navigation and
	# ////     smarter results"): a `name LIKE` fallback when fulltext returns nothing, so a typed
	# ////     document number still finds its document;
	# ////   • e9da79644d (2026-04-02 "diversify global search results and support item code
	# ////     lookup"): take the top N PER doctype instead of the top N overall — high-volume
	# ////     doctypes (Sales Invoice) were drowning out Customer/Contact/Item;
	# ////   • 5ca9112574 (2026-04-02 "prioritize entity doctypes over transactional") + 599cca5304
	# ////     (Document Scan) + cfaa702efe (Archived Document): a fixed ENTITY_PRIORITY order, so
	# ////     the result order stops depending on the iteration order of a Python set.
	# //// The `.limit(max(cint(limit), 100))` above belongs to the same work (e9da79644d): the SQL
	# //// pool has to be wider than the page size for the per-doctype quota to have anything to
	# //// choose from. ▲▲▲ block ends at `return sorted_results`.
	# Fallback: search by document name if fulltext returned nothing
	if not results and text.strip():
		global_search = frappe.qb.Table("__global_search")
		# Escape LIKE wildcards in user input
		safe_text = text.strip().replace("%", "\\%").replace("_", "\\_")
		name_query = (
			frappe.qb.from_(global_search)
			.select(global_search.doctype, global_search.name, global_search.content)
			.where(global_search.name.like(f"%{safe_text}%"))
			.where(global_search.doctype.isin(allowed_doctypes))
			.orderby(global_search.name)
			.limit(cint(limit))
		)
		if cint(start) > 0:
			name_query = name_query.offset(cint(start))

		name_results = name_query.run(as_dict=True)
		for r in name_results:
			r.rank = 1.0
		results.extend(name_results)

	# Diversify results: take top N per doctype to ensure variety
	# Without this, high-volume doctypes (Sales Invoice) drown out
	# important entity types (Customer, Contact)
	from collections import defaultdict

	grouped = defaultdict(list)
	for r in results:
		if r.rank > 0.0:
			grouped[r.doctype].append(r)

	# //// Neoffice — removed the inline ENTITY_PRIORITY list that used to sit here (3f8553f719
	# //// "fix(search): a customer is found by its name..."): promoted to the module constant
	# //// above so search() can also draw its own entity pool from it — see the block marker there.
	# //// Neoffice — the doctypes that are no entity follow the order of Global Search Settings, as upstream orders
	# //// them all since 16.69 (sort_search_results below, which this function does not call); until then: by name.
	def doctype_sort_key(dt):
		if dt in ENTITY_PRIORITY:
			return (0, ENTITY_PRIORITY.index(dt))
		return (1, allowed_doctypes.index(dt))

	ordered_doctypes = sorted(grouped.keys(), key=doctype_sort_key)

	max_per_doctype = max(5, cint(limit) // max(len(grouped), 1))
	sorted_results = []

	for dt in ordered_doctypes:
		doctype_results = grouped[dt]
		doctype_results.sort(key=lambda x: x.get("rank", 0), reverse=True)
		# //// Neoffice — upstream 16 loads each hit, gives it its image and title and keeps it only if the
		# //// reader may read it; kept inside our quota, which counts the permitted hits only.
		kept = 0
		for r in doctype_results:
			if kept >= max_per_doctype:
				break
			try:
				meta = frappe.get_meta(r.doctype)
				doc = frappe.get_lazy_doc(r.doctype, r.name)
				if meta.image_field:
					r.image = doc.get(meta.image_field)
				if meta.title_field:
					r.title = doc.get(meta.title_field)
				if frappe.has_permission(r.doctype, doc=doc):
					sorted_results.append(r)
					kept += 1  # //// Neoffice — our quota, see above
			except Exception:
				frappe.clear_messages()

	return sorted_results


def sort_search_results(results: list, doctypes: list[str]) -> list:
	"""Order hits by the DocType priority from Global Search Settings, then by relevance."""
	priority = {doctype: idx for idx, doctype in enumerate(doctypes)}
	return sorted(results, key=lambda r: (priority[r.doctype], -r.rank))


WEB_SEARCH_MAX_SEGMENTS = 5
WEB_SEARCH_MAX_LIMIT = 100
WEB_SEARCH_MAX_TEXT_LENGTH = 1000


@frappe.whitelist(allow_guest=True)  # nosemgrep
def web_search(text: str, scope: str | None = None, start: int = 0, limit: int = 20):
	"""
	Search for given text in __global_search where published = 1
	:param text: phrase to be searched
	:param scope: search only in this route, for e.g /docs
	:param start: start results at, default 0
	:param limit: number of results to return, default 20
	:return: Array of result objects
	"""

	limit = max(0, min(cint(limit), WEB_SEARCH_MAX_LIMIT))
	start = max(0, cint(start))
	text = (text or "")[:WEB_SEARCH_MAX_TEXT_LENGTH]

	from frappe.query_builder.custom import build_fts5_prefix_query

	results = []
	texts = list(dict.fromkeys(t for t in text.split("&") if t.strip()))[:WEB_SEARCH_MAX_SEGMENTS]
	for search_text in texts:
		common_query = """ SELECT `doctype`, `name`, `content`, `title`, `route`
			FROM `__global_search`
			WHERE {conditions}
			LIMIT %(limit)s OFFSET %(start)s"""

		scope_condition = "`route` like %(scope)s AND " if scope else ""
		published_condition = "`published` = 1 AND "
		base_conditions = " ".join([published_condition, scope_condition])
		mariadb_conditions = postgres_conditions = sqlite_conditions = base_conditions

		# https://mariadb.com/kb/en/library/full-text-index-overview/#in-boolean-mode
		mariadb_conditions += "MATCH(`content`) AGAINST ({} IN BOOLEAN MODE)".format(
			frappe.db.escape("+" + search_text + "*")
		)
		postgres_conditions += f'TO_TSVECTOR("content") @@ PLAINTO_TSQUERY({frappe.db.escape(search_text)})'
		sqlite_conditions += "`content` MATCH %(sqlite_search_query)s"

		values = {
			"scope": "".join([scope, "%"]) if scope else "",
			"limit": limit,
			"start": start,
			"sqlite_search_query": build_fts5_prefix_query(search_text),
		}

		result = frappe.db.multisql(
			{
				"mariadb": common_query.format(conditions=mariadb_conditions),
				"postgres": common_query.format(conditions=postgres_conditions),
				"sqlite": common_query.format(conditions=sqlite_conditions),
			},
			values=values,
			as_dict=True,
		)
		tmp_result = []
		for i in result:
			if i in results or not results:
				tmp_result.append(i)
		results += tmp_result

	# chart of accounts -> {chart, of, accounts}
	# titles that match the most of these words will have high relevance
	words = set(get_distinct_words(text))
	for r in results:
		title_words = set(get_distinct_words(r.title))
		words_match = len(words.intersection(title_words))
		r.relevance = words_match

	results = sorted(results, key=lambda x: x.relevance, reverse=True)
	return results[:WEB_SEARCH_MAX_LIMIT]


def get_distinct_words(text):
	text = text.replace('"', "")
	text = text.replace("'", "")
	return [w.strip().lower() for w in text.split(" ")]
