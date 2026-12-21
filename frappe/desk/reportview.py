# Copyright (c) 2015, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE

"""build query for doclistview and return results"""

import json
# //// Neoffice — `os` and `make_xlsx` for our tail-of-file endpoints (export_query: bd41f1e7a5 "Update neov2",
# //// e5382efca3 2025-03-18 "Fix bug export"); `re`, `frappe` and `cint` come with upstream's own imports.
import os
import re
from collections import deque
from functools import lru_cache
from typing import Any

import frappe
import frappe.permissions
from frappe import _
from frappe.core.doctype.access_log.access_log import make_access_log
from frappe.desk.link_title import get_report_link_titles, send_link_titles
from frappe.model import child_table_fields, default_fields, get_permitted_fields, optional_fields
from frappe.model.document import get_controller
from frappe.model.qb_query import DatabaseQuery
from frappe.model.utils import is_virtual_doctype
from frappe.utils import add_user_info, cint, format_duration
from frappe.utils.data import sbool
from frappe.utils.xlsxutils import make_xlsx  # //// Neoffice — see the marker above `import os`

DISALLOWED_PARAMS = ("cmd", "data", "ignore_permissions", "view", "user", "csrf_token", "join")
SUPPORTED_AGGREGATE_FUNCTIONS = ("count", "sum", "avg")
DEFAULT_AGGREGATE_FIELDNAME = "_aggregate_column"
_FIELDNAME_RE = re.compile(r"^[a-zA-Z0-9_]+$")


@frappe.whitelist()
@frappe.read_only()
def get():
	args = get_form_params()
	with_link_titles = sbool(args.pop("with_link_titles", False))

	# If virtual doctype, get data from controller get_list method
	if is_virtual_doctype(args.doctype):
		controller = get_controller(args.doctype)
		data = compress(frappe.call(controller.get_list, args=args, **args))
	else:
		data = compress(execute(**args), args=args)

	if with_link_titles:
		send_compressed_link_titles(args, data)

	return data


def send_compressed_link_titles(args, data):
	"""Send the titles of the Link values in a `compress`ed result with the response."""
	# `compress` returns the rows untouched when there are none, and reduces a child table
	# field to its bare fieldname, so pair the requested fields back up with its key order.
	if not isinstance(data, dict):
		return
	field_info = {
		get_result_key(field, info): info
		for field, info in zip(args.fields, get_field_info(args.fields, args.doctype), strict=True)
	}
	columns = [field_info.get(key) for key in data["keys"]]
	send_link_titles(get_report_link_titles(columns, data["values"]))


@frappe.whitelist()
@frappe.read_only()
def get_list():
	args = get_form_params()

	if is_virtual_doctype(args.doctype):
		controller = get_controller(args.doctype)
		data = frappe.call(controller.get_list, args=args, **args)
	else:
		# uncompressed (refactored from frappe.model.db_query.get_list)
		data = execute(**args)

	return data


@frappe.whitelist()
@frappe.read_only()
def get_count() -> int | None:
	from frappe.query_builder.functions import Count

	args = get_form_params()

	if is_virtual_doctype(args.doctype):
		controller = get_controller(args.doctype)
		return frappe.call(controller.get_count, args=args, **args)

	args.distinct = sbool(args.distinct)
	args.limit = cint(args.limit)
	fieldname = f"`tab{args.doctype}`.name"
	args.order_by = None

	args.fields = [fieldname]
	partial_query = execute(**args, run=0)
	count_query = frappe.qb.from_(partial_query).select(Count("*"))

	# args.limit is specified to avoid getting accurate count.
	if not args.limit:
		return count_query.run()[0][0]

	count_sql, count_params = count_query.walk()

	# Count queries are notoriously unpredictable based on the type of filters used.
	# We should not attempt to fetch accurate count for 2 entire minutes! (default timeout)
	# Very short timeout is used to here to set an upper bound on damage a bad request can do.
	# Users can request accurate count by dropping limit from arguments.
	timeout_clause = "SET STATEMENT max_statement_time=1 FOR " if frappe.db.db_type == "mariadb" else ""

	try:
		count = frappe.db.sql(timeout_clause + count_sql, count_params)[0][0]
	except Exception as e:
		if frappe.db.is_statement_timeout(e):  # Skip fetching accurate count
			count = None
		else:
			raise

	if count == args.limit or count is None:
		frappe.local.response_headers.set("Cache-Control", "private,max-age=600,stale-while-revalidate=10800")

	return count


def execute(doctype, *args, **kwargs):
	return DatabaseQuery(doctype).execute(*args, **kwargs)


def get_form_params():
	"""parse GET request parameters."""
	data = frappe._dict(frappe.local.form_dict)
	clean_params(data)
	validate_args(data)
	# //// Neoffice — added. The views of a space (neoffice_theme's workspace tabs) are pills
	# //// above the list, and two of them on at once mean their UNION - the drafts OR the
	# //// invoices to be paid - which filters joined by AND cannot say. The list sends the
	# //// keys of those views (`neo_views`, see frappe.neo_list_args in base_list.js) and the
	# //// app that declared them adds the matching filters, rebuilt on the server from its own
	# //// declarations, never from SQL or filters the browser sent. Every reader of this
	# //// function gets it: the rows, the count, the export. Popped either way, so that a site
	# //// without the hook ignores it: DatabaseQuery.execute() takes no such argument.
	if neo_views := data.pop("neo_views", None):
		for method in frappe.get_hooks("neo_list_views"):
			frappe.get_attr(method)(data, neo_views)
	return data


def validate_args(data):
	parse_json(data)
	setup_group_by(data)

	validate_fields(data)
	if data.filters:
		validate_filters(data, data.filters)
	if data.or_filters:
		validate_filters(data, data.or_filters)
	# //// Neoffice — a filter on a field the user may not read is refused where an app asks (check_filters_permlevel)
	for filters in (data.filters, data.or_filters):
		if filters:
			check_filters_permlevel(data, filters)

	data.strict = None

	return data


def validate_fields(data):
	wildcard = update_wildcard_field_param(data)

	# //// Neoffice — added (6d9d979e62, 2024-09-25 "Update reportview.py"): the allow-list of
	# //// pseudo-fields the report view may request even though no DocField backs them. Only
	# //// `_comment_count` so far — see the marker on the `wildcard` test below.
	allowed_special_fields = ["_comment_count"]  # Add _comment_count to allowed special fields

	for field in list(data.fields or []):
		# TODO: extract_fieldnames needs to handle dict fields for qb_query aggregations
		if isinstance(field, dict):
			continue

		fieldname = extract_fieldnames(field)[0]
		if not fieldname:
			raise_invalid_field(fieldname)

		if fieldname.rsplit(".", 1)[-1].strip("`") == "_comments":
			data.fields.remove(field)
			continue

		if is_standard(fieldname):
			continue

		meta, df = get_meta_and_docfield(fieldname, data)

		if not df:
			# //// Neoffice — upstream: `if wildcard:` alone (kept commented below). 6d9d979e62 (2024-09-25
			# //// "Update reportview.py") also lets the pseudo-field `_comment_count` through, so the
			# //// report view can request the comment counter that get_comment_count() fills at the end of
			# //// this file. Without it validate_fields() rejects the column as an invalid fieldname.
			# //// if wildcard:
			if wildcard or fieldname in allowed_special_fields:
				continue
			else:
				raise_invalid_field(fieldname)

		# remove the field from the query if the report hide flag is set and current view is Report
		if df.report_hide and data.view == "Report":
			data.fields.remove(field)
			continue

		if df.fieldname in [_df.fieldname for _df in meta.get_high_permlevel_fields()]:
			if df.get("permlevel") not in meta.get_permlevel_access(parenttype=data.doctype):
				data.fields.remove(field)



# //// Neoffice — cosmetic: upstream leaves TWO blank lines between validate_fields() and this
# //// def; ours has three. The extra one came in with the `_comment_count` allow-list
# //// (6d9d979e62, 2024-09-25 "Update reportview.py") and means nothing — recorded only so
# //// `grep -rn "////"` covers every hunk of this file. Take upstream's spacing at the merge.
def validate_filters(data, filters):
	if isinstance(filters, list):
		# filters as list
		for condition in filters:
			if len(condition) == 3:
				# [fieldname, condition, value]
				fieldname = condition[0]
				if is_standard(fieldname):
					continue
				meta, df = get_meta_and_docfield(fieldname, data)
				if not df:
					raise_invalid_field(condition[0])
			else:
				# [doctype, fieldname, condition, value]
				fieldname = condition[1]
				if is_standard(fieldname):
					continue
				meta = frappe.get_meta(condition[0])
				if not meta.get_field(fieldname):
					raise_invalid_field(fieldname)

	else:
		for fieldname in filters:
			if is_standard(fieldname):
				continue
			meta, df = get_meta_and_docfield(fieldname, data)
			if not df:
				raise_invalid_field(fieldname)


# //// Neoffice — added (neoffice-maintenance#3382). On the doctypes an app names in the hook
# //// `permlevel_guarded_filters`, a filter is refused on a field the user may not read at its permission
# //// level. v15 strips such a field from the columns (validate_fields above) and, since 15.114, from
# //// order_by and group_by (DatabaseQuery.validate_fieldlevel_permissions_for_sort), not from the filters:
# //// « target_weight > 68 », then « > 69 », read a member's hidden value by bisection, and « like %x% »
# //// guessed a text. Every door a client sends filters through reaches validate_args (the list and report
# //// views, their count and export, frappe.client.get_list / get_value / get_count, the REST list), and
# //// the link search calls it (frappe.desk.search); the server's own get_list calls do not.
# //// Opt-in, not for every doctype: on v15 the desk itself filters by fields some readers cannot read (a
# //// seller picks the company's address by `is_your_company_address`, the HR app lists an employee's
# //// leaves by `status`), and refusing those would break them. Upstream develop refuses it for every
# //// doctype in the query builder (frappe/database/query.py, check_filter_field_permission): drop both,
# //// and the hook, at Frappe 16.
# //// 16: the query engine now refuses it for every doctype; kept for the app hook and for the custom search
# //// queries of the link search, which run their own SQL. To drop once no app names the hook.
def check_filters_permlevel(data, filters):
	guarded = set(frappe.get_hooks("permlevel_guarded_filters"))
	if not guarded or frappe.session.user == "Administrator":
		return
	if isinstance(filters, dict):
		conditions = [[fieldname] for fieldname in filters]
	elif isinstance(filters, list | tuple):
		conditions = [condition for condition in filters if isinstance(condition, list | tuple) and condition]
	else:
		return
	for condition in conditions:
		try:
			if len(condition) > 3:
				doctype, fieldname = condition[0], condition[1]
			elif isinstance(condition[0], str):
				# « `tabNote`.`public` » names the same column as « tabNote.public »
				doctype, fieldname = get_parenttype_and_fieldname(condition[0].replace("`", ""), data)
			else:
				continue
			if isinstance(fieldname, str):
				fieldname = fieldname.strip("`")
			if not isinstance(fieldname, str) or not isinstance(doctype, str) or is_standard(fieldname):
				continue
			if doctype not in guarded and data.doctype not in guarded:
				continue
			meta = frappe.get_meta(doctype)
		except (AttributeError, frappe.DoesNotExistError):
			# A field this cannot resolve is validate_filters' to refuse, or the query's
			continue
		check_filter_permlevel(data, meta, meta.get_field(fieldname))


# //// Neoffice — added (neoffice-maintenance#3382): see check_filters_permlevel. A child table's field is
# //// read through its parent's rules, as get_permitted_fields does for the columns.
def check_filter_permlevel(data, meta, df):
	if not df or not df.permlevel:
		return
	parenttype = data.doctype if meta.name != data.doctype else data.get("parent_doctype")
	if df.fieldname not in get_permitted_fields(meta.name, parenttype=parenttype, ignore_virtual=True):
		raise frappe.PermissionError(
			_("No permission to read {0}").format(frappe.bold(_(df.label or df.fieldname)))
		)


def setup_group_by(data):
	"""Add columns for aggregated values e.g. count(name)"""
	if data.group_by and data.aggregate_function:
		if data.aggregate_function.lower() not in ("count", "sum", "avg"):
			frappe.throw(_("Invalid aggregate function"))

		if frappe.db.has_column(data.aggregate_on_doctype, data.aggregate_on_field):
			field = f"`tab{data.aggregate_on_doctype}`.`{data.aggregate_on_field}`"
			data.fields.append({data.aggregate_function.upper(): field, "as": "_aggregate_column"})
		else:
			raise_invalid_field(data.aggregate_on_field)

		data.pop("aggregate_on_doctype")
		data.pop("aggregate_on_field")
		data.pop("aggregate_function")


def raise_invalid_field(fieldname):
	frappe.throw(_("Field not permitted in query") + f": {fieldname}", frappe.DataError)


def _validate_group_by_field(raw: str, doctype: str):
	"""Validate a single `tabDoctype`.`fieldname` expression from saved report JSON."""
	if not isinstance(raw, str) or not raw:
		raise_invalid_field(raw)
	try:
		field_doctype, fieldname = parse_field(raw)
	except ValueError:
		raise_invalid_field(raw)
	field_doctype = field_doctype or doctype
	if not _FIELDNAME_RE.match(fieldname):
		raise_invalid_field(raw)
	try:
		has_col = frappe.db.has_column(field_doctype, fieldname)
	except frappe.db.TableMissingError:
		raise_invalid_field(raw)
	if not has_col:
		raise_invalid_field(raw)


def _validate_group_by_args(group_by: dict, doctype: str):
	raw_func = group_by.get("aggregate_function")
	if not isinstance(raw_func, str):
		frappe.throw(_("Invalid aggregate function: {0}").format(raw_func), frappe.DataError)
	func = raw_func.lower()
	if func not in SUPPORTED_AGGREGATE_FUNCTIONS:
		frappe.throw(_("Invalid aggregate function: {0}").format(func), frappe.DataError)

	_validate_group_by_field(group_by.get("group_by", ""), doctype)

	if func != "count":
		_validate_group_by_field(group_by.get("aggregate_on", ""), doctype)


def is_standard(fieldname):
	if "." in fieldname:
		fieldname = fieldname.split(".")[1].strip("`")
	return fieldname in default_fields or fieldname in optional_fields or fieldname in child_table_fields


@lru_cache(maxsize=1024)
def extract_fieldnames(field):
	from sql_metadata import Parser

	from frappe.database.schema import SPECIAL_CHAR_PATTERN

	if not SPECIAL_CHAR_PATTERN.findall(field):
		return [field]

	columns = Parser(f"select {field} from _dummy").columns

	if not columns:
		f = field.lower()
		if ("count(" in f or "sum(" in f or "avg(" in f) and "*" in f:
			return ["*"]

	return columns


def get_meta_and_docfield(fieldname, data):
	parenttype, fieldname = get_parenttype_and_fieldname(fieldname, data)
	meta = frappe.get_meta(parenttype)
	df = meta.get_field(fieldname)
	return meta, df


def update_wildcard_field_param(data):
	if (isinstance(data.fields, str) and data.fields == "*") or (
		isinstance(data.fields, list | tuple) and len(data.fields) == 1 and data.fields[0] == "*"
	):
		parent_type = data.parenttype or data.parent_doctype
		data.fields = get_permitted_fields(data.doctype, parenttype=parent_type, ignore_virtual=True)
		return True

	return False


def clean_params(data):
	for param in DISALLOWED_PARAMS:
		if param in data:
			del data[param]


def parse_json(data):
	if (filters := data.get("filters")) and isinstance(filters, str):
		data["filters"] = json.loads(filters)
	if (applied_filters := data.get("applied_filters")) and isinstance(applied_filters, str):
		data["applied_filters"] = json.loads(applied_filters)
	if (or_filters := data.get("or_filters")) and isinstance(or_filters, str):
		data["or_filters"] = json.loads(or_filters)
	if (fields := data.get("fields")) and isinstance(fields, str):
		data["fields"] = ["*"] if fields == "*" else json.loads(fields)
	if isinstance(data.get("docstatus"), str):
		data["docstatus"] = json.loads(data["docstatus"])
	if isinstance(data.get("save_user_settings"), str):
		data["save_user_settings"] = json.loads(data["save_user_settings"])
	else:
		data["save_user_settings"] = True
	if isinstance(data.get("start"), str):
		data["start"] = cint(data.get("start"))
	if isinstance(data.get("page_length"), str):
		data["page_length"] = cint(data.get("page_length"))


def get_parenttype_and_fieldname(field, data):
	if "." in field:
		parts = field.split(".")
		parenttype = parts[0]
		fieldname = parts[1]
		df = frappe.get_meta(data.doctype).get_field(parenttype)
		if not df and parenttype.startswith("tab"):
			# tabChild DocType.fieldname
			parenttype = parenttype[3:]
		else:
			# tablefield.fieldname
			parenttype = df.options
	else:
		parenttype = data.doctype
		fieldname = field.strip("`")

	return parenttype, fieldname


def get_result_key(field: str | dict, info: dict) -> str:
	"""Return the key a requested field gets in the result: its alias, else its fieldname."""
	if isinstance(field, str) and " as " in field:
		return field.split(" as ", 1)[1].strip(" '`\"")
	return info.get("fieldname")


def compress(data, args=None):
	"""separate keys and values"""
	from frappe.desk.query_report import add_total_row

	user_info = {}

	if not data:
		return data
	if args is None:
		args = {}
	values = []
	keys = list(data[0])
	for row in data:
		values.append([row.get(key) for key in keys])

		# add user info for assignments (avatar)
		if row.get("_assign", ""):
			for user in json.loads(row._assign):
				add_user_info(user, user_info)

	if args.get("add_total_row"):
		meta = frappe.get_meta(args.doctype)
		values = add_total_row(values, keys, meta)

	return {"keys": keys, "values": values, "user_info": user_info}


@frappe.whitelist(methods=["POST", "PUT"])
def save_report(name: str | int, doctype: str, report_settings: str):
	"""Save reports of type Report Builder from Report View"""

	if frappe.db.exists("Report", name):
		report = frappe.get_doc("Report", name)
		if report.is_standard == "Yes":
			frappe.throw(_("Standard Reports cannot be edited"))

		if report.report_type != "Report Builder":
			frappe.throw(_("Only reports of type Report Builder can be edited"))

		if report.owner != frappe.session.user and not frappe.has_permission("Report", "write", doc=report):
			frappe.throw(_("Insufficient Permissions for editing Report"), frappe.PermissionError)
	else:
		if not frappe.has_permission("Report", "create"):
			frappe.throw(_("You don't have permission to create Report records."), frappe.PermissionError)
		if not frappe.has_permission(doctype, "read"):
			frappe.throw(
				_("You don't have permission to create report for {0}").format(_(doctype)),
				frappe.PermissionError,
			)
		report = frappe.new_doc("Report")
		report.report_name = name
		report.ref_doctype = doctype

	settings = json.loads(report_settings)
	if isinstance(settings, dict) and isinstance(group_by := settings.get("group_by"), dict):
		_validate_group_by_args(group_by, report.ref_doctype)

	report.report_type = "Report Builder"
	report.json = report_settings
	report.save(ignore_permissions=True)
	frappe.msgprint(
		_("Report {0} saved").format(frappe.bold(report.name)),
		indicator="green",
		alert=True,
	)
	return report.name


@frappe.whitelist(methods=["POST", "DELETE"])
def delete_report(name: str | int):
	"""Delete reports of type Report Builder from Report View"""

	report = frappe.get_doc("Report", name)
	if report.is_standard == "Yes":
		frappe.throw(_("Standard Reports cannot be deleted"))

	if report.report_type != "Report Builder":
		frappe.throw(_("Only reports of type Report Builder can be deleted"))

	if report.owner != frappe.session.user and not frappe.has_permission("Report", "delete", doc=report):
		frappe.throw(_("Insufficient Permissions for deleting Report"), frappe.PermissionError)

	report.delete(ignore_permissions=True)
	frappe.msgprint(
		_("Report {0} deleted").format(frappe.bold(report.name)),
		indicator="green",
		alert=True,
	)


@frappe.whitelist()
@frappe.read_only()
def export_query():
	"""export from report builder"""
	from frappe.desk.utils import pop_csv_params

	form_params = get_form_params()
	form_params["limit_page_length"] = None

	form_params["as_list"] = True
	csv_params = pop_csv_params(form_params)
	# the report view sends this for its on-screen table; exports keep document names
	form_params.pop("with_link_titles", None)
	export_in_background = int(form_params.pop("export_in_background", 0))

	if export_in_background:
		user = frappe.session.user
		user_email = frappe.get_cached_value("User", user, "email")
		frappe.enqueue(
			"frappe.desk.reportview.run_report_view_export_job",
			user_email=user_email,
			form_params=form_params,
			csv_params=csv_params,
			queue="long",
			now=frappe.flags.in_test,
		)

		frappe.msgprint(
			_(
				"Your report is being generated in the background. You will receive an email on {0} with a download link once it is ready."
			).format(user_email)
		)
		return

	return _export_query(form_params, csv_params)


def run_report_view_export_job(user_email, form_params, csv_params):
	from frappe.desk.utils import send_report_email

	report_name, file_extension, content = _export_query(form_params, csv_params, populate_response=False)
	send_report_email(user_email, report_name, file_extension, content, attached_to_name=report_name)


def _restrict_to_names(form_params, doctype, names):
	from frappe.types.filter import Filters

	filters = Filters(form_params.get("filters") or [], doctype=doctype)
	filters.append(("name", "in", names), doctype)
	form_params["filters"] = filters


def _export_query(form_params, csv_params, populate_response=True):
	from frappe.desk.utils import get_csv_bytes, provide_binary_file
	from frappe.utils.xlsxutils import get_default_xlsx_styles, handle_html, make_xlsx

	doctype = form_params.pop("doctype")
	owner_field = f"`tab{doctype}`.`owner`"
	if isinstance(form_params["fields"], list):
		form_params["fields"].append(owner_field)
	elif isinstance(form_params["fields"], tuple):
		form_params["fields"] = form_params["fields"] + (owner_field,)
	file_format_type = form_params.pop("file_format_type")
	title = form_params.pop("title", doctype)
	add_totals_row = 1 if form_params.pop("add_totals_row", None) == "1" else None
	translate_values = 1 if form_params.pop("translate_values", None) == "1" else None

	visible_names = form_params.pop("visible_names", None)
	if isinstance(visible_names, str):
		visible_names = frappe.parse_json(visible_names)
	if not (isinstance(visible_names, list) and visible_names):
		visible_names = None

	if selection := form_params.pop("selected_items", None):
		_restrict_to_names(form_params, doctype, frappe.parse_json(selection))

	# visible_names is the client's ordered display sequence
	# When present, take precedence over generic filters/order/pagination: fetch
	# exactly those rows, then reorder in Python below.
	# Mirrors the visible_idx pattern in Query Report.
	if visible_names:
		_restrict_to_names(form_params, doctype, visible_names)
		form_params["order_by"] = None
		form_params.pop("page_length", None)
		form_params.pop("limit_page_length", None)
		form_params.pop("start", None)

	make_access_log(
		doctype=doctype,
		file_type=file_format_type,
		report_name=form_params.report_name,
		filters=form_params.filters,
	)

	db_query = DatabaseQuery(doctype)
	ret = db_query.execute(**form_params)

	if visible_names:
		ret = _reorder_by_visible_names(ret, form_params.get("fields", []), doctype, visible_names)

	if not frappe.permissions.can_export(doctype):
		if frappe.permissions.can_export(doctype, is_owner=True):
			for row in ret:
				if row[-1] != frappe.session.user:
					# //// Neoffice — upstream injects the raw (English) doctype name into a translated
					# //// template, so the sentence came out half English; we translate the name too.
					raise frappe.PermissionError(
						_("You are not allowed to export {} doctype").format(_(doctype))
					)
		else:
			# //// Neoffice — same as above: the doctype name is translated before it is injected.
			raise frappe.PermissionError(_("You are not allowed to export {} doctype").format(_(doctype)))

	if add_totals_row:
		ret = append_totals_row(ret)

	fields_info = get_field_info(db_query.fields, doctype)

	labels = [info["label"] for info in fields_info]
	sr_label = _("Sr")
	data = [[sr_label, *labels]]
	processed_data = []

	if frappe.local.lang == "en" or not translate_values:
		data.extend([i + 1, *list(row)] for i, row in enumerate(ret))
	elif translate_values:
		translatable_fields = [field["translatable"] for field in fields_info]
		processed_data = []
		for i, row in enumerate(ret):
			processed_row = [i + 1] + [
				_(value) if translatable_fields[idx] else value for idx, value in enumerate(row)
			]
			processed_data.append(processed_row)
		data.extend(processed_data)

	data = handle_duration_fieldtype_values(doctype, data, db_query.fields)

	if file_format_type == "CSV":
		file_extension = "csv"
		content = get_csv_bytes(
			[[handle_html(v) if isinstance(v, str) else v for v in r] for r in data],
			csv_params,
		)
	elif file_format_type == "Excel":
		file_extension = "xlsx"

		styles = get_default_xlsx_styles(
			columns=[
				{
					"fieldname": "sr",
					"label": sr_label,
					"fieldtype": "Int",
				},
				*fields_info,
			],
			data=data[1:],  # exclude header row
			has_total_row=bool(add_totals_row),
		)

		content = make_xlsx(data, doctype, styles=styles).getvalue()

	if not populate_response:
		return title, file_extension, content

	provide_binary_file(_(title), file_extension, content)


def _reorder_by_visible_names(ret, fields, doctype, visible_names):
	"""Reorder `ret` (list of row tuples, `as_list=True`) so that rows appear
	in the same order as `visible_names`. Rows whose primary key isn't in
	`visible_names` are dropped. If the primary key column can't be located in
	`fields`, `ret` is returned unchanged (server-order fallback).

	A child-table column makes several rows share one primary key, so rows are
	grouped per name and consumed in order: each occurrence of a name in
	`visible_names` takes that name's next unused row, instead of collapsing the
	group to a single row.

	Only the primary doctype's `name` column is a valid match.
	Using linked doctype's `name` as the reorder key
	would silently rebuild the export against the wrong identifier."""
	name_field = f"`tab{doctype}`.`name`"
	name_idx = None
	for i, field in enumerate(fields):
		if not isinstance(field, str):
			continue
		if field == name_field or field == "name":
			name_idx = i
			break
	if name_idx is None:
		return ret

	rows_by_name = {}
	for row in ret:
		rows_by_name.setdefault(row[name_idx], deque()).append(row)

	reordered = []
	for name in visible_names:
		group = rows_by_name.get(name)
		if group:
			reordered.append(group.popleft())
	return reordered


def append_totals_row(data):
	if not data:
		return data
	data = list(data)
	totals = []
	totals.extend([""] * len(data[0]))

	for row in data:
		for i in range(len(row)):
			if isinstance(row[i], float | int):
				totals[i] = (totals[i] or 0) + row[i]

	if not isinstance(totals[0], int | float):
		totals[0] = "Total"

	data.append(totals)

	return data


def get_field_info(fields, parent_doctype):
	"""
	Get field's
		- fieldname
		- label
		- fieldtype
		- translatable
		- options (if any)

	:param fields: List of field names (can include child table fields and aggregate functions).
	:param parent_doctype: The main doctype from which the report is generated.
	"""
	from frappe.model.meta import get_default_df

	field_info = []

	for field in fields:
		df = None
		doctype = None
		try:
			doctype, fieldname = parse_field(field)
		except ValueError:
			# handles aggregate functions
			if isinstance(field, dict):
				# Eg: {"COUNT": "name", "as": "count_name"} -> "COUNT"
				fieldname = next(f for f in field if f != "as")
			else:
				# Eg: "count(name)" -> "count"
				fieldname = field.split("(", 1)[0]
			fieldname = fieldname.capitalize()

		doctype = doctype or parent_doctype
		options = None
		ignore_user_permissions = 0

		# Special-case the primary `name` column on the parent doctype
		if doctype == parent_doctype and fieldname == "name":
			label = _("ID", context="Label of name column in report")
			fieldtype = "Data"
			translatable = True
		else:
			meta = frappe.get_meta(doctype)
			df = meta.get_field(fieldname) or get_default_df(fieldname)

			if df:
				fieldname = df.fieldname

				# default fields have no df.label; their labels come pre-translated from meta.get_label
				label = _(df.label) if df.label else meta.get_label(fieldname) or ""

				fieldtype = df.fieldtype
				translatable = df.translatable or False
				options = df.options
				ignore_user_permissions = df.ignore_user_permissions or 0

				if df.fieldtype == "Link" and options and frappe.get_meta(options).translated_doctype:
					translatable = True
			else:
				label = _(frappe.unscrub(fieldname))
				fieldtype = "Data"
				translatable = False

			if doctype != parent_doctype:
				# If the column is from a child table, append the child doctype.
				# For example, "Item Code (Sales Invoice Item)".
				label += f" ({_(doctype)})"

		field_info.append(
			{
				"fieldname": fieldname,
				"label": label,
				"fieldtype": fieldtype,
				"translatable": translatable,
				"options": options,
				"ignore_user_permissions": ignore_user_permissions,
			}
		)

	return field_info


def handle_duration_fieldtype_values(parent_doctype, data, fields):
	for field in fields:
		try:
			doctype, fieldname = parse_field(field)
		except ValueError:
			continue

		doctype = doctype or parent_doctype
		df = frappe.get_meta(doctype).get_field(fieldname)

		if df and df.fieldtype == "Duration":
			index = fields.index(field) + 1
			for i in range(1, len(data)):
				val_in_seconds = data[i][index]
				if val_in_seconds:
					duration_val = format_duration(val_in_seconds, df.hide_days)
					data[i][index] = duration_val
	return data


def parse_field(field: str | dict) -> tuple[str | None, str]:
	"""
	Parse a field into doctype and fieldname.

	:param field: The field string to parse.
	:returns: A tuple of (doctype, fieldname). Doctype is None if not specified.

	:raises ValueError: If the field contains aggregate functions.
	"""
	if isinstance(field, dict):  # for aggregates via qb
		raise ValueError

	# //// Neoffice — added guard (4e23539603, 2024-09-23 "last updates"): upstream lets a None
	# //// field reach `field.split(" as ", 1)` and raise AttributeError; ours raises ValueError,
	# //// which is what the callers already catch. See the marker below for the upstream lines the
	# //// same commit deleted from this function.
	# ////
	if field is None:
		raise ValueError("Field cannot be None")
	# ////
	key = field.split(" as ", 1)[0]

	# //// Neoffice — upstream raises ValueError here when the key starts with `count(`, `sum(` or
	# //// `avg(`; 4e23539603 (2024-09-23 "last updates") removed those lines, so such a field falls
	# //// through to the parsing below. 16: an aggregate comes as a dict (refused above), and a
	# //// non-string field also raises ValueError, which is what the callers catch.
	if "." in key:
		table, column = key.split(".", 2)[:2]
		return table[4:-1], column.strip("`")

	return None, key.strip("`")


@frappe.whitelist(methods=["POST", "DELETE"])
def delete_items():
	"""delete selected items"""
	import json

	items = sorted(json.loads(frappe.form_dict.get("items")), reverse=True)
	doctype = frappe.form_dict.get("doctype")

	if len(items) > 10:
		frappe.enqueue("frappe.desk.reportview.delete_bulk", doctype=doctype, items=items)
		return None

	return delete_bulk(doctype, items)


def delete_bulk(doctype, items):
	"""Delete documents one by one. Returns names that could not be deleted."""
	undeleted_items = []
	for i, d in enumerate(items):
		try:
			frappe.flags.in_bulk_delete = True
			frappe.delete_doc(doctype, d)
			if len(items) >= 5:
				frappe.publish_realtime(
					"progress",
					dict(
						progress=[i + 1, len(items)],
						title=_("Deleting {0}").format(_(doctype)),
						description=d,
					),
					user=frappe.session.user,
				)
			# Commit after successful deletion
			frappe.db.commit()
		except Exception:
			# rollback if any record failed to delete
			# if not rollbacked, queries get committed on after_request method in app.py
			undeleted_items.append(d)
			frappe.db.rollback()
	if undeleted_items and len(items) != len(undeleted_items):
		frappe.clear_messages()
		return delete_bulk(doctype, undeleted_items)
	elif undeleted_items:
		frappe.msgprint(
			_("Failed to delete {0} documents: {1}").format(len(undeleted_items), ", ".join(undeleted_items)),
			realtime=True,
			title=_("Bulk Operation Failed"),
		)
		return undeleted_items

	frappe.msgprint(
		_("Deleted {0} records from {1} doctype").format(len(items), doctype),
		realtime=True,
		title=_("Bulk Operation Successful"),
	)
	return []


@frappe.whitelist()
@frappe.read_only()
def get_sidebar_stats(
	stats: str | list[str], doctype: str, filters: str | list | dict[str, Any] | None = None
):
	if filters is None:
		filters = []

	if is_virtual_doctype(doctype):
		controller = get_controller(doctype)
		args = {"stats": stats, "filters": filters}
		data = frappe.call(controller.get_stats, args=args, **args)
	else:
		data = get_stats(stats, doctype, filters)

	return {"stats": data}


@frappe.whitelist()
@frappe.read_only()
def get_stats(stats: str, doctype: str, filters: str | None = None):
	"""get tag info"""
	import json

	if filters is None:
		filters = []
	columns = json.loads(stats)
	if filters:
		filters = json.loads(filters)
	results = {}

	try:
		db_columns = frappe.db.get_table_columns(doctype)
	except (frappe.db.InternalError, frappe.db.ProgrammingError):
		# raised when _user_tags column is added on the fly
		# raised if its a virtual doctype
		db_columns = []

	for column in columns:
		if column not in db_columns:
			continue
		try:
			tag_count = frappe.get_list(
				doctype,
				fields=[column, {"COUNT": "*"}],
				filters=[*filters, [column, "!=", ""]],
				group_by=column,
				as_list=True,
				distinct=1,
			)

			if column == "_user_tags":
				results[column] = scrub_user_tags(tag_count)
				no_tag_count = frappe.get_list(
					doctype,
					fields=[column, {"COUNT": "1", "as": "count"}],
					filters=[*filters, [column, "in", ("", ",")]],
					group_by=column,
					order_by=column,
				)

				no_tag_count = no_tag_count[0].get("count", 0) if no_tag_count else 0

				results[column].append([_("No Tags"), no_tag_count])
			else:
				results[column] = tag_count

		except frappe.db.SQLError:
			pass
		except frappe.db.InternalError:
			# raised when _user_tags column is added on the fly
			pass

	return results


@frappe.whitelist()
@frappe.read_only()
def get_filter_dashboard_data(stats: str, doctype: str, filters: str | None = None):
	"""get tags info"""
	import json

	tags = json.loads(stats)
	filters = json.loads(filters or [])
	stats = {}

	columns = frappe.db.get_table_columns(doctype)
	for tag in tags:
		if tag["name"] not in columns:
			continue
		tagcount = []
		if tag["type"] not in ["Date", "Datetime"]:
			from frappe.query_builder import Field, functions

			tagcount = frappe.get_list(
				doctype,
				fields=[tag["name"], {"COUNT": "*"}],
				filters=[*filters, functions.IfNull(Field(tag["name"]), "") != ""],
				group_by=tag["name"],
				as_list=True,
			)

		if tag["type"] not in [
			"Check",
			"Select",
			"Date",
			"Datetime",
			"Int",
			"Float",
			"Currency",
			"Percent",
		] and tag["name"] not in ["docstatus"]:
			stats[tag["name"]] = list(tagcount)
			if stats[tag["name"]]:
				data = [
					"No Data",
					frappe.get_list(
						doctype,
						fields=[tag["name"], {"COUNT": "*"}],
						filters=[*filters, "({0} = '' or {0} is null)".format(tag["name"])],
						as_list=True,
					)[0][1],
				]
				if data and data[1] != 0:
					stats[tag["name"]].append(data)
		else:
			stats[tag["name"]] = tagcount

	return stats


def scrub_user_tags(tagcount):
	"""rebuild tag list for tags"""
	rdict = {}
	tagdict = dict(tagcount)
	for t in tagdict:
		if not t:
			continue
		alltags = t.split(",")
		for tag in alltags:
			if tag:
				if tag not in rdict:
					rdict[tag] = 0

				rdict[tag] += tagdict[t]

	return [[tag, rdict[tag]] for tag in rdict]


# used in building query in queries.py
def get_match_cond(doctype, as_condition=True):
	from frappe.database.query import Engine

	engine = Engine()
	engine.get_query(doctype, db_query_compat=True)
	cond = engine.build_match_conditions(as_condition=as_condition)
	if not as_condition:
		return cond

	return ((" and (" + cond + ")") if cond else "").replace("%", "%%")


def build_match_conditions(doctype, user=None, as_condition=True):
	from frappe.database.query import Engine

	engine = Engine()
	engine.get_query(doctype, user=user, db_query_compat=True)
	match_conditions = engine.build_match_conditions(as_condition=as_condition)
	if as_condition:
		return match_conditions.replace("%", "%%")
	return match_conditions


def get_filters_cond(doctype, filters, conditions, ignore_permissions=None, with_match_conditions=False):
	if isinstance(filters, str):
		filters = json.loads(filters)

	if filters:
		flt = filters
		if isinstance(filters, dict):
			filters = filters.items()
			flt = []
			for f in filters:
				if isinstance(f[1], str) and f[1][0] == "!":
					flt.append([doctype, f[0], "!=", f[1][1:]])
				elif isinstance(f[1], list | tuple) and f[1][0].lower() in (
					"=",
					">",
					"<",
					">=",
					"<=",
					"!=",
					"like",
					"not like",
					"in",
					"not in",
					"between",
					"is",
				):
					flt.append([doctype, f[0], f[1][0], f[1][1]])
				else:
					flt.append([doctype, f[0], "=", f[1]])

		from frappe.database.query import Engine

		engine = Engine()
		engine.get_query(doctype, ignore_permissions=ignore_permissions, db_query_compat=True)

		if with_match_conditions:
			if match_cond := engine.build_match_conditions():
				conditions.append(match_cond)

		engine.build_filter_conditions(flt, conditions)

		cond = " and " + " and ".join(conditions) if conditions else ""
	else:
		cond = ""
	return cond

# //// Neoffice ▼▼▼ — added block, no upstream equivalent: everything from here to the end of
# //// the file is ours. Three unrelated features landed in this tail:
# ////   • 4e23539603 (2024-09-23 "last updates", 23 files, empty message):
# ////     get_distinct_values, the save/get/delete/push_user_report_settings family (stored in
# ////     the Neoffice `report_settings` field added to User and System Settings — see
# ////     NEOFFICE_FORK_MARKERS.md) and the first get_comment_count;
# ////   • bd41f1e7a5 (2025-02-26 "Update neov2", 40 files, empty message): export_query,
# ////     sanitize_title, delete_file_after_download — an xlsx export that writes into
# ////     private/files, creates a File doc and enqueues its own deletion;
# ////   • 31556fc2b7 (2025-12-02 "fix: get_comment_count reads _comments field instead of
# ////     counting Comment records"): the report-view meta column showed 0 even when e-mails
# ////     had been sent, because it only counted Comment rows and not Communications; it now
# ////     reads the `_comments` field (both kinds) in ONE query instead of one per document.
# //// TO REVIEW before the v15.120 merge: the two bulk commits carry no message, so only the
# //// third reason above is recorded; export_query/sanitize_title/delete_file_after_download
# //// are indented with SPACES in a tab-indented file (its lost final newline was restored at the
# //// v15.123 merge).
# //// Nothing upstream sits here, so the merge should append cleanly.
# ////
# //// get_distinct_values (maintenance#2054): it read with ignore_permissions=True, so any logged-in
# //// user, a Website User included, got every distinct value of any field of any doctype. It now
# //// reads as the caller: select (or read) permission on the doctype, a bare field the caller may
# //// read at its permission level, then frappe.get_list's user permissions and query conditions.
# //// Its only caller, our datatable fork (columnmanager.js, Link column autocomplete), asks for
# //// `name` and also sends `filters`: those are the LIST's filters, not the Link target's, so the
# //// signature still leaves them out (frappe.call drops an argument the function does not take).
@frappe.whitelist()
def get_distinct_values(doctype, fieldname, limit=None):
	frappe.has_permission(doctype, "select", throw=True)
	if fieldname not in get_permitted_fields(doctype, ignore_virtual=True):
		raise_invalid_field(fieldname)

	return frappe.get_list(doctype, fields=[fieldname], distinct=True, limit=cint(limit) or None)

# //// Neoffice — added (neoffice-maintenance#3291): the column layouts of the lists and the Excel file of the rows shown
# //// are the desk's. These methods asked no right: a portal account (Website User) could write the layouts of every
# //// desk account, and a file on the server. neoffice_theme's copy for a stock Frappe 16 (report_view.py) asks the same.
def _neo_desk_user_only():
	if frappe.get_cached_value("User", frappe.session.user, "user_type") != "System User":
		frappe.throw(_("Not permitted"), frappe.PermissionError)


@frappe.whitelist()
# //// Neoffice — typed, and a desk account only (#3291, see _neo_desk_user_only above).
def save_user_report_settings(doctype: str, settings: str):
	_neo_desk_user_only()
	user = frappe.session.user
	user_settings = frappe.db.get_value('User', user, 'report_settings') or '{}'
	user_settings = frappe.parse_json(user_settings)
	user_settings[doctype] = settings

	frappe.db.set_value('User', user, 'report_settings', frappe.as_json(user_settings))
	frappe.db.commit()
	return user_settings

@frappe.whitelist()
def save_global_report_settings(doctype, settings):
	if frappe.session.user == "Administrator":
		# Retrieve the current global parameters or initialise to an empty object
		global_defaults = frappe.db.get_single_value('System Settings', 'report_settings') or '{}'
		global_defaults = frappe.parse_json(global_defaults)

		# Store parameters as a JSON string, as in user parameters
		global_defaults[doctype] = settings

		# Save global settings in Global Defaults
		# //// Neoffice — 16 deprecates db.set_value on a Single
		frappe.db.set_single_value('System Settings', 'report_settings', frappe.as_json(global_defaults))
		frappe.db.commit()

		return {"message": f"Global default settings for {doctype} saved successfully"}
	else:
		frappe.throw(_("You do not have permission to set System Settings"))

@frappe.whitelist()
def get_user_report_settings(doctype):
	user = frappe.session.user
	user_settings = frappe.db.get_value('User', user, 'report_settings') or '{}'
	user_settings = frappe.parse_json(user_settings)

	# Vérifier les paramètres utilisateurs
	if doctype in user_settings:
		return user_settings.get(doctype, {})

	# Si pas de paramètres utilisateurs, vérifier les paramètres globaux
	global_defaults = frappe.db.get_value('System Settings', None, 'report_settings') or '{}'
	global_defaults = frappe.parse_json(global_defaults)

	return global_defaults.get(doctype, {})

@frappe.whitelist()
# //// Neoffice — typed, and a desk account only (#3291, see _neo_desk_user_only above).
def delete_user_report_settings(doctype: str):
	_neo_desk_user_only()
	user = frappe.session.user
	user_settings = frappe.db.get_value('User', user, 'report_settings') or '{}'
	user_settings = frappe.parse_json(user_settings)

	if doctype in user_settings:
		del user_settings[doctype]
		frappe.db.set_value('User', user, 'report_settings', frappe.as_json(user_settings))
		frappe.db.commit()
		return {"message": f"Settings for {doctype} deleted successfully"}
	else:
		return {"message": f"No settings found for {doctype}"}

@frappe.whitelist()
# //// Neoffice — typed, and a desk account only (#3291, see _neo_desk_user_only above).
def push_user_report_settings_to_all(doctype: str):
	_neo_desk_user_only()
	user = frappe.session.user
	user_settings = frappe.db.get_value('User', user, 'report_settings') or '{}'
	user_settings = frappe.parse_json(user_settings)

	if doctype in user_settings:
		settings = user_settings[doctype]

		all_users = frappe.get_all('User', filters={'enabled': 1, 'user_type': 'System User'}, pluck='name')
		for user in all_users:
			user_settings = frappe.db.get_value('User', user, 'report_settings') or '{}'
			user_settings = frappe.parse_json(user_settings)
			user_settings[doctype] = settings
			frappe.db.set_value('User', user, 'report_settings', frappe.as_json(user_settings))
		frappe.db.commit()
		return {"message": f"Settings for {doctype} pushed to all users successfully"}
	else:
		return {"message": f"No settings found for {doctype}"}

@frappe.whitelist()
# //// Neoffice — typed (#3291).
def get_comment_count(doctype: str, docnames: str | list):
	"""Get comment counts from _comments field (includes both Comments and Communications)."""
	# //// Neoffice — added (#3291): the rows were read by frappe.get_all, whatever the caller may read; the doctype's
	# //// read right first, and the rows through get_list below.
	frappe.has_permission(doctype, "read", throw=True)
	if isinstance(docnames, str):
		docnames = json.loads(docnames)
	# //// Neoffice — a list, or nothing to count (#3291).
	if not isinstance(docnames, list):
		frappe.throw(_("Invalid data format"))

	# //// Neoffice — a virtual doctype has no table, hence no _comments column: get_all handed the query to
	# //// its controller, which answered 500 on every list of Bulk Transaction Log (maintenance#2805).
	if frappe.get_meta(doctype).is_virtual:
		return {docname: 0 for docname in docnames}

	comment_counts = {}

	# Get _comments field for all docnames in one query
	# //// Neoffice — get_list, not get_all (#3291): only the rows the caller may read.
	results = frappe.get_list(
		doctype,
		filters={"name": ["in", docnames]},
		fields=["name", "_comments"],
		limit_page_length=0
	)

	# Build lookup from results
	for row in results:
		_comments = row.get("_comments") or "[]"
		try:
			comment_counts[row.name] = len(json.loads(_comments))
		except (ValueError, TypeError):
			comment_counts[row.name] = 0

	# Ensure all requested docnames have an entry (default 0)
	for docname in docnames:
		if docname not in comment_counts:
			comment_counts[docname] = 0

	return comment_counts

# //// Neoffice — upstream's export_query, kept under another name: the definition below (ours,
# //// e5382efca3 2025-03-18 "Fix bug export", for the report view's Excel button, which sends the rows it
# //// shows) shadows it. Called without rows - the report view's menu « Export » - ours wrote the first 20
# //// rows of the list under field names (measured on 03.10: 20 of 1 797 invoices, headed « Sr, name,
# //// customer »). Without rows it now hands the request to upstream's: every row, the labels, translated
# //// values, CSV, the export right. neoffice_theme's Excel panel uses its own export (list_export.py).
_upstream_export_query = export_query

@frappe.whitelist()
def export_query(data=None, selected_items=None, file_format_type='Excel', title='Exported Data', 
                start=0, page_length=20, filters=None, fields=None, doctype=None, order_by=None):
    # //// Neoffice — no rows sent: upstream's export reads the list's request from form_dict (see above). It comes before
    # //// the guard below: upstream's asks the export right itself, and that is how a customer exports the tickets of the
    # //// Helpdesk portal. The guard stood first and refused them all.
    if not data:
        return _upstream_export_query()
    # //// Neoffice — a desk account only (#3291): the rows come from the caller and go into a file on the server.
    _neo_desk_user_only()
    # Case 1: Data is explicitly provided (direct method call with data)
    if data:
        data = frappe.parse_json(data)
        if not isinstance(data, list):
            # //// Neoffice — this error was thrown in English; it is now translated.
            frappe.throw(_("Invalid data format"))
            
        # If selected_items is provided, filter the data to include only the selected items
        if selected_items:
            selected_items = frappe.parse_json(selected_items)
            if isinstance(selected_items, list) and len(selected_items) > 0:
                # Create a set of selected item names for faster lookup
                selected_set = set(selected_items)
                # Filter the data to include only the selected items
                data = [item for item in data if item.get('name') in selected_set]
    
    # Case 2: No direct data provided, but we have filters and doctype (from export dialog)
    elif doctype:
        # Get the data from the database based on filters and other parameters
        from frappe.model.db_query import DatabaseQuery
        
        # Convert string filters to list if provided
        if filters and isinstance(filters, str):
            filters = frappe.parse_json(filters)
            
        # If fields is a string, convert to a list
        if fields and isinstance(fields, str):
            fields = frappe.parse_json(fields)
        
        # Execute the query to get the data
        query = DatabaseQuery(doctype)
        if not fields:
            fields = ['name'] + [f for f in frappe.db.get_table_columns(doctype) 
                               if f not in ('name', 'owner', 'creation', 'modified', 'modified_by')]
        
        data = query.execute(filters=filters, fields=fields, 
                            order_by=order_by or 'modified desc',
                            start=cint(start), page_length=cint(page_length))
        
        # Convert to list of dicts
        if data:
            keys = [d.strip() for d in fields]
            data = [dict(zip(keys, row)) for row in data]
    
    # If no data found after processing both cases
    if not data or len(data) == 0:
        # //// Neoffice — this error was thrown in English; it is now translated.
        frappe.throw(_("No data provided for export"))
        
    # Create headers and rows
    headers = ["Sr"] + list(data[0].keys())
        
    rows = []
    for i, row in enumerate(data):
        rows.append([i + 1] + list(row.values()))
        
    content = []
    content.append(headers)
    content.extend(rows)
    
    if file_format_type == "Excel":
        file_extension = "xlsx"
        title = sanitize_title(title)
        file_content = make_xlsx(content, title).getvalue()
        file_name = f"{title}.{file_extension}"
        file_path = os.path.join(frappe.get_site_path("private", "files"), file_name)
        
        # Write the file
        with open(file_path, "wb") as f:
            f.write(file_content)
            
        file_url = f"/private/files/{file_name}"
        
        # Create the File document
        file_doc = frappe.get_doc({
            "doctype": "File",
            "file_name": file_name,
            "file_url": file_url,
            "is_private": 1
        })
        file_doc.insert()
        
        # Schedule the file deletion
        frappe.enqueue(
            'frappe.desk.reportview.delete_file_after_download',
            file_url=file_url,
            file_name=file_doc.name,
            timeout=300
        )
        
        return {"file_url": file_doc.file_url}
    else:
        # //// Neoffice — this error was thrown in English; it is now translated.
        frappe.throw(_("Unsupported file format"))

def sanitize_title(title):
    title = title.replace(" ", "_")
    title = re.sub(r'[^\w\-]', '', title)
    return title
	

# //// Neoffice — not an endpoint (maintenance#1740): only export_query's own background job calls it, with the
# //// path of the file it wrote. Whitelisted, it removed whatever path the caller named ("../" included), for any
# //// signed-in user, portal accounts too. neoffice_theme's twin was fixed the same way (#853, #883).
def delete_file_after_download(file_url, file_name):
    try:
        file_doc = frappe.get_doc("File", file_name)
        file_path = frappe.get_site_path(file_url.lstrip('/'))
        if os.path.exists(file_path):
            os.remove(file_path)
        file_doc.delete()
    except Exception as e:
        frappe.log_error(f"Failed to delete file {file_url}: {str(e)}")
