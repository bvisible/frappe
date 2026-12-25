# Copyright (c) 2020, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE
# Author - Shivam Mishra <shivam@frappe.io>

from functools import wraps
from json import JSONDecodeError, dumps, loads

import frappe
from frappe import DoesNotExistError, ValidationError, _, _dict
# //// Neoffice — upstream imports build_table_count_cache here: see _doctype_contains_a_record.
from frappe.core.doctype.custom_role.custom_role import get_custom_allowed_roles
from frappe.desk.desk_views import DeskViews
from frappe.desk.doctype.custom_workspace.custom_workspace import (
	apply_customization,
	get_customization,
)
from frappe.desk.utils import is_item_allowed
from frappe.utils import cint
from frappe.utils.caching import request_cache


def handle_not_exist(fn):
	@wraps(fn)
	def wrapper(*args, **kwargs):
		try:
			return fn(*args, **kwargs)
		except DoesNotExistError:
			frappe.clear_last_message()
			return []

	return wrapper


class Workspace(DeskViews):
	def __init__(self, page, minimal=False):
		self.page_name = page.get("name")
		self.page_title = page.get("title")
		self.public_page = page.get("public")
		self.workspace_manager = "Workspace Manager" in frappe.get_roles()

		self.user = frappe.get_user()

		# A standard workspace stays the live, app-owned base; a site's customization is a
		# separate delta merged on top here. Use a fresh (non-cached) doc on the merge path
		# so we never mutate the shared cached document.
		customization = get_shown_customization(self.page_name)
		if customization:
			self.doc = frappe.get_doc("Workspace", self.page_name)
			apply_customization(self.doc, customization)
		else:
			self.doc = frappe.get_cached_doc("Workspace", self.page_name)

		self.can_read = self.get_cached("user_perm_can_read", self.get_can_read_items)
		self.onboarding_list = []

		self.allowed_pages = DeskViews.get_allowed_pages(cache=True)
		self.allowed_reports = DeskViews.get_allowed_reports(cache=True)

		if not minimal:
			if self.doc.content:
				self.onboarding_list = [
					x["data"]["onboarding_name"] for x in loads(self.doc.content) if x["type"] == "onboarding"
				]

			# //// Neoffice — upstream loads the row count of every table of the site here; see _doctype_contains_a_record.
			self.table_counts = {}

	def is_permitted(self):
		"""Return true if the workspace is visible to the current user.

		Visibility is gated purely by access (module visibility / roles):

		1. Its `module` must be visible to the user, meaning not one they have blocked.
		2. Then, if the workspace has `roles`, the user must have one of them.

		The module check runs before the roles branch. It used to sit inside the no-roles branch,
		so a role-gated workspace in a blocked module stayed visible and the block did nothing for
		exactly the workspaces someone had restricted.

		No dock layer is an access filter, whether the app's fragment, the site's arrangement or a
		user's own. All three are arrangements, applied on the client from `frappe.boot.dock`.
		Keeping them out of here keeps the full permitted pool available for the picker.
		"""
		from frappe.utils import has_common
		from frappe.utils.modules import is_module_visible

		# A page you made yourself is yours whatever its module. Blocking a module hides a product's
		# navigation, and it used to hide the user's own private pages with it: a page filed under
		# Accounts vanished for its own owner if they had Accounts blocked, from their private shell
		# as well as from the Accounts sidebar, and the desk offered no way to get it back.
		if self.doc.for_user and self.doc.for_user == frappe.session.user:
			return True

		if not is_module_visible(self.doc.module):
			return False

		allowed = [d.role for d in self.doc.roles]
		allowed.extend(get_custom_allowed_roles("page", self.doc.name))

		if not allowed:
			return True

		if has_common(frappe.get_roles(), allowed):
			return True

	def get_cached(self, cache_key, fallback_fn):
		value = frappe.cache.get_value(cache_key, user=frappe.session.user)
		if value is not None:
			return value

		value = fallback_fn()

		# Expire every six hour
		frappe.cache.set_value(cache_key, value, frappe.session.user, 21600)
		return value

	def get_can_read_items(self):
		if not self.user.can_read:
			self.user.build_permissions()

		return self.user.can_read

	def get_allowed_modules(self):
		if not self.user.allow_modules:
			self.user.build_permissions()

		return self.user.allow_modules

	def get_onboarding_doc(self, onboarding):
		# Check if onboarding is enabled
		if not frappe.get_system_settings("enable_onboarding"):
			return None

		# a block can outlive the onboarding it names; that hides the block, not the workspace
		is_complete = frappe.db.get_value("Module Onboarding", onboarding, "is_complete")
		if is_complete is None or is_complete:
			return None

		doc = frappe.get_doc("Module Onboarding", onboarding)

		# Check if user is allowed
		allowed_roles = set(doc.get_allowed_roles())
		user_roles = set(frappe.get_roles())
		if not allowed_roles & user_roles:
			return None

		# Check if already complete
		if doc.check_completion():
			return None

		return doc

	def get_onboardings(self):
		from frappe.desk.doctype.onboarding_step.onboarding_step import get_step_details

		onboardings = []
		for name in self.onboarding_list:
			doc = self.get_onboarding_doc(name)
			if doc:
				onboardings.append(
					{
						"label": name,
						"title": _(doc.title),
						"items": [get_step_details(row.step, row.is_optional) for row in doc.steps],
					}
				)
		return onboardings

	def build_workspace(self):
		self.cards = {"items": self.get_links()}
		self.charts = {"items": self.get_charts()}
		self.shortcuts = {"items": self.get_shortcuts()}
		self.onboardings = {"items": self.get_onboardings()}
		self.quick_lists = {"items": self.get_quick_lists()}
		self.number_cards = {"items": self.get_number_cards()}
		self.custom_blocks = {"items": self.get_custom_blocks()}

	# //// Neoffice — upstream reads the row count of every table of the site from information_schema (cache_manager:
	# //// build_table_count_cache), at each sign-in and at the first workspace after a clear-cache, to answer one question: does this
	# //// document type hold a record? For a row count MariaDB opens each table: 1,863 of them on one of our sites, 23 s on a server just
	# //// started, 147 s when five sites do it together (neoffice-maintenance#3771). A workspace asks it of 14 document types at most: we
	# //// ask those tables for one row, and remember the ones that have one until the next clear-cache. One that is empty is asked again,
	# //// so its card changes with its first record. To drop if upstream stops counting every table.
	def _doctype_contains_a_record(self, name):
		if name not in self.table_counts:
			self.table_counts[name] = bool(
				frappe.cache.hget("doctypes_with_a_record", name)
			) or _holds_a_record(name)

		# //// Neoffice — upstream reads the document type here when the counts did not know it: done above.
		return self.table_counts[name]

	def _prepare_item(self, item):
		if item.dependencies:
			dependencies = [dep.strip() for dep in item.dependencies.split(",")]

			incomplete_dependencies = [d for d in dependencies if not self._doctype_contains_a_record(d)]

			if len(incomplete_dependencies):
				item.incomplete_dependencies = incomplete_dependencies
			else:
				item.incomplete_dependencies = ""

		if item.onboard:
			# Mark Spotlights for initial
			if item.get("type") == "doctype":
				name = item.get("name")
				count = self._doctype_contains_a_record(name)

				item["count"] = count

		if item.get("link_type") == "DocType":
			item["description"] = frappe.get_meta(item.link_to).description

		# a link added to a standard workspace is saved as a customization, which skips `Workspace.validate`
		if item.get("link_type") == "Report" and not item.is_query_report and not item.report_ref_doctype:
			item["report_ref_doctype"] = self.allowed_reports.get(item.link_to, {}).get("ref_doctype")

		# Translate label
		item["label"] = _(item.label) if item.label else _(item.name)

		return item

	def is_custom_block_permitted(self, custom_block_name):
		from frappe.utils import has_common

		allowed = [
			d.role for d in frappe.get_all("Has Role", fields=["role"], filters={"parent": custom_block_name})
		]

		if not allowed:
			return True

		roles = frappe.get_roles()

		if has_common(roles, allowed):
			return True

		return False

	@handle_not_exist
	def get_links(self):
		cards = self.doc.get_link_groups()

		if not self.doc.hide_custom:
			cards = cards + get_custom_reports_and_doctypes(self.doc.module)

		default_country = frappe.db.get_default("country")

		new_data = []
		for card in cards:
			new_items = []
			card = _dict(card)

			links = card.get("links", [])

			for item in links:
				item = _dict(item)

				# Condition: based on country
				if item.country and item.country != default_country:
					continue

				# Check if user is allowed to view
				if is_item_allowed(item.link_to, item.link_type, self):
					prepared_item = self._prepare_item(item)
					new_items.append(prepared_item)

			if new_items:
				if isinstance(card, _dict):
					new_card = card.copy()
				else:
					new_card = card.as_dict().copy()
				new_card["links"] = new_items
				new_card["label"] = _(new_card["label"])
				new_data.append(new_card)

		return new_data

	@handle_not_exist
	def get_charts(self):
		all_charts = []
		if frappe.has_permission("Dashboard Chart", throw=False):
			charts = self.doc.charts

			for chart in charts:
				if frappe.has_permission("Dashboard Chart", doc=chart.chart_name):
					# Translate label
					chart.label = _(chart.label) if chart.label else _(chart.chart_name)
					all_charts.append(chart)

		return all_charts

	@handle_not_exist
	def get_shortcuts(self):
		def _in_active_domains(item):
			if not item.restrict_to_domain:
				return True
			else:
				return item.restrict_to_domain in frappe.get_active_domains()

		items = []
		shortcuts = self.doc.shortcuts

		for item in shortcuts:
			new_item = item.as_dict().copy()
			if is_item_allowed(item.link_to, item.type, self) and _in_active_domains(item):
				if item.type == "Report":
					report = self.allowed_reports.get(item.link_to, {})
					if report.get("report_type") in ["Query Report", "Script Report", "Custom Report"]:
						new_item["is_query_report"] = 1
					else:
						new_item["ref_doctype"] = report.get("ref_doctype")
						new_item["report_ref_doctype"] = report.get("ref_doctype")

				# Translate label
				new_item["label"] = _(item.label) if item.label else _(item.link_to)

				items.append(new_item)

		return items

	@handle_not_exist
	def get_quick_lists(self):
		items = []
		quick_lists = self.doc.quick_lists

		for item in quick_lists:
			if is_item_allowed(item.document_type, "doctype", self):
				new_item = item.as_dict().copy()

				# Translate label
				new_item["label"] = _(item.label) if item.label else _(item.document_type)

				items.append(new_item)

		return items

	@handle_not_exist
	def get_number_cards(self):
		all_number_cards = []
		if frappe.has_permission("Number Card", throw=False):
			number_cards = self.doc.number_cards
			for number_card in number_cards:
				if frappe.has_permission("Number Card", doc=number_card.number_card_name):
					# Translate label
					number_card.label = (
						_(number_card.label) if number_card.label else _(number_card.number_card_name)
					)
					all_number_cards.append(number_card)

		return all_number_cards

	@handle_not_exist
	def get_custom_blocks(self):
		all_custom_blocks = []
		if frappe.has_permission("Custom HTML Block", throw=False):
			custom_blocks = self.doc.custom_blocks

			for custom_block in custom_blocks:
				if frappe.has_permission("Custom HTML Block", doc=custom_block.custom_block_name):
					if not self.is_custom_block_permitted(custom_block.custom_block_name):
						continue

					# Translate label
					custom_block.label = (
						_(custom_block.label) if custom_block.label else _(custom_block.custom_block_name)
					)
					all_custom_blocks.append(custom_block)

		return all_custom_blocks


@frappe.whitelist()
@frappe.read_only()
def get_desktop_page(page: str):
	"""Apply permissions, customizations and return the configuration for a page on desk.

	Args:
	        page (json): page data

	Return:
	        dict: dictionary of cards, charts and shortcuts to be displayed on website
	"""
	from frappe.desk.doctype.workspace.workspace import has_permission

	try:
		workspace = Workspace(loads(page))
		# //// Neoffice — upstream builds and returns the page without ever asking
		# //// `is_permitted()`. Only `__init__` guards, and only on the MODULE, so
		# //// a workspace carrying no module is reachable by URL by anyone with a
		# //// desk account — `is_hidden` merely removes it from the sidebar.
		# ////
		# //// That is how the twelve Construction workspaces stayed openable at
		# //// /app/construction-* on customer sites (measured 2026-08-27). Their
		# //// shortcuts are of type URL, so `is_item_allowed()` has nothing to
		# //// filter either and the whole page renders.
		# ////
		# //// This costs nothing where nobody set roles: `is_permitted()` returns
		# //// True when the roles table is empty, which is the case for 49 of our
		# //// 49 public workspaces today. It only bites once we deliberately put a
		# //// role on a workspace — which is how we gate the applications sold
		# //// separately (see neoffice_theme/app_visibility.py).
		if not workspace.is_permitted():
			raise frappe.PermissionError
		if not has_permission(workspace.doc):
			frappe.throw(_("You do not have access to this workspace."), frappe.PermissionError)

		workspace.build_workspace()
		return {
			"charts": workspace.charts,
			"shortcuts": workspace.shortcuts,
			"cards": workspace.cards,
			"onboardings": workspace.onboardings,
			"quick_lists": workspace.quick_lists,
			"number_cards": workspace.number_cards,
			"custom_blocks": workspace.custom_blocks,
		}
	except DoesNotExistError:
		frappe.log_error("Workspace Missing")
		return {}


def _overlay_customization_properties(pages: list) -> bool:
	"""Apply each site customization's property facet onto the listed page dict.

	Returns whether any `sequence_id` was overridden (so the caller knows to re-sort).
	"""
	resequenced = False
	for page in pages:
		customization = get_shown_customization(page.name)
		if not customization:
			continue
		page["is_customized"] = True
		# the frontend renders the editor.js layout from this `content`; show the site's
		# saved snapshot verbatim (get_desktop_page applies the same on the doc).
		if customization.content:
			page["content"] = customization.content
			# the layout is a snapshot, so this workspace has stopped receiving the app's
			# layout changes. The desk warns before the save that causes it, and this is
			# what tells it the warning has already been earned.
			page["is_layout_customized"] = 1
		if customization.visibility == "Hidden":
			# Hidden for regular users; like the soft `is_hidden` flag, a Workspace Manager
			# still sees it (the workspace shows an in-page "hidden" banner) so it stays
			# discoverable and manageable.
			page["is_hidden"] = 1
		elif customization.visibility == "Visible":
			page["is_hidden"] = 0
		if customization.icon:
			page["icon"] = customization.icon
		if customization.indicator_color:
			page["indicator_color"] = customization.indicator_color
		if customization.override_sequence:
			page["sequence_id"] = customization.sequence_id
			resequenced = True
	return resequenced


def get_shown_customization(workspace: str):
	customization = get_customization(workspace)
	if customization and frappe.db.get_value("Workspace", workspace, "standard", cache=True):
		return customization


# //// Neoffice — carried from v15's get_workspace_sidebar_items (16 renamed it get_workspaces): neoffice_theme's
# //// excluded_menus.json hides or relinks workspaces per view interface (1b0ca23b5a 2024-01-17 "Hide and change
# //// menu by view_interface", cc10a1d937), App Customization keeps its apps' workspaces (fb2a5ef11e) and orders
# //// them by sort_order (0634af137c). v15 also took a `current_workspace` to show one app at a time: 16 keeps one
# //// rail per app, so that argument is gone.
def _neoffice_menu_rules(all_pages: list) -> tuple[set, dict, set, dict]:
	"""(titles hidden for this account, {title: link}, workspaces App Customization keeps, {workspace: order})."""
	import json

	# //// Neoffice — neoffice_theme is absent on a bare bench (CI of the product forks): guard the access,
	# //// otherwise every page render broke there (#198).
	excluded_menus = {}
	if "neoffice_theme" in frappe.get_installed_apps():
		json_path = frappe.get_app_path("neoffice_theme", "json", "excluded_menus.json")
		try:
			with open(json_path) as file:
				excluded_menus = json.load(file)
		except FileNotFoundError:
			pass

	# //// Neoffice — an empty view_interface means Advanced, as neoffice_theme and the cockpit read it
	# //// (neoffice-maintenance#1115); Advanced too when the column is missing.
	try:
		view_interface = frappe.db.get_value("User", frappe.session.user, "view_interface") or "Advanced"
	except Exception:
		view_interface = "Advanced"

	excluded_titles = set()
	custom_links = {}
	if view_interface in excluded_menus:
		for menu in excluded_menus[view_interface].get("Hide", []):
			if "title" in menu:
				excluded_titles.add(menu["title"].lower())
		for menu in excluded_menus[view_interface].get("Link", []):
			if "title" in menu and "link" in menu:
				custom_links[menu["title"].lower()] = menu["link"]
		# the child pages of a hidden page are hidden too
		for page in all_pages:
			if page.get("parent_page") and page["parent_page"].lower() in excluded_titles:
				excluded_titles.add(page["title"].lower())

	# workspaces of a virtual app, or of an app that manages all its workspaces, are never hidden
	kept_workspaces = set()
	try:
		for app in frappe.get_all(
			"App Customization",
			filters={"enabled": 1},
			fields=["name", "is_virtual", "manage_all_workspaces"],
		):
			if app.get("is_virtual") or app.get("manage_all_workspaces"):
				kept_workspaces.update(
					frappe.get_all(
						"App Customization Workspace",
						filters={"parent": app["name"], "hidden": 0},
						pluck="workspace_name",
					)
				)
	except Exception:
		pass  # App Customization might not exist

	# //// Neoffice — App Customization Workspace belongs to neoffice_theme: on a bare bench the table does not
	# //// exist (#198), the order simply stays empty there.
	sort_order = {}
	if frappe.db.table_exists("App Customization Workspace"):
		rows = frappe.get_all(
			"App Customization Workspace",
			filters={"hidden": 0},
			fields=["workspace_name", "sort_order", "parent"],
			order_by="sort_order asc, idx asc",
		)
		sort_order = {row["workspace_name"]: row["sort_order"] for row in rows}

	return excluded_titles, custom_links, kept_workspaces, sort_order


@request_cache
def get_workspaces():
	"""Get list of sidebar items for desk.

	Cached per-request: a single boot resolves the visible workspaces several times
	(`DeskViews.build_entities`, `get_workspaces_with_sidebar`, and the lazy
	`DeskViews.allowed_workspaces` permission context), and each pass runs a
	`get_all("Workspace")` query plus a `Workspace()` build per page. Memoising for the
	life of the request collapses those into one enumeration without leaking across
	requests (the cache clears when the request ends).
	"""

	from frappe.utils.modules import get_module_placement

	# //// Neoffice — a portal account (Website User) never reaches the desk: /app refuses it (www/app.py), and the
	# //// desk's own sidebar must not answer it either. It listed 14 workspace names to a shop's customer (13.11,
	# //// neoffice-maintenance#2637): no record, but the shape of the client's desk. Empty, as for an account that
	# //// holds no workspace. Keep this block through an upstream merge.
	if frappe.get_cached_value("User", frappe.session.user, "user_type") == "Website User":
		return {"pages": [], "has_access": False, "has_create_access": False}
	has_access = "Workspace Manager" in frappe.get_roles()

	# adding None to allowed_domains to include pages without domain restriction
	allowed_domains = [None, *frappe.get_active_domains()]

	filters = {
		"restrict_to_domain": ["in", allowed_domains],
	}

	if has_access:
		filters = []

	# pages sorted based on sequence id
	order_by = "sequence_id asc"
	fields = [
		"name",
		"title",
		"for_user",
		"parent_page",
		"content",
		"public",
		"module",
		"icon",
		"indicator_color",
		"is_hidden",
		"sequence_id",
		"standard",
		"type",
		"link_type",
		"link_to",
		"external_link",
	]
	all_pages = frappe.get_all(
		"Workspace", fields=fields, filters=filters, order_by=order_by, ignore_permissions=True
	)

	# overlay the property facet (visibility / icon / colour / position) of any site
	# customization before filtering & sorting; roles & content are merged inside Workspace().
	if _overlay_customization_properties(all_pages):
		all_pages.sort(key=lambda page: page.get("sequence_id") or 0)

	pages = []
	private_pages = []

	# //// Neoffice — see _neoffice_menu_rules
	excluded_titles, custom_links, kept_workspaces, sort_order = _neoffice_menu_rules(all_pages)

	# Filter Page based on Permission
	for page in all_pages:
		# //// Neoffice — relinked or hidden for this view interface (see _neoffice_menu_rules)
		title = (page["title"] or "").lower()
		if title in custom_links:
			page["custom_link"] = custom_links[title]
		if title in excluded_titles and page["name"] not in kept_workspaces:
			continue

		try:
			workspace = Workspace(page, True)
			if has_access or workspace.is_permitted():
				if page.public and (has_access or not page.is_hidden):
					pages.append(page)
				elif page.for_user == frappe.session.user:
					private_pages.append(page)
				elif not page.public and not page.for_user:
					pages.append(page)
				page["label"] = _(page.get("name"))

			# Derived, never stored: there is no `Workspace.app` any more, so the module decides
			# which app a workspace belongs to. It is `None` for a module no app lists, which a
			# site's own module may be. Resolving this through `get_module_app` threw for exactly
			# those modules, and the exception escaped the `PermissionError` handler below.
			page["app"] = get_module_placement(page["module"]) if page["module"] else None
			if page["link_type"] == "Report":
				report_type, ref_doctype = frappe.db.get_value(
					"Report", page["link_to"], ["report_type", "ref_doctype"]
				)
				page["report"] = {
					"report_type": report_type,
					"ref_doctype": ref_doctype,
				}

		except frappe.PermissionError:
			pass
	# //// Neoffice — App Customization's order first, then sequence_id (see _neoffice_menu_rules)
	if sort_order:
		pages.sort(key=lambda p: (sort_order.get(p["name"], 999999), p.get("sequence_id") or 0))
	if private_pages:
		pages.extend(private_pages)

	return {
		"pages": pages,
		"has_access": has_access,
		"has_create_access": frappe.has_permission(doctype="Workspace", ptype="create"),
	}


# //// Neoffice — in place of upstream's get_table_with_counts(), see Workspace._doctype_contains_a_record. No frappe.get_all here: it
# //// loads the meta of each document type, some ten queries on a cache just cleared, to read one row.
def _holds_a_record(name):
	doctype = frappe.db.get_value("DocType", name, ["issingle", "is_virtual"], as_dict=True)
	if not doctype or doctype.is_virtual:
		return False
	holds = bool(doctype.issingle or frappe.db.sql(f"select 1 from `tab{name}` limit 1"))
	if holds:
		frappe.cache.hset("doctypes_with_a_record", name, True)
	return holds


def get_custom_reports_and_doctypes(module):
	return [
		_dict({"label": _("Custom Documents"), "links": get_custom_doctype_list(module)}),
		_dict({"label": _("Custom Reports"), "links": get_custom_report_list(module)}),
	]


def get_custom_doctype_list(module):
	doctypes = frappe.get_all(
		"DocType",
		fields=["name"],
		filters={"custom": 1, "istable": 0, "module": module},
		order_by="name",
	)

	return [
		{
			"type": "Link",
			"link_type": "doctype",
			"link_to": d.name,
			"label": _(d.name),
		}
		for d in doctypes
	]


def get_custom_report_list(module):
	"""Return list on new style reports for modules."""
	reports = frappe.get_all(
		"Report",
		fields=["name", "ref_doctype", "report_type"],
		filters={"is_standard": "No", "disabled": 0, "module": module},
		order_by="name",
	)

	return [
		{
			"type": "Link",
			"link_type": "report",
			"doctype": r.ref_doctype,
			"dependencies": r.ref_doctype,
			"is_query_report": 1
			if r.report_type in ("Query Report", "Script Report", "Custom Report")
			else 0,
			"label": _(r.name),
			"link_to": r.name,
			"report_ref_doctype": r.ref_doctype,
		}
		for r in reports
	]


# //// Neoffice — added function, no upstream equivalent (4abeaf2c69 2026-06-23 "fix(workspace): persist edits
# //// to existing widgets in the editor"): save_new_widget() below calls it where upstream only extends the
# //// child tables, so an edited widget updates its row instead of being dropped as a duplicate.
def _upsert_widgets(doc, parentfield, configs, doctype):
	"""Edit-aware widget save: update the existing child row when the editor
	re-saves a widget with the same label, otherwise append a new one.

	Without this, every re-saved widget was appended as a duplicate that
	clean_up() then dropped (it keeps the stale FIRST row by label), so editing
	a shortcut filter, colour, type or URL silently never persisted. It also
	blanks a URL shortcut leftover link_to (a stale DocType/Page target left
	when the type is switched to URL) which otherwise fails link validation
	with "DocType URL not found" and aborts the whole save.
	"""
	if not configs:
		return
	by_label = {}
	for row in doc.get(parentfield):
		by_label.setdefault(row.label, row)
	to_add = []
	for cfg in configs:
		cfg = dict(cfg)
		cfg.pop("name", None)
		if cfg.get("type") == "URL":
			cfg["link_to"] = None
		existing = by_label.get(cfg.get("label"))
		if existing:
			existing.update(cfg)
		else:
			to_add.append(cfg)
	if to_add:
		doc.get(parentfield).extend(new_widget(to_add, doctype, parentfield))


# //// Neoffice — `deleted_widgets` added (07ee48dd37 2026-06-16 "fix(workspace): allow deleting shortcuts/widgets
# //// from the UI"): the labels the editor's Delete removed, forwarded by workspace.save_page (see below).
def save_new_widget(doc, page, blocks, new_widgets, deleted_widgets=None):
	widgets = _dict()
	if new_widgets:
		widgets = _dict(frappe.parse_json(new_widgets))

		# //// Neoffice — upstream: `doc.<field>.extend(new_widget(...))` for each kind; ours upserts by label
		# //// (_upsert_widgets above, 4abeaf2c69), here and in the four branches below.
		if widgets.chart:
			_upsert_widgets(doc, "charts", widgets.chart, "Workspace Chart")
		if widgets.shortcut:
			# //// Neoffice — upsert, not extend (see above)
			_upsert_widgets(doc, "shortcuts", widgets.shortcut, "Workspace Shortcut")
		if widgets.quick_list:
			# //// Neoffice — upsert, not extend (see above)
			_upsert_widgets(doc, "quick_lists", widgets.quick_list, "Workspace Quick List")
		if widgets.custom_block:
			# //// Neoffice — upsert, not extend (see above)
			_upsert_widgets(doc, "custom_blocks", widgets.custom_block, "Workspace Custom Block")
		if widgets.number_card:
			# //// Neoffice — upsert, not extend (see above)
			_upsert_widgets(doc, "number_cards", widgets.number_card, "Workspace Number Card")
		if widgets.card:
			doc.build_links_table_from_card(widgets.card)

	# //// Neoffice — added block, no upstream equivalent (07ee48dd37): upstream deletes a widget through
	# //// clean_up(), which ours made keep rows missing from the content (00e69dcfa7, below).
	# Apply explicit user deletions (editor "Delete" action) BEFORE clean_up, which
	# would otherwise re-add child rows missing from content (the anti widget-loss
	# guard from 00e69dc) -- that re-add is what made shortcuts impossible to delete.
	if deleted_widgets:
		_dw = frappe.parse_json(deleted_widgets) or {}
		for _wtype in ("shortcut", "chart", "quick_list", "number_card", "custom_block"):
			_names = _dw.get(_wtype) or []
			if _names:
				_field = _wtype + "s"
				doc.set(_field, [w for w in doc.get(_field) if w.label not in _names])

	# remove duplicate and unwanted widgets
	# //// Neoffice — 16: only a client that reports its deletions (deleted_widgets, sent by our v15 desk) has its
	# //// missing widgets restored; 16's own editor deletes a widget by leaving it out of the content.
	clean_up(doc, blocks, keep_missing=deleted_widgets is not None)

	try:
		doc.save(ignore_permissions=True)
	except (ValidationError, TypeError) as e:
		# Create a json string to log
		json_config = widgets and dumps(widgets, sort_keys=True, indent=4)

		# Error log body
		log = f"""
		page: {page}
		config: {json_config}
		exception: {e}
		"""
		doc.log_error("Could not save customization", log)
		raise

	return True


# //// Neoffice — `keep_missing` is ours (00e69dcfa7), see below.
def clean_up(original_page, blocks, keep_missing=False):
	page_widgets = {}
	# //// Neoffice ▼▼▼ — clean_up() no longer drops widgets (00e69dcfa7 2026-03-12 "fix(workspace): prevent
	# //// widget loss on workspace edit"): upstream keeps only the rows whose label is in the content, so an
	# //// editor that lost a block silently deleted its widget. The content is parsed once, to be appended to.
	parsed_blocks = loads(blocks)

	for wid in ["shortcut", "card", "chart", "quick_list", "number_card", "custom_block"]:
		# get list of widget's name from blocks
		# //// Neoffice — reads parsed_blocks (see the block marker above)
		page_widgets[wid] = [x["data"][wid + "_name"] for x in parsed_blocks if x["type"] == wid]

	# shortcut, chart, quick_list, number_card & custom_block cleanup
	# //// Neoffice — see the block marker above (00e69dcfa7)
	# Only remove duplicates; preserve widgets missing from content by adding them back
	for wid in ["shortcut", "chart", "quick_list", "number_card", "custom_block"]:
		seen = set()
		updated_widgets = []
		# //// Neoffice — upstream reversed the rows here and kept the LAST one per label, only if the label is
		# //// in the content; ours keeps the FIRST row per label, whatever the content (00e69dcfa7).
		for w in original_page.get(wid + "s"):
			# //// Neoffice — 16: without `keep_missing`, a row absent from the content is dropped, as upstream
			if w.label not in seen and (keep_missing or w.label in page_widgets[wid]):
				seen.add(w.label)
				updated_widgets.append(w)

		# //// Neoffice — added: a row the content lacks gets its block back (00e69dcfa7)
		# Add content blocks for widgets in child table but missing from content JSON
		for w in updated_widgets:
			if w.label not in page_widgets[wid]:
				parsed_blocks.append({"type": wid, "data": {wid + "_name": w.label, "col": 4}})

		original_page.set(wid + "s", updated_widgets)

	# //// Neoffice — added: the restored blocks are written back to the content (00e69dcfa7) ▲▲▲
	# Update content with any restored widget references
	original_page.content = dumps(parsed_blocks)

	# card cleanup
	for i, v in enumerate(original_page.links):
		if v.type == "Card Break" and v.label not in page_widgets["card"]:
			del original_page.links[i : i + v.link_count + 1]


def new_widget(config, doctype, parentfield):
	if not config:
		return []
	prepare_widget_list = []
	for idx, widget in enumerate(config):
		# Some cleanup
		widget.pop("name", None)

		# New Doc
		doc = frappe.new_doc(doctype)
		doc.update(widget)

		# Manually Set IDX
		doc.idx = idx + 1

		# Set Parent Field
		doc.parentfield = parentfield

		prepare_widget_list.append(doc)
	return prepare_widget_list


def prepare_widget(config, doctype, parentfield):
	"""Create widget child table entries with parent details.

	Args:
	        config (dict): Dictionary containing widget config
	        doctype (string): Doctype name of the child table
	        parentfield (string): Parent field for the child table

	Return:
	        TYPE: List of Document objects
	"""
	if not config:
		return []
	order = config.get("order")
	widgets = config.get("widgets")
	prepare_widget_list = []
	for idx, name in enumerate(order):
		wid_config = widgets[name].copy()
		# Some cleanup
		wid_config.pop("name", None)

		# New Doc
		doc = frappe.new_doc(doctype)
		doc.update(wid_config)

		# Manually Set IDX
		doc.idx = idx + 1

		# Set Parent Field
		doc.parentfield = parentfield

		prepare_widget_list.append(doc)
	return prepare_widget_list


@frappe.whitelist()
def update_onboarding_step(name: str | int, field: str, value: int | str):
	"""Update status of onboaridng step

	Args:
	        name (string): Name of the doc
	        field (string): field to be updated
	        value: Value to be updated

	"""
	from frappe.desk.doctype.module_onboarding.module_onboarding import (
		can_update_step,
		capture_step_update,
		update_completion,
	)

	allowed_fields = ["is_skipped", "is_complete"]
	if field not in allowed_fields:
		return

	if not can_update_step(name):
		frappe.throw(_("You are not allowed to update this onboarding step"), frappe.PermissionError)

	if field == "is_complete" and cint(value):
		frappe.get_doc("Onboarding Step", name).throw_if_unfinished()

	frappe.db.set_value("Onboarding Step", name, field, cint(value))
	capture_step_update(name, field, cint(value))
	update_completion(name)


@frappe.whitelist()
def get_installed_apps():
	return frappe.get_installed_apps()
