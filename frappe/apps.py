# Copyright (c) 2015, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE

import re

import frappe
from frappe import _
from frappe.core.doctype.installed_applications.installed_applications import (
	get_apps_with_incomplete_dependencies,
	get_setup_wizard_completed_apps,
	get_setup_wizard_not_required_apps,
)
from frappe.utils.caching import request_cache

# check if route is /desk or /desk/* and not /app1 or /app1/*
# //// Neoffice — /app too (upstream 16: /desk only): the App Customization rows carry version-15 routes
# //// (/app/...), which 16 redirects to /desk; both are the desk.
DESK_APP_PATTERN = re.compile(r"^/(desk|app)(/.*)?$")

# //// Neoffice — added (no upstream equivalent). A Website User, like Guest, has no desk:
# //// every /app route answers them 403 « Non Autorisé ». Our App Customization list is
# //// made of desk workspaces, and an empty « User Visible App » whitelist means « show
# //// everything », so a portal customer was offered all ten: in the website user menu
# //// (« Apps » / « Switch To Desk »), on /apps, and through get_default_path(), which
# //// sent a signed-in customer opening /login to /app (#364, osiris 2026-09-11).
# //// System Users, Administrator included, get exactly what they got before.
# //// Neoffice — 16: the desk is /desk, and /app still redirects to it: both are refused.
_DESK_ROUTE = re.compile(r"^/(app|desk)(/.*)?$")


def without_desk_routes_for_portal_users(apps, route_key="route"):
	if frappe.session.user == "Administrator":
		return apps
	if frappe.get_cached_value("User", frappe.session.user, "user_type") == "System User":
		return apps
	return [app for app in apps if not _DESK_ROUTE.match(app.get(route_key) or "")]


# //// Neoffice — an application the site has switched off (site_config `<app>_active`, e.g. the hotel, the restaurant)
# //// is offered to nobody on the apps screen, the Administrator included: the tile, the apps menu and the boot's
# //// `apps_data` all come through get_apps, so they are cut here once (14.12.2026). The decision and the list of what
# //// each application owns live in neoffice_theme/trade_footprint.py. Hidden, never removed. A site without the
# //// theme gets the list unchanged.
def without_switched_off_applications(apps):
	try:
		from neoffice_theme.trade_footprint import without_hidden_apps

		return without_hidden_apps(apps)
	except Exception:
		return apps


@request_cache
def get_docked_apps() -> set[str]:
	"""Apps that surface their entries on another app's rail.

	A companion app (e.g. India Compliance for ERPNext) mounts its dock onto a host app's rail
	rather than taking an apps-screen slot of its own. It is kept off the apps screen even when it
	also declares `add_to_apps_screen` -- companion apps keep that hook so they still appear on
	older versions, so here the mount wins.

	The rule reads the **mount**, not the mere presence of a dock: every app that ships a rail
	ships a `Dock` record now, so keying on that would delete each adopting app from the apps
	screen."""
	from frappe.boot import get_app_rail_host_map

	return set(get_app_rail_host_map())


@frappe.whitelist()
@request_cache
def get_apps():
	# //// Neoffice — both branches go through the portal filter above (#364) and the switched-off applications' one.
	# Check if App Customization is available and has entries
	if frappe.db.table_exists("App Customization") and frappe.db.count("App Customization") > 0:
		return without_switched_off_applications(
			without_desk_routes_for_portal_users(get_apps_from_customization())
		)

	# Fallback to default behavior (hooks-based)
	return without_switched_off_applications(
		without_desk_routes_for_portal_users(get_apps_default())  # //// Neoffice — #364
	)


# //// Neoffice — added (no upstream equivalent): the apps screen from the « App Customization » list.
def get_apps_from_customization():
	"""Get apps list using App Customization doctype"""
	app_list = []
	installed_apps = frappe.get_installed_apps()

	# Get enabled apps from App Customization, sorted by sort_order
	customizations = frappe.get_all(
		"App Customization",
		filters={"enabled": 1},
		fields=["app_name", "app_title", "app_logo", "app_route", "sort_order", "is_virtual"],
		order_by="sort_order asc, app_title asc",
	)

	# //// Neoffice — this list is what the app switcher shows, and it obeyed
	# //// neither of our two rules. Measured 29.08.2026 over real HTTP with a
	# //// throwaway account per job: a cashier whose profile grants two
	# //// applications was served all ten, and so was a portal customer. The
	# //// per-user whitelist (User Visible App) and the entitlement gate on the
	# //// applications sold separately (Construction, Fitness) only ran on the
	# //// desk bootinfo, never here. Administrator is never filtered.
	visible_apps = set()
	hidden_apps = set()
	if frappe.session.user != "Administrator":
		try:
			visible_apps = set(
				frappe.get_all(
					"User Visible App",
					filters={"parent": frappe.session.user, "parenttype": "User"},
					pluck="app",
				)
			)
		except Exception:
			visible_apps = set()
		try:
			from neoffice_theme.app_visibility import gated_customizations_to_hide

			hidden_apps = gated_customizations_to_hide()
		except Exception:
			hidden_apps = set()

	for custom in customizations:
		app_name = custom.get("app_name")

		# //// Neoffice — an application the site has not bought is never offered.
		if app_name in hidden_apps:
			continue

		# //// Neoffice — an empty whitelist means "show everything", which is the
		# //// behaviour every account had before profiles existed.
		if visible_apps and app_name not in visible_apps:
			continue

		# Skip if not installed and not virtual
		if app_name not in installed_apps and not custom.get("is_virtual"):
			continue

		# Skip frappe app
		if app_name == "frappe":
			continue

		# Check setup wizard completion for non-virtual apps
		if app_name in installed_apps and not custom.get("is_virtual"):
			if (
				app_name not in get_setup_wizard_completed_apps()
				and app_name not in get_setup_wizard_not_required_apps()
				and "System Manager" not in frappe.get_roles()
			):
				continue

		# Check permission if app has has_permission hook
		skip_app = False
		if app_name in installed_apps:
			app_details = frappe.get_hooks("add_to_apps_screen", app_name=app_name)
			if app_details:
				for detail in app_details:
					has_permission_path = detail.get("has_permission")
					if has_permission_path:
						try:
							if not frappe.get_attr(has_permission_path)():
								skip_app = True
								break
						except Exception:
							frappe.log_error(
								f"Failed to call has_permission hook ({has_permission_path}) for {app_name}"
							)

		if skip_app:
			continue

		# Resolve app logo URL using neoffice_theme if available
		app_logo = custom.get("app_logo")
		if app_logo and "neoffice_theme" in installed_apps:
			try:
				from neoffice_theme.api import resolve_app_logo_url

				app_logo = resolve_app_logo_url(app_logo) or app_logo
			except Exception:
				pass

		# Fallback to hooks for logo if not set in customization
		if not app_logo and app_name in installed_apps:
			app_details = frappe.get_hooks("add_to_apps_screen", app_name=app_name)
			if app_details:
				app_logo = app_details[0].get("logo")

		# Get route from customization or hooks
		app_route = custom.get("app_route")
		if not app_route and app_name in installed_apps:
			app_details = frappe.get_hooks("add_to_apps_screen", app_name=app_name)
			if app_details:
				# //// Neoffice — adapted to 16: the route of the hook is taken as it is (15 picked a workspace)
				app_route = app_details[0].get("route")

		app_list.append(
			{
				"name": app_name,
				"logo": app_logo,
				"title": _(custom.get("app_title") or app_name),
				"route": app_route or "/desk",  # //// Neoffice — 16: the desk is /desk
			}
		)

	return app_list


# //// Neoffice — upstream's get_apps() body, under a name of its own: get_apps() above chooses between this
# //// list and ours. neoffice_theme calls it for the app tiles and still passes `allowed_workspaces`,
# //// which 16 no longer needs.
def get_apps_default(allowed_workspaces=None):
	"""Original get_apps logic as fallback when App Customization is not configured"""
	apps = frappe.get_installed_apps()
	app_list = []
	for app in apps:
		if (
			app not in get_setup_wizard_completed_apps()
			and app not in get_setup_wizard_not_required_apps()
			and "System Manager" not in frappe.get_roles()
		):
			continue

		if app == "frappe":
			continue
		app_details = frappe.get_hooks("add_to_apps_screen", app_name=app)
		if not len(app_details):
			continue
		for app_detail in app_details:
			try:
				has_permission_path = app_detail.get("has_permission")
				if has_permission_path and not frappe.get_attr(has_permission_path)():
					continue
				app_list.append(
					{
						"name": app,
						"logo": app_detail.get("logo"),
						"title": _(app_detail.get("title")),
						"route": app_detail.get("route"),
						# opts the app into the setup wizard's intro
						"setup_wizard_text": _(app_detail["setup_wizard_text"])
						if app_detail.get("setup_wizard_text")
						else None,
					}
				)
			except Exception:
				frappe.log_error(f"Failed to call has_permission hook ({has_permission_path}) for {app}")
	return app_list


def get_route(app_name):
	if app_name not in frappe.get_installed_apps():
		return "/apps"  # Invalid defaults
	apps = frappe.get_hooks("add_to_apps_screen", app_name=app_name)
	app = next((app for app in apps if app.get("name") == app_name), None)
	return app.get("route") if app and app.get("route") else "/apps"


def is_desk_apps(apps):
	for app in apps:
		route = app.get("route")
		if route and not re.match(DESK_APP_PATTERN, route):
			return False
	return True


def get_default_path(apps=None):
	# //// Neoffice — `apps` added (upstream: get_default_path()). `is None`, not `not apps`: a visitor, a portal
	# //// customer, any account without an application gets an EMPTY list, which must not be computed a second
	# //// time (39 queries and ~25 ms per page, measured on osiris, 2026-09-25). A caller that passes nothing
	# //// still gets the list computed.
	if apps is None:
		apps = get_apps()
	_apps = [app for app in apps if app.get("name") != "frappe"]

	if len(_apps) == 0:
		return None

	if default_app := get_default_app():
		# //// Neoffice — upstream: `return get_route(default_app)`, the route of the app's own hook. Ours is the
		# //// route of the list the person is offered (« App Customization », filtered above), so a default app
		# //// that is hidden from them or not bought does not send them there.
		app = next((app for app in apps if app.get("name") == default_app), None)
		if app:
			return app.get("route")
		# //// Neoffice — Our list is a menu of desk workspaces where an application with a page of its own may
		# //// have no row: the application a person was given to start on (a sales representative of the hub:
		# //// the CRM) was not found and they signed in to the home of a desk they hardly use
		# //// (neoffice-maintenance#3357, 24.11.2026). Only for the person's own default.
		if frappe.get_cached_value("User", frappe.session.user, "default_app"):
			if route := _route_of_an_app_out_of_the_menu(default_app):
				return route
		# //// Neoffice — « frappe » is never in the list: 16 sends it to the desk, a portal account excepted
		if default_app == "frappe":
			return next(iter(without_desk_routes_for_portal_users([{"route": get_route(default_app)}])), {}).get(
				"route"
			)
		return None

	if len(_apps) == 1:
		return _apps[0].get("route") or "/desk"
	elif is_desk_apps(_apps):
		return "/desk"
	# //// Neoffice — 16 has no apps page any more (/apps redirects to /desk): a portal account with several
	# //// applications of its own keeps its home page instead of being sent to the desk (#364).
	if not without_desk_routes_for_portal_users([{"route": "/desk"}]):
		return None
	return "/apps"


def get_default_app() -> str | None:
	"""Return the default app set for the user, or else the one set in System Settings."""
	return frappe.get_cached_value("User", frappe.session.user, "default_app") or frappe.get_system_settings(
		"default_app"
	)


# //// Neoffice — added (no upstream equivalent), for get_default_path() above: the page of its own an application declares
# //// (`add_to_apps_screen`), when the person may open it. Never a desk route (those are the menu's), never for a portal
# //// account, never what the site has not bought. An application the menu does hold is the menu's to say: a person it is
# //// hidden from (their own list, a permission) does not start on it.
def _route_of_an_app_out_of_the_menu(app_name):
	if app_name not in frappe.get_installed_apps():
		return None
	user = frappe.session.user
	# //// Neoffice — see the block marker above: only a desk/System User may start on a gated app (cc754d696d "fix(apps): an application the menu has no row for is not refused by a person's list of the menu")
	if user != "Administrator" and frappe.get_cached_value("User", user, "user_type") != "System User":
		return None
	if frappe.db.table_exists("App Customization") and frappe.db.exists(
		"App Customization", {"app_name": app_name, "enabled": 1}
	):
		return None
	try:
		from neoffice_theme.app_visibility import gated_customizations_to_hide

		# //// Neoffice — see the block marker above: respect the theme's own app-visibility gate (cc754d696d "fix(apps): an application the menu has no row for is not refused by a person's list of the menu")
		if app_name in gated_customizations_to_hide():
			return None
	except ImportError:
		pass
	for detail in frappe.get_hooks("add_to_apps_screen", app_name=app_name):
		route = detail.get("route") or ""
		if not route.startswith("/") or _DESK_ROUTE.match(route):
			continue
		has_permission_path = detail.get("has_permission")
		try:
			if has_permission_path and not frappe.get_attr(has_permission_path)():
				continue
		except Exception:
			frappe.log_error(f"Failed to call has_permission hook ({has_permission_path}) for {app_name}")
			continue
		return route
	return None


@frappe.whitelist()
def set_app_as_default(app_name: str):
	if app_name not in frappe.get_installed_apps():
		frappe.throw(_("App {} is not installed").format(frappe.bold(app_name)))

	if frappe.db.get_value("User", frappe.session.user, "default_app") == app_name:
		frappe.db.set_value("User", frappe.session.user, "default_app", "")
	else:
		frappe.db.set_value("User", frappe.session.user, "default_app", app_name)


@frappe.whitelist()
def get_incomplete_setup_route(current_app: str, app_route: str):
	# //// Neoffice — guard added (0634af137c 2025-11-13 "Enhance workspace and app customization logic").
	# //// /apps now lists App Customization entries, and a VIRTUAL app's name is no installed app: upstream
	# //// calls get_apps_with_incomplete_dependencies() on it unguarded and the click raised. Ours returns
	# //// the app's own route for an unknown app, or when its dependencies cannot be read.
	# Validate that current_app is a real installed app
	installed_apps = frappe.get_installed_apps()

	# If current_app is not a valid installed app, just return the app_route
	if current_app not in installed_apps:
		# //// Neoffice — upstream's route lookup sits in the try above (0634af137c).
		return app_route

	try:
		pending_apps = get_apps_with_incomplete_dependencies(current_app)
	except Exception:
		# If we can't get dependencies (e.g., invalid app name), return app_route
		return app_route

	if not pending_apps:
		return app_route

	for app in pending_apps:
		if app == "frappe":
			return "app"

		# //// Neoffice — upstream's add_to_apps_screen lookup, wrapped in try (0634af137c): an app whose
		# //// hooks cannot be loaded is skipped instead of failing the whole route lookup.
		try:
			app_details = frappe.get_hooks("add_to_apps_screen", app_name=app)
			if not app_details:
				continue

			# //// Neoffice — same lookup as upstream, one level deeper (see the try marker above)
			if route := app_details[0].get("route"):
				return route
		except Exception:
			# If we can't load hooks for this app, skip it
			continue
# //// Neoffice — upstream returns the route from the loop; ours does in the try above.

	return app_route
