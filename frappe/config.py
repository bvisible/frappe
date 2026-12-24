import importlib
import os
import traceback
from typing import Any

import click

import frappe
from frappe import _dict, get_file_json
from frappe.exceptions import IncorrectSitePath
from frappe.utils.caching import site_cache


def get_site_config(
	sites_path: str | None = None,
	site_path: str | None = None,
	*,
	cached=False,
) -> _dict[str, Any]:
	"""Return `site_config.json` combined with `sites/common_site_config.json`.
	`site_config` is a set of site wide settings like database name, password, email etc.
	"""

	sites_path = sites_path or getattr(frappe.local, "sites_path", ".")
	site_path = site_path or getattr(frappe.local, "site_path", None)

	if cached:
		# //// Neoffice — the stamp of the two files, see _stamp_of below.
		stamp = _stamp_of(
			os.path.join(sites_path, "common_site_config.json"),
			site_path and os.path.join(site_path, "site_config.json"),
		)
		_forget_controllers_of_a_rewritten_site(stamp)  # //// Neoffice — see below
		return _cached_get_site_config(sites_path, site_path, stamp).copy()
	else:
		return _get_site_config(sites_path, site_path)


def _get_site_config(sites_path: str, site_path: str) -> _dict[str, Any]:
	config: _dict[str, Any] = _dict()

	common_config = get_common_site_config(sites_path)

	if sites_path:
		config.update(common_config)

	if site_path:
		site_config = os.path.join(site_path, "site_config.json")
		if os.path.exists(site_config):
			# //// Neoffice — read once more, then raised: no configuration without it (neoffice-maintenance#3805)
			config.update(_read_config_json(site_config, f"{frappe.local.site}/site_config.json"))
		elif frappe.local.site and not frappe.local.flags.new_site:
			error_msg = f"{frappe.local.site} does not exist."
			if common_config.developer_mode:
				from frappe.utils import get_sites

				all_sites = get_sites()
				error_msg += "\n\nSites on this bench:\n"
				error_msg += "\n".join(f"* {site}" for site in all_sites)

			raise IncorrectSitePath(error_msg)

	# Generalized env variable overrides and defaults
	def db_default_ports(db_type):
		if db_type == "mariadb":
			from frappe.database.mariadb.database import MariaDBDatabase

			return MariaDBDatabase.default_port
		elif db_type == "postgres":
			from frappe.database.postgres.database import PostgresDatabase

			return PostgresDatabase.default_port

		raise ValueError(f"Unsupported db_type={db_type}")

	_apply_common_env_overrides(config)

	config["db_type"] = os.environ.get("FRAPPE_DB_TYPE") or config.get("db_type") or "mariadb"

	if config["db_type"] in ("mariadb", "postgres"):
		config["db_socket"] = os.environ.get("FRAPPE_DB_SOCKET") or config.get("db_socket")
		config["db_host"] = os.environ.get("FRAPPE_DB_HOST") or config.get("db_host") or "127.0.0.1"
		config["db_port"] = int(
			os.environ.get("FRAPPE_DB_PORT") or config.get("db_port") or db_default_ports(config["db_type"])
		)

		# Set the user as database name if not set in config
		config["db_user"] = os.environ.get("FRAPPE_DB_USER") or config.get("db_user") or config.get("db_name")

		# read password
		config["db_password"] = os.environ.get("FRAPPE_DB_PASSWORD") or config.get("db_password")

	# vice versa for dbname if not defined
	config["db_name"] = os.environ.get("FRAPPE_DB_NAME") or config.get("db_name") or config["db_user"]

	# Allow externally extending the config with hooks
	if extra_config := config.get("extra_config"):
		if isinstance(extra_config, str):
			extra_config = [extra_config]
		for hook in extra_config:
			try:
				module, method = hook.rsplit(".", 1)
				config |= getattr(importlib.import_module(module), method)()
			except Exception:
				print(f"Config hook {hook} failed")
				traceback.print_exc()

	return config


def get_common_site_config(sites_path: str | None = None, cached=False) -> _dict[str, Any]:
	"""Return common site config as dictionary.

	This is useful for:
	- checking configuration which should only be allowed in common site config
	- When no site context is present and fallback is required.
	"""
	sites_path = sites_path or getattr(frappe.local, "sites_path", ".")
	if cached:
		# //// Neoffice — the stamp of the file, see _stamp_of below.
		stamp = _stamp_of(os.path.join(sites_path, "common_site_config.json"))
		return _cached_get_common_site_config(sites_path, stamp).copy()
	else:
		return _get_common_site_config(sites_path)


def _apply_common_env_overrides(config: _dict[str, Any]) -> None:
	config["redis_queue"] = (
		os.environ.get("FRAPPE_REDIS_QUEUE") or config.get("redis_queue") or "redis://127.0.0.1:11311"
	)
	config["redis_cache"] = (
		os.environ.get("FRAPPE_REDIS_CACHE") or config.get("redis_cache") or "redis://127.0.0.1:13311"
	)


def _get_common_site_config(sites_path: str) -> _dict[str, Any]:
	common_site_config = os.path.join(sites_path, "common_site_config.json")
	config = _dict()
	if os.path.exists(common_site_config):
		# //// Neoffice — read once more, then raised: no configuration without it (neoffice-maintenance#3805)
		config = _dict(_read_config_json(common_site_config, "common_site_config.json"))

	_apply_common_env_overrides(config)
	return config


# //// Neoffice — added function (neoffice-maintenance#3805), used by the two readers above.
def _read_config_json(path: str, label: str) -> dict[str, Any]:
	"""The JSON of a config file. One that does not parse is read once more a moment later: a writer outside frappe
	(the bench command, a script) can still rewrite it in place. If it still does not parse, the error is raised.

	Version 15 printed « … is invalid » and went on without the file: a site ran without db_name (a 404, a worker
	without fork broken for every site, #3804), a bench without its common config fell back on the default Redis
	ports, those of another bench on a shared server. Frappe 16 raises; the second read is ours."""
	import time

	try:
		return get_file_json(path)
	except Exception:
		time.sleep(0.1)
	try:
		return get_file_json(path)
	except Exception as error:
		click.secho(f"{label} is invalid", fg="red")
		print(error)
		raise


# //// Neoffice — added functions: a configuration that was written is read again by the very next request.
# Upstream keeps it 60 s in each process of gunicorn and forgets it only in the process that wrote it, so what another
# process writes (the bench command) is learnt at a different second by each. A site just opened answered 200 from one
# process and 503 from the next: on a shared server its climb to Frappe 16 was judged failed and undone (24.12.2026). A
# site just closed (maintenance_mode) still took writes for up to 60 s, while its database was being saved. What tells
# the two files apart from what was read (time, size, inode) is now a part of the key: one stat for each file and request.
def _stamp_of(*paths: str | None) -> tuple:
	stamp = []
	for path in paths:
		try:
			stat = os.stat(path) if path else None
		except OSError:
			stat = None
		stamp.append(stat and (stat.st_mtime_ns, stat.st_size, stat.st_ino))
	return tuple(stamp)


# //// Neoffice — added function: a process that served a site while it was closed (its page of maintenance asks for the
# controller of User) keeps what it learnt of its doctypes, read in a database whose migrate had not run. On a server where
# only one site migrates, the others' processes are not restarted. The maintenance is lifted by writing the configuration:
# the controllers of the site are asked again from there on. Upstream restarts the bench after every migrate.
_stamp_served: dict[str, tuple] = {}


def _forget_controllers_of_a_rewritten_site(stamp: tuple) -> None:
	site = getattr(frappe.local, "site", None)
	if not site or _stamp_served.get(site) == stamp:
		return
	if site in _stamp_served:
		frappe.controllers.pop(site, None)
		frappe.lazy_controllers.pop(site, None)
	_stamp_served[site] = stamp


def _site_config_as_stamped(sites_path: str, site_path: str | None, stamp: tuple) -> _dict[str, Any]:
	return _get_site_config(sites_path, site_path)


def _common_site_config_as_stamped(sites_path: str, stamp: tuple) -> _dict[str, Any]:
	return _get_common_site_config(sites_path)


# These variants cache the values in *memory* for repeat access, use it in web requests or anywhere
# else it helps to avoid recurring accesses in *long-lived* processes.
# //// Neoffice — upstream caches the two readers themselves, without the stamp.
_cached_get_site_config = site_cache(ttl=60, maxsize=16)(_site_config_as_stamped)
_cached_get_common_site_config = site_cache(ttl=60, maxsize=16)(_common_site_config_as_stamped)


def clear_site_config_cache():
	_cached_get_common_site_config.clear_cache()
	_cached_get_site_config.clear_cache()


def get_conf(site: str | None = None) -> _dict[str, Any]:
	if hasattr(frappe.local, "conf"):
		return frappe.local.conf

	sites_path = os.environ.get("SITES_PATH", ".")

	# if no site, get from common_site_config.json
	if site:
		with frappe.init_site(site):
			return frappe.local.conf
	else:
		return get_common_site_config(sites_path)
