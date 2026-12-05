# Copyright (c) 2015, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE
from contextlib import contextmanager

import frappe


def get_jenv(*, restrict_globals=None):
	from frappe.utils.safe_exec import (
		UNSAFE_ATTRIBUTES,
		SafeDoc,  # //// Neoffice — neoffice-maintenance#3807, see below
		get_safe_globals,
		is_render_exec_enabled,
		render_safe_globals,
		safe_render_template,  # //// Neoffice — neoffice-maintenance#3807, see below
	)

	if restrict_globals is None:
		restrict_globals = is_render_exec_enabled()

	local_key = "jenv_restricted" if restrict_globals else "jenv_unrestricted"

	if not getattr(frappe.local, local_key, None):
		from jinja2 import DebugUndefined
		from jinja2.sandbox import SandboxedEnvironment

		UNSAFE_ATTRIBUTES = UNSAFE_ATTRIBUTES - {"format", "format_map"}

		class FrappeSandboxedEnvironment(SandboxedEnvironment):
			def is_safe_attribute(self, obj, attr, *args, **kwargs):
				if attr in UNSAFE_ATTRIBUTES:
					return False

				return super().is_safe_attribute(obj, attr, *args, **kwargs)

			# //// Neoffice — neoffice-maintenance#3807: the restricted set reads a document as a dict (SafeDoc). Jinja looks
			# //// for an attribute first, so `doc.items` gave dict.items, not the document's child table "items" that a
			# //// Document gives: `{% for row in frappe.get_doc(...).items %}` broke a print format. A field of the
			# //// document wins over a dict method of the same name, as on the Document.
			def getattr(self, obj, attribute):
				if isinstance(obj, SafeDoc) and attribute in _DICT_METHODS and attribute in obj:
					return dict.__getitem__(obj, attribute)
				return super().getattr(obj, attribute)

		# frappe will be loaded last, so app templates will get precedence
		jenv = FrappeSandboxedEnvironment(loader=get_jloader(), undefined=DebugUndefined)
		set_filters(jenv)

		if restrict_globals:
			jenv.globals.update(render_safe_globals())
		else:
			jenv.globals.update(get_safe_globals())
			# //// Neoffice — neoffice-maintenance#3807: a string that a shipped template hands to render_template
			# //// is written in the site (an HTML field's options, a letter head, a print heading, a field template,
			# //// the header of a layout). It renders with the restricted set, the one upstream develop gives every
			# //// template (2fe6f280e5): it reads, it never writes in the database nor calls an address. A path still
			# //// renders the file it names, as shipped.
			jenv.globals["frappe"]["render_template"] = safe_render_template

		methods, filters = get_jinja_hooks()
		jenv.globals.update(methods or {})
		jenv.filters.update(filters or {})

		setattr(frappe.local, local_key, jenv)

	return getattr(frappe.local, local_key, None)


# //// Neoffice ▼▼▼ — added (neoffice-maintenance#3807), see get_jenv: the names a document's field shares with dict
_DICT_METHODS = frozenset(name for name in dir(dict) if not name.startswith("_"))
# //// Neoffice ▲▲▲


def get_template(path):
	return get_jenv().get_template(path)


def get_email_from_template(name, args):
	from jinja2 import TemplateNotFound

	args = args or {}
	try:
		message = get_template("templates/emails/" + name + ".html").render(args)
	except TemplateNotFound as e:
		raise e

	try:
		text_content = get_template("templates/emails/" + name + ".txt").render(args)
	except TemplateNotFound:
		text_content = None

	return (message, text_content)


def validate_template(html, restrict_globals=None):
	"""Throws exception if there is a syntax error in the Jinja Template"""
	from jinja2 import TemplateSyntaxError

	import frappe

	if not html:
		return
	jenv = get_jenv(restrict_globals=restrict_globals)
	try:
		jenv.from_string(html)
	except TemplateSyntaxError as e:
		frappe.throw(f"Syntax error in template as line {e.lineno}: {e.message}")


def render_template(template, context=None, is_path=None, safe_render=True, *, restrict_globals=None):
	"""Render a template using Jinja

	:param template: path or HTML containing the jinja template
	:param context: dict of properties to pass to the template
	:param is_path: (optional) assert that the `template` parameter is a path
	:param safe_render: (optional) prevent server side scripting via jinja templating
	:param restrict_globals: (optional) restrict globals in template rendering to render only globals.
	"""

	from jinja2 import TemplateError

	from frappe import _, throw

	if not template:
		return ""

	if context is None:
		context = {}

	if is_path or guess_is_path(template):
		return get_jenv().get_template(template).render(context)
	else:
		if safe_render and ".__" in template:
			throw(_("Illegal template"))
		try:
			with safe_render_flags():
				return get_jenv(restrict_globals=restrict_globals).from_string(template).render(context)
		except TemplateError:
			_throw_render_error(_("Jinja Template Error"), template=template)


def _throw_render_error(title, template=None, exc=frappe.ValidationError):
	"""Show the traceback only to users allowed to see it; log it for everyone else."""
	import html

	from frappe.utils.logger import get_logger
	from frappe.utils.response import is_traceback_allowed

	traceback = frappe.get_traceback()
	if is_traceback_allowed():
		source = f"<pre>{html.escape(template)}</pre>" if template else ""
		msg = f"{source}<pre>{html.escape(traceback)}</pre>"
	else:
		get_logger("render-template").error(f"{title}\n{traceback}")
		msg = frappe._("There was an error while rendering this template.")

	frappe.throw(msg, title=title, exc=exc)


def guess_is_path(template):
	# template can be passed as a path or content
	# if its single line and ends with a html, then its probably a path
	if "\n" not in template and "." in template:
		extn = template.rsplit(".")[-1]
		if extn in ("html", "css", "scss", "py", "md", "json", "js", "xml", "txt"):
			return True

	return False


def get_jloader():
	import frappe

	if not getattr(frappe.local, "jloader", None):
		from jinja2 import ChoiceLoader, PackageLoader, PrefixLoader

		apps = frappe.get_hooks("template_apps")
		if not apps:
			apps = list(
				reversed(
					frappe.local.flags.web_pages_apps or frappe.get_installed_apps(_ensure_on_bench=True)
				)
			)

		if "frappe" not in apps:
			apps.append("frappe")

		frappe.local.jloader = ChoiceLoader(
			# search for something like app/templates/...
			[PrefixLoader({app: PackageLoader(app, ".") for app in apps})]
			# search for something like templates/...
			+ [PackageLoader(app, ".") for app in apps]
		)

	return frappe.local.jloader


def set_filters(jenv):
	import frappe
	from frappe.utils import cint, cstr, flt

	jenv.filters.update(
		{
			"json": frappe.as_json,
			"len": len,
			"int": cint,
			"str": cstr,
			"flt": flt,
		}
	)


def get_jinja_hooks():
	"""Returns a tuple of (methods, filters) each containing a dict of method name and method definition pair."""
	import frappe

	if not getattr(frappe.local, "site", None):
		return (None, None)

	from inspect import getmembers, isfunction
	from types import FunctionType, ModuleType

	def get_obj_dict_from_paths(object_paths):
		out = {}
		for obj_path in object_paths:
			try:
				obj = frappe.get_module(obj_path)
			except ModuleNotFoundError:
				obj = frappe.get_attr(obj_path)

			if isinstance(obj, ModuleType):
				functions = getmembers(obj, isfunction)
				for function_name, function in functions:
					# skip functions merely imported into this module, not defined here
					if function.__module__ == obj.__name__:
						out[function_name] = function
			elif isinstance(obj, FunctionType):
				function_name = obj.__name__
				out[function_name] = obj
		return out

	values = frappe.get_hooks("jinja")
	methods, filters = values.get("methods", []), values.get("filters", [])

	method_dict = get_obj_dict_from_paths(methods)
	filter_dict = get_obj_dict_from_paths(filters)

	return method_dict, filter_dict


@contextmanager
def safe_render_flags():
	if frappe.flags.in_render_safe_exec is None:
		frappe.flags.in_render_safe_exec = 0

	frappe.flags.in_render_safe_exec += 1

	try:
		yield
	finally:
		# Always ensure that the flag is decremented
		frappe.flags.in_render_safe_exec -= 1
