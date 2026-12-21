import sys
from collections.abc import Callable
from functools import lru_cache, wraps
from inspect import _empty, isclass
from types import EllipsisType

# //// Neoffice — added get_type_hints to resolve PEP 563 deferred (stringified) annotations before the ForwardRef/str skip below, so whitelisted endpoints on modules using `from __future__ import annotations` get argument checking again (48b6d2dde2 "fix(typing): deferred annotations no longer skip the whole argument check")
from typing import TYPE_CHECKING, ForwardRef, TypeVar, Union, get_type_hints

import frappe
from frappe.exceptions import FrappeTypeError

if TYPE_CHECKING:
	from pydantic import ConfigDict

SLACK_DICT = {
	bool: (int, bool, float),
}
T = TypeVar("T")
ForwardRefOrStr = ForwardRef | str


# ConfigDict is a TypedDict, so at runtime it's just a plain dict and TypeAdapter accepts
# this literal. Calling ConfigDict() would drag pydantic (~6MB) into `import frappe`.
FrappePydanticConfig: "ConfigDict" = {"arbitrary_types_allowed": True}


def is_mock(value) -> bool:
	mock = sys.modules.get("unittest.mock")
	return mock is not None and isinstance(value, mock.Mock)


def validate_argument_types(func: Callable, apply_condition: Callable | None = None):
	@wraps(func)
	def wrapper(*args, **kwargs):
		"""Validate argument types of whitelisted functions.

		:param args: Function arguments.
		:param kwargs: Function keyword arguments."""

		if apply_condition is None or apply_condition():
			args, kwargs = transform_parameter_types(func, args, kwargs)

		return func(*args, **kwargs)

	return wrapper


def qualified_name(obj) -> str:
	"""
	Return the qualified name (e.g. package.module.Type) for the given object.

	Builtins and types from the :mod:typing package get special treatment by having the module
	name stripped from the generated name.

	"""
	discovered_type = obj if isclass(obj) else type(obj)
	module, qualname = discovered_type.__module__, discovered_type.__qualname__

	if module in {"typing", "types"}:
		return obj
	elif module in {"builtins"}:
		return qualname
	else:
		return f"{module}.{qualname}"


def raise_type_error(
	func: callable,
	arg_name: str,
	arg_type: type,
	arg_value: object,
	current_exception: Exception | None = None,
):
	"""
	Raise a TypeError with a message that includes the name of the argument, the expected type
	and the actual type of the value passed.

	"""
	module, qualname = func.__module__, func.__qualname__
	raise FrappeTypeError(
		f"Argument '{arg_name}' in '{module}.{qualname}' should be of type '{qualified_name(arg_type)}' but got "
		f"'{qualified_name(arg_value)}' instead."
	) from current_exception


@lru_cache(maxsize=2048)
def TypeAdapter(type_):
	from pydantic import PydanticUserError
	from pydantic import TypeAdapter as PydanticTypeAdapter

	try:
		return PydanticTypeAdapter(type_, config=FrappePydanticConfig)
	except PydanticUserError as e:
		# Cannot set config for types BaseModel, TypedDict and dataclass
		if e.code == "type-adapter-config-unused":
			return PydanticTypeAdapter(type_)

		raise e


# //// Neoffice — resolve string annotations before the ForwardRef|str skip below.
# //// A module carrying `from __future__ import annotations` (PEP 563) stores EVERY
# //// annotation as a string, and that skip then dropped the WHOLE argument check —
# //// silently. 604 whitelisted endpoints of the fleet were in that case (431 in
# //// suite alone, plus payments, nora, letters, wiki, pos_next…): not one of their
# //// arguments was checked at the request boundary (tracker #244).
# //// Upstream carries the same skip and never noticed, because upstream's own
# //// whitelisted modules do not use PEP 563 — so this hunk is INERT wherever
# //// annotations are already objects, which is all of upstream's code. Re-apply it
# //// at the v16 merge; it becomes a true no-op only once Python resolves
# //// annotations lazily (PEP 649, 3.14+) or the modules drop the graft.
# //// A wrong value is then refused as upstream refuses it everywhere: the staged report-only mode left with
# //// its site key `strict_deferred_type_checks` on 15.12.2026 (no site key, rule N4).
def _resolved_annotations(func: Callable, annotations: dict) -> tuple[dict, bool]:
	"""Resolve PEP 563 annotations. Returns (annotations, whether they were strings).

	Best effort: an annotation naming something unresolvable stays a string and is
	skipped exactly as before, so nothing can start failing that did not already.
	"""
	if not any(isinstance(v, str) for v in annotations.values()):
		return annotations, False

	cached = getattr(func, "__neoffice_type_hints__", None)
	if cached is None:
		try:
			cached = get_type_hints(func)
		except Exception:  # unresolvable hint: keep the old behaviour
			cached = annotations
		try:
			func.__neoffice_type_hints__ = cached
		except Exception:  # builtins and slots cannot carry an attribute; fine
			pass

	return cached, cached is not annotations


# //// Neoffice — our staged report-only mode (_enforce_deferred_annotations, _report_deferred_type_error) left
# //// with its site key `strict_deferred_type_checks` on 15.12.2026: a wrong value is refused at every site.
def transform_parameter_types(func: Callable, args: tuple, kwargs: dict):
	"""
	Validate the types of the arguments passed to a function with the type annotations
	defined on the function.
	"""

	annotations = func.__annotations__

	if (
		not (args or kwargs)
		or not annotations
		# No input validations to perform
		or (len(annotations) == 1 and "return" in annotations)
	):
		return args, kwargs

	from pydantic import ValidationError as PydanticValidationError

	# //// Neoffice — PEP 563 annotations are resolved first (see _resolved_annotations); a wrong value is then
	# //// refused as upstream refuses it on every other endpoint, at every site (no site key since 15.12.2026)
	annotations, _deferred = _resolved_annotations(func, annotations)

	new_args, new_kwargs = list(args), kwargs

	if args:
		# generate kwargs dict from args
		arg_names = func.__code__.co_varnames[: func.__code__.co_argcount]
		prepared_args = dict(zip(arg_names, args, strict=False))

		if kwargs:
			# update prepared_args with kwargs
			prepared_args.update(kwargs)

	else:
		prepared_args = kwargs

	# check if type hints dont match the default values
	func_params = frappe._get_cached_signature_params(func)[0]

	# check if the argument types are correct
	for current_arg, current_arg_type in annotations.items():
		if current_arg not in prepared_args:
			continue

		current_arg_value = prepared_args[current_arg]

		# if the type is a ForwardRef or str, ignore it
		if isinstance(current_arg_type, ForwardRefOrStr):
			continue
		elif any(isinstance(x, ForwardRefOrStr) for x in getattr(current_arg_type, "__args__", [])):
			continue
		# ignore unittest.mock objects
		elif is_mock(current_arg_value):
			continue

		# allow slack for Frappe types
		if current_arg_type in SLACK_DICT:
			current_arg_type = SLACK_DICT[current_arg_type]

		param_def = func_params.get(current_arg)

		# add default value's type in acceptable types
		if param_def.default is not _empty:
			if isinstance(current_arg_type, tuple):
				if type(param_def.default) not in current_arg_type:
					current_arg_type += (type(param_def.default),)
				current_arg_type = Union[current_arg_type]  # noqa: UP007

			elif param_def.default != current_arg_type:
				current_arg_type = Union[current_arg_type, type(param_def.default)]  # noqa: UP007
		elif isinstance(current_arg_type, tuple):
			current_arg_type = Union[current_arg_type]  # noqa: UP007

		# validate the type set using pydantic - raise a TypeError if Validation is raised or Ellipsis is returned
		try:
			current_arg_value_after = TypeAdapter(current_arg_type).validate_python(current_arg_value)
		except (TypeError, PydanticValidationError) as e:
			# //// Neoffice — refused at every site: the report-only mode left with its site key on 15.12.2026
			raise_type_error(func, current_arg, current_arg_type, current_arg_value, current_exception=e)

		if isinstance(current_arg_value_after, EllipsisType):
			# //// Neoffice — idem
			raise_type_error(func, current_arg, current_arg_type, current_arg_value)

		# update the args and kwargs with possibly casted value
		if current_arg in kwargs:
			new_kwargs[current_arg] = current_arg_value_after
		else:
			new_args[arg_names.index(current_arg)] = current_arg_value_after

	return new_args, new_kwargs
