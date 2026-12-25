# Copyright (c) 2026, Neoservice and contributors
# License: MIT. See LICENSE
# //// Neoffice — added file (no upstream equivalent, develop of 2026-12-24 included): what a process may write in the
# //// document cache that every process reads. Upstream writes there whatever it has just loaded. A request begun before a
# //// save still reads the database as it was (REPEATABLE READ); when it asked for the document after the save had emptied
# //// the cache, it put the old one back, and the whole site was served the old setting until the next save or clear-cache
# //// (4 saves out of 8 on a loaded instance). To remove if upstream comes to refuse such a write itself.
"""Which documents a transaction may share with the other processes of the site.

Removing a document from the cache leaves a mark in Redis: the moment from which a transaction must have begun to see the
document as it is now. A transaction that began before keeps what it loaded for itself: it may be a state of the database
that is gone. The mark is read and the document written in one step inside Redis, so that a save that lands between the two
is never missed.

Reading a cached document does not come through here, and costs what it always did.

The same rule serves what is kept per key under one name (`cache.hset`): the user permissions of each account.
"""

import hashlib
import pickle
import time

import redis

import frappe

ALL_DOCUMENTS = "document_cache::"

# A transaction older than this shares nothing: the mark it should have met may be gone. It is the time a request or a job
# of the default queue has, so only the long jobs are concerned, and they keep what they read for themselves.
SHARED_WITHIN = 300
MARK_LIFETIME = SHARED_WITHIN + 30

# The mark keeps the latest moment: two saves may leave theirs in the other order.
MARK_AND_REMOVE = """
local marked_at = redis.call('GET', KEYS[1])
if not marked_at or tonumber(marked_at) < tonumber(ARGV[1]) then
	redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
end
if KEYS[2] then
	if ARGV[3] then
		redis.call('HDEL', KEYS[2], ARGV[3])
	else
		redis.call('DEL', KEYS[2])
	end
end
"""

SHARE_UNLESS_CLEARED = """
for _, cleared_at in ipairs(redis.call('MGET', KEYS[2], KEYS[3], KEYS[4])) do
	if cleared_at and tonumber(cleared_at) > tonumber(ARGV[2]) then
		return 0
	end
end
if ARGV[3] == '' then
	redis.call('SET', KEYS[1], ARGV[1])
else
	redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
end
return 1
"""

SHARE_FIELD_UNLESS_CLEARED = """
local cleared_at = redis.call('GET', KEYS[2])
if cleared_at and tonumber(cleared_at) > tonumber(ARGV[2]) then
	return 0
end
redis.call('HSET', KEYS[1], ARGV[3], ARGV[1])
return 1
"""


def mark_cleared(prefix: str, being_changed: bool = False) -> None:
	"""Say that the documents whose cache key begins with `prefix` are being removed from the cache.

	To call BEFORE removing them: what an early transaction wrote before the mark is then removed, and what it would write
	after is refused.

	:param being_changed: The current transaction is changing them, and has not committed. It does not share them either:
	        nobody else may see them yet, and nobody would remove them if its process were killed.
	"""
	_forget_own(prefix)
	_mark_and_remove(being_changed, _mark(prefix))


def mark_all_cleared() -> None:
	"""Say that every document is being removed from the cache, and remove them once more when the transaction ends.

	`frappe.clear_cache()` is often called before the commit (a rename changes by SQL the documents that name the renamed
	one). A request begun before that commit still reads them as they were, and the mark left here dates from the start of
	the current transaction: it would not stop it.
	"""
	mark_cleared(ALL_DOCUMENTS)
	db = getattr(frappe.local, "db", None)
	for callbacks in (getattr(db, "after_commit", None), getattr(db, "after_rollback", None)):
		if callbacks is not None and _remove_all not in callbacks._functions:
			callbacks.add(_remove_all)


def _remove_all() -> None:
	mark_cleared(ALL_DOCUMENTS)
	frappe.cache.delete_keys(ALL_DOCUMENTS)


def _forget_own(prefix: str) -> None:
	"""Remove what this request kept for itself: `delete_keys`, which the caller runs next, finds the keys in Redis, and
	a document that was not shared is not there. The request went on with the document as it was before its own save."""
	begins = frappe.cache.make_key(prefix)
	for key in [key for key in frappe.local.cache if isinstance(key, bytes) and key.startswith(begins)]:
		del frappe.local.cache[key]

	if prefix == ALL_DOCUMENTS:
		# Frappe 16: those `client_cache.get_doc` keeps for the transaction. `clear_document_cache` drops one doctype's.
		for kept in getattr(getattr(frappe.local, "db", None), "value_cache", {}).values():
			if isinstance(kept, dict):
				kept.pop("own_documents", None)


def remove_document(key: str, being_changed: bool = False) -> None:
	"""Remove one document from the cache and leave its mark, in one step. See `mark_cleared`."""
	redis_key = frappe.cache.make_key(key)
	frappe.local.cache.pop(redis_key, None)
	_mark_and_remove(being_changed, _mark(key), redis_key)


def remove_field(name: str, key: str, being_changed: bool = False) -> None:
	"""`remove_document` for one key of what `cache.hset` keeps under `name`."""
	redis_name = frappe.cache.make_key(name)
	(frappe.local.cache.get(redis_name) or {}).pop(key, None)
	_mark_and_remove(being_changed, _mark(f"{name}::{key}"), redis_name, field=key)


def share_field(name: str, key: str, value) -> bool:
	"""`cache.hset`, for this request alone when `value` may be out of date. Return True if every process reads it."""
	redis_name = frappe.cache.make_key(name)
	frappe.local.cache.setdefault(redis_name, {})[key] = value

	started_at = _transaction_start()
	if time.time() - started_at > SHARED_WITHIN:
		return False

	try:
		return bool(
			frappe.cache.eval(
				SHARE_FIELD_UNLESS_CLEARED,
				2,
				redis_name,
				_mark(f"{name}::{key}"),
				pickle.dumps(value),
				repr(started_at),
				key,
			)
		)
	except redis.exceptions.ConnectionError:
		return False


def _mark_and_remove(being_changed: bool, *keys: bytes, field: str | None = None) -> None:
	# Whatever is committed was committed before the current transaction began (a commit begins the next one): a
	# transaction as young as this one sees it.
	moment = time.time() if being_changed else _transaction_start()
	try:
		fields = [] if field is None else [field]
		frappe.cache.eval(MARK_AND_REMOVE, len(keys), *keys, repr(moment), MARK_LIFETIME, *fields)
	except redis.exceptions.ConnectionError:
		pass


def share_document(key: str, doc, expires_in_sec: int | None = None, cache=None) -> bool:
	"""Write `doc` in the cache every process reads, or keep it for this request if it may be out of date.

	:param cache: The Redis client to write with, `frappe.cache` if not given.

	Return True if it was shared.
	"""
	cache = frappe.cache if cache is None else cache
	local_key = cache.make_key(key)
	# Kept by the request even when it expires in Redis, unlike what RedisWrapper.set_value does: a document found in
	# Redis is kept too, and one just loaded was asked for a second time.
	frappe.local.cache[local_key] = doc
	return _write_unless_cleared(cache, key, local_key, doc, expires_in_sec)


def _write_unless_cleared(cache, key: str, redis_key: bytes, doc, expires_in_sec: int | None) -> bool:
	started_at = _transaction_start()
	if time.time() - started_at > SHARED_WITHIN:
		return False

	doctype_prefix = key[: key.index("::", len(ALL_DOCUMENTS)) + 2]
	try:
		return bool(
			cache.eval(
				SHARE_UNLESS_CLEARED,
				4,
				redis_key,
				_mark(key),
				_mark(doctype_prefix),
				_mark(ALL_DOCUMENTS),
				pickle.dumps(doc, protocol=pickle.HIGHEST_PROTOCOL),
				repr(started_at),
				expires_in_sec or "",
			)
		)
	except redis.exceptions.ConnectionError:
		return False


def _transaction_start() -> float:
	# None: no connection was opened, so nothing was read from the database
	return getattr(getattr(frappe.local, "db", None), "transaction_started_at", None) or time.time()


def _mark(prefix: str) -> bytes:
	# hashed, so that no wildcard on a doctype's name (`*Item*`, clear_doctype_cache) removes a mark with the documents
	digest = hashlib.sha1(prefix.encode(), usedforsecurity=False).hexdigest()
	return frappe.cache.make_key(f"documents_cleared_at::{digest}")
