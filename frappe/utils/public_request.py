# //// Neoffice — added file (no upstream equivalent): a request the server makes to an address that a site's content
# //// names reaches a public server only, the one checked when the connection is made (neoffice-maintenance#3809).
"""Outbound requests to public addresses only.

A webhook's URL, a server script's request, a template's request, the image of a File with a remote URL, a Connected
App's OpenID address, a Slack hook: the site writes the address and the server reads it. With no limit, a site makes
the server read what only the server reaches: a service on loopback, the private network, the cloud's metadata
address, the ports of another site on a multi-site bench, or the site itself through loopback, where a request counts
as local. So:

- http or https only, with a server name;
- every address the name leads to must be public: one private answer among public ones is enough to refuse;
  an address of the server's own interfaces is not public, even when the Internet reaches it;
- the connection goes to an address checked at the moment it is made, for each redirect too: a name that answers
  public first and private the second time ("DNS rebinding") gets nothing;
- no proxy, from the environment or given: a proxy resolves the name itself, past the check.

Code that calls an address the code itself chose (an app's integration, the site calling itself) keeps
frappe.utils.get_request_session(). Model: the theme's calendar reader (neoffice_theme/feed_fetch.py).
"""

import ipaddress
import socket
import time
from urllib.parse import urlsplit

import psutil
import requests
from requests.adapters import HTTPAdapter
from urllib3.connection import HTTPConnection, HTTPSConnection
from urllib3.connectionpool import HTTPConnectionPool, HTTPSConnectionPool
from urllib3.exceptions import ConnectTimeoutError, NameResolutionError, NewConnectionError
from urllib3.util import Retry
from urllib3.util.connection import create_connection

import frappe
from frappe import _

ALLOWED_SCHEMES = frozenset({"http", "https"})

# Ranges Python's `is_global` does not agree on from one version to the next, and the IPv6 forms that carry an IPv4
# address inside: none of them is a public server.
_NEVER_PUBLIC = tuple(
	ipaddress.ip_network(network)
	for network in (
		"100.64.0.0/10",  # shared address space of carriers
		"192.0.0.0/24",  # IETF protocol assignments
		"198.18.0.0/15",  # benchmarking
		"240.0.0.0/4",  # reserved
		"64:ff9b::/96",  # NAT64
		"2001::/32",  # Teredo
		"2002::/16",  # 6to4
	)
)


_server_addresses_read: dict = {}


def server_addresses() -> frozenset:
	"""The addresses of this server's own network interfaces, public ones included (read every five minutes).

	A request to one of them reaches the server itself: a service that listens on every interface answers it,
	past a firewall that filters only what comes from outside."""
	if "at" not in _server_addresses_read or time.monotonic() - _server_addresses_read["at"] > 300:
		found = set()
		for items in psutil.net_if_addrs().values():
			for item in items:
				if item.family in (socket.AF_INET, socket.AF_INET6):
					try:
						found.add(ipaddress.ip_address(item.address.split("%", 1)[0]))
					except ValueError:
						continue
		_server_addresses_read.update(at=time.monotonic(), addresses=frozenset(found))
	return _server_addresses_read["addresses"]


class NonPublicAddressError(frappe.ValidationError):
	"""The address does not lead to a public server: nothing was sent to it."""


def is_public_address(text: str) -> bool:
	"""Whether `text` is the IP address of a public server."""
	try:
		# an IPv6 address may carry its interface: fe80::1%eth0
		address = ipaddress.ip_address(str(text).split("%", 1)[0])
	except ValueError:
		return False
	if address.version == 6 and address.ipv4_mapped is not None:
		address = address.ipv4_mapped
	if address in server_addresses():
		return False
	if (
		address.is_loopback
		or address.is_private
		or address.is_link_local
		or address.is_multicast
		or address.is_reserved
		or address.is_unspecified
		# fec0::/10, the private network of the first IPv6, which Python calls global
		or (address.version == 6 and address.is_site_local)
	):
		return False
	return address.is_global and not any(address in network for network in _NEVER_PUBLIC)


def public_addresses(host: str, port: int | None) -> list[str]:
	"""The addresses `host` leads to, all of them public, or NonPublicAddressError.

	A name that does not resolve raises the socket's own error, as a connection would."""
	found = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
	addresses = list(dict.fromkeys(item[4][0] for item in found))
	if not addresses or not all(is_public_address(address) for address in addresses):
		raise NonPublicAddressError(_("The address {0} does not lead to a public server.").format(host))
	return addresses


def check_public_url(url: str) -> None:
	"""Refuse, with a message for whoever wrote it, an address that is not http(s) or leads to a non-public server.

	The early, readable check (a webhook being saved, a request about to start): the connection checks again when it
	is made. A name that does not resolve now passes here; its request fails as it always did."""
	try:
		parts = urlsplit(url or "")
		port = parts.port
	except ValueError:
		frappe.throw(_("The address is not valid."), NonPublicAddressError)
	if parts.scheme not in ALLOWED_SCHEMES or not parts.hostname:
		frappe.throw(
			_("Only an http or https address with a server name can be called."), NonPublicAddressError
		)
	try:
		public_addresses(parts.hostname, port or (443 if parts.scheme == "https" else 80))
	except NonPublicAddressError as refused:
		frappe.throw(str(refused), NonPublicAddressError)
	except (OSError, UnicodeError):
		return


class _PublicOnlyConnectionMixin:
	"""Resolves the name itself, checks every answer, and connects to an address it checked.

	The name stays the name for the Host header and the certificate: only the socket goes to the address."""

	def _new_conn(self):
		try:
			addresses = public_addresses(self._dns_host, self.port)
		except (OSError, UnicodeError) as error:
			raise NameResolutionError(self.host, self, error) from error
		error = None
		for address in addresses:
			try:
				return create_connection(
					(address, self.port),
					self.timeout,
					source_address=self.source_address,
					socket_options=self.socket_options,
				)
			except OSError as caught:
				error = caught
		if isinstance(error, TimeoutError):
			raise ConnectTimeoutError(
				self, f"Connection to {self.host} timed out. (connect timeout={self.timeout})"
			) from error
		raise NewConnectionError(self, f"Failed to establish a new connection: {error}") from error


class _PublicOnlyHTTPConnection(_PublicOnlyConnectionMixin, HTTPConnection):
	pass


class _PublicOnlyHTTPSConnection(_PublicOnlyConnectionMixin, HTTPSConnection):
	pass


class _PublicOnlyHTTPPool(HTTPConnectionPool):
	ConnectionCls = _PublicOnlyHTTPConnection


class _PublicOnlyHTTPSPool(HTTPSConnectionPool):
	ConnectionCls = _PublicOnlyHTTPSConnection


class PublicOnlyAdapter(HTTPAdapter):
	"""A transport adapter whose connections reach public servers only, without a proxy."""

	def init_poolmanager(self, *args, **kwargs):
		super().init_poolmanager(*args, **kwargs)
		self.poolmanager.pool_classes_by_scheme = {"http": _PublicOnlyHTTPPool, "https": _PublicOnlyHTTPSPool}

	def proxy_manager_for(self, proxy, **proxy_kwargs):
		raise NonPublicAddressError(
			_("A request to an address written in the site does not go through a proxy.")
		)


def public_session(max_retries: int = 0) -> requests.Session:
	"""A requests session that reaches public servers only (see the module's docstring).

	`max_retries` as frappe.utils.get_request_session(): retries on a failed connection or an HTTP 500, never on a
	refused address."""
	session = requests.Session()
	# a proxy named in the environment would resolve the name itself, past the check
	session.trust_env = False
	retries = Retry(total=max_retries, status_forcelist=[500]) if max_retries else 0
	adapter = PublicOnlyAdapter(max_retries=retries)
	session.mount("http://", adapter)
	session.mount("https://", adapter)
	return session
