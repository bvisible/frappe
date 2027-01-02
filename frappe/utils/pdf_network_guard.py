# //// Neoffice — added file (no upstream equivalent): what a PDF engine may load (neoffice-maintenance#3827).
"""What a PDF engine may load.

The HTML of a print is written in the site (a print format, a letter head, a field). The engine loads what it cites,
and wkhtmltopdf prints the answer in the document: a print could show what a service listening only on the server
answers (the browser's debugging port, qdrant, socket.io), and on a multi-site bench what the server serves to the
other sites. So an engine loads:

- the site itself, at its own name or at one of its other domains (`domains` in site_config), on port 80, 443 or
  the port of its address;
- a public server, at an address checked when the connection is made (frappe/utils/public_request.py);
- a host upstream's `pdf_allowed_hosts` names (16.69), on any port, as upstream reads it. A public server needs no such
  setting here;

and nothing else. A loopback, private, link-local or metadata address, or one of the server's own interfaces, is
refused at once: it never holds the render.

wkhtmltopdf has no hook on the requests it makes. So it is given a SOCKS5 proxy that lives in the worker for one render,
by its `proxy` option (`guarded_proxy`, pdf.py). Every connection goes through the proxy, after a redirect too; the
proxy checks the name and connects to the address it checked. Chrome had the same proxy until 16.69: upstream now gives
it no network at all, and answers each of its requests itself (pdf_generator/page.py: the site's files from disk, a
public server through the guarded session, whose address check is ours).

Both engines skip an image or a style sheet they may not load and go on. A frame wkhtmltopdf may not load fails the
render, as an unreachable frame always did, and `throw_if_refused` then names the address to the person.
"""

import contextlib
import selectors
import socket
import struct
import threading
from urllib.parse import urlsplit

import frappe
from frappe import _
from frappe.utils.public_request import is_public_address

CONNECT_TIMEOUT = 5  # seconds to reach a server; past that the resource is missing and the render goes on
IDLE_TIMEOUT = 60  # a tunnel with no traffic for a minute is closed
CLOSE_GRACE = 0.3  # seconds the engine has to close first, once the server has closed after its answer
_ALLOWED, _REFUSED, _UNREACHABLE, _NOT_SUPPORTED = 0, 2, 5, 7  # SOCKS5 replies (RFC 1928)


def own_site() -> tuple[str, frozenset]:
	"""The name of the site and the ports it serves itself on."""
	url = urlsplit(frappe.utils.get_url())
	ports = {80, 443}
	with contextlib.suppress(ValueError):
		if url.port:
			ports.add(url.port)
	return (url.hostname or "").lower().rstrip("."), frozenset(ports)


def other_domains() -> frozenset:
	"""The other names the site is served at: the ones upstream 16 lets wkhtmltopdf reach (pdf.py)."""
	from frappe.utils.pdf import _pdf_bypass_proxy_hosts

	return frozenset(host.lower().rstrip(".") for host in _pdf_bypass_proxy_hosts())


def named_hosts() -> frozenset:
	"""The hosts upstream's setting lets a print load from (`pdf_allowed_hosts`, checked by _pdf_bypass_proxy_hosts)."""
	from frappe.utils.pdf import _hostname

	hosts = (_hostname(host) for host in frappe.conf.pdf_allowed_hosts or [])
	return frozenset(host.lower().rstrip(".") for host in hosts if host)


def allowed_addresses(
	host: str,
	port: int,
	site: tuple[str, frozenset],
	domains: frozenset = frozenset(),
	named: frozenset = frozenset(),
) -> list[str]:
	"""The addresses an engine may connect to for (host, port), or an empty list. `site` is own_site()."""
	name = (host or "").lower().rstrip(".")
	if not name:
		return []
	try:
		found = socket.getaddrinfo(name, port, type=socket.SOCK_STREAM)
	except (OSError, UnicodeError):
		return []
	addresses = list(dict.fromkeys(item[4][0] for item in found))
	if name in named or ((name == site[0] or name in domains) and port in site[1]):
		return addresses
	if addresses and all(is_public_address(address) for address in addresses):
		return addresses
	return []


def start_guard() -> "_Socks5Guard":
	"""A SOCKS5 proxy for one render, started: it lets through allowed addresses only. Stop it with stop()."""
	# read here, in the request's thread: the guard's threads have no site
	guard = _Socks5Guard(own_site(), other_domains(), named_hosts())
	guard.start()
	return guard


@contextlib.contextmanager
def guarded_proxy():
	"""start_guard() for the time of a block: one wkhtmltopdf render, given the guard's url as its `proxy`."""
	guard = start_guard()
	try:
		yield guard
	finally:
		guard.stop()


class _Socks5Guard:
	"""A SOCKS5 server on loopback for one render: CONNECT only, without authentication, to allowed addresses."""

	def __init__(self, site, domains=frozenset(), named=frozenset()):
		self.site = site
		self.domains = domains
		self.named = named
		self.refused = []
		self._listener = socket.create_server(("127.0.0.1", 0))
		self._listener.settimeout(0.2)
		self._closing = threading.Event()
		self._thread = threading.Thread(target=self._serve, name="pdf-network-guard", daemon=True)
		self.url = "socks5://127.0.0.1:%d" % self._listener.getsockname()[1]

	def start(self):
		self._thread.start()

	def stop(self):
		"""Close the proxy, and log what it refused (deferred: the log survives the rollback of a failed print)."""
		self._closing.set()
		self._thread.join(timeout=2)
		self._listener.close()
		if self.refused:
			frappe.log_error(
				"PDF engine refused an address",
				"A print cited addresses that are neither the site nor a public server; they were not loaded:\n"
				+ "\n".join(sorted(set(self.refused))),
				defer_insert=True,
			)

	def throw_if_refused(self):
		"""Stop the print with a message that names the addresses the proxy refused, if it refused any."""
		if not self.refused:
			return
		addresses = ", ".join(frappe.utils.escape_html(item) for item in sorted(set(self.refused)))
		frappe.throw(
			_(
				"This print cites {0}, which is neither this site nor a public server, so it is not loaded. "
				"Remove it from the print format, the letter head or the document."
			).format(addresses),
			title=_("Address not loaded"),
		)

	def _serve(self):
		while not self._closing.is_set():
			try:
				client, _address = self._listener.accept()
			except TimeoutError:
				continue
			except OSError:
				return
			threading.Thread(target=self._handle, args=(client,), daemon=True).start()

	def _handle(self, client):
		upstream = None
		try:
			client.settimeout(CONNECT_TIMEOUT * 2)
			version, count = _read(client, 2)
			methods = _read(client, count)
			if version != 5 or 0 not in methods:
				client.sendall(b"\x05\xff")
				return
			client.sendall(b"\x05\x00")
			_version, command, _reserved, kind = _read(client, 4)
			if kind == 1:
				host = socket.inet_ntop(socket.AF_INET, _read(client, 4))
			elif kind == 4:
				host = socket.inet_ntop(socket.AF_INET6, _read(client, 16))
			elif kind == 3:
				host = _read(client, _read(client, 1)[0]).decode("ascii", "replace")
			else:
				return _reply(client, _NOT_SUPPORTED)
			port = struct.unpack("!H", _read(client, 2))[0]
			if command != 1:
				return _reply(client, _NOT_SUPPORTED)
			addresses = allowed_addresses(host, port, self.site, self.domains, self.named)
			if not addresses:
				self.refused.append(f"{host}:{port}")
				return _reply(client, _REFUSED)
			upstream = _connect(addresses, port)
			if upstream is None:
				return _reply(client, _UNREACHABLE)
			_reply(client, _ALLOWED)
			_relay(client, upstream)
		except (OSError, ValueError, IndexError):
			pass
		finally:
			for sock in (client, upstream):
				if sock is not None:
					sock.close()


def _read(sock, size):
	data = b""
	while len(data) < size:
		chunk = sock.recv(size - len(data))
		if not chunk:
			raise ConnectionError("the connection closed")
		data += chunk
	return data


def _reply(client, code):
	client.sendall(bytes([5, code, 0, 1, 0, 0, 0, 0, 0, 0]))


def _connect(addresses, port):
	for address in addresses:
		try:
			return socket.create_connection((address, port), timeout=CONNECT_TIMEOUT)
		except OSError:
			continue
	return None


def _relay(client, upstream):
	client.settimeout(None)
	upstream.settimeout(None)
	with selectors.DefaultSelector() as selector:
		selector.register(client, selectors.EVENT_READ, upstream)
		selector.register(upstream, selectors.EVENT_READ, client)
		while True:
			events = selector.select(IDLE_TIMEOUT)
			if not events:
				return
			for key, _mask in events:
				data = key.fileobj.recv(65536)
				if not data:
					if key.fileobj is upstream:
						_let_the_engine_close_first(client)
					return
				key.data.sendall(data)


def _let_the_engine_close_first(client):
	"""Wait a moment for the engine to read the answer and close, when the server closed right after sending it.

	wkhtmltopdf behind a SOCKS proxy never ends when the close reaches it together with the end of an answer: the
	print then held its worker without limit (10 renders of 12, and none without the proxy). A server that keeps its
	connections open, as the site's nginx does, never showed it.
	"""
	client.settimeout(CLOSE_GRACE)
	with contextlib.suppress(TimeoutError):
		while client.recv(65536):
			pass
