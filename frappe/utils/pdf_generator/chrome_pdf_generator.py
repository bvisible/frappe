# //// Neoffice — on top of upstream 16 (the rest of our version-15 changes to this file are upstream's now):
# ////   add5272c95 2026-05-26 — atexit handler _terminate_chromium(): a Chromium started by a process is closed
# ////     when that process exits (headless_shell processes piled up after bench console/execute and worker restarts).
# ////   515e83888c 2026-05-27 — ONE shared Chromium (systemd chromium-pdf.service, common_site_config
# ////     chromium_remote_debugging_port) instead of one per worker: ensure_devtools_url(), used by browser.py and
# ////     utils/preview.py, re-reads the live DevTools URL (it changes on every restart).
# ////   4d8cefb1ae 2026-06-13 — fetch_devtools_url() is polled: silent on a refused connection, one error at the end.
# ////   b9790ecf10 2026-10-25 — the shared Chromium is always up: the generator waits for a restart in progress
# ////     (_wait_for_shared_chromium) and never starts it.
import atexit
import os
import platform
import signal
import subprocess
import threading
import time
from pathlib import Path

import psutil
import requests

import frappe
from frappe import _
from frappe.utils.data import cint
from frappe.utils.print_utils import find_or_download_chromium_executable

# TODO: close browser when worker is killed.


class ChromePDFGenerator:
	_instance = None
	_lock = threading.RLock()

	@classmethod
	def acquire(cls):
		"""Return (generator, token). Chromium stays open until the token is released."""
		with cls._lock:
			generator = cls()
			token = frappe.utils.random_string(10)
			generator.add_browser(token)
			return generator, token

	def release(self, token):
		with ChromePDFGenerator._lock:
			self.remove_browser(token)
			self._close_browser()

	def add_browser(self, browser):
		self._browsers.append(browser)

	def remove_browser(self, browser):
		if browser in self._browsers:
			self._browsers.remove(browser)

	def __new__(cls):
		# //// Neoffice — shared Chromium (systemd / remote): no owned process to check, keep the singleton.
		if cls._instance is not None and getattr(cls._instance, "_remote_mode", False):
			return cls._instance
		# Rebuild singleton when chromium subprocess is missing or has exited.
		# subprocess.Popen stays truthy after the underlying process dies, so
		# `not cls._instance._chromium_process` never trips — use poll() instead.
		if (
			cls._instance is None
			or cls._instance._chromium_process is None
			or cls._instance._chromium_process.poll() is not None
		):
			cls._instance = super().__new__(cls)
		return cls._instance

	def __init__(self):
		"""Initialize only once."""
		if hasattr(self, "_initialized"):  # Prevent multiple initializations
			return
		self._initialized = True  # Mark as initialized

		self._browsers = []
		self._chromium_process = None
		self._chromium_path = None
		self._devtools_url = None
		self._remote_mode = False  # //// Neoffice — see _initialize_chromium
		self._remote_port = 0
		self._initialize_chromium()

	def _initialize_chromium(self):
		# ideally browser is initailized from before request hook.
		# if _chromium_process is not available then initialize it.
		if self._chromium_process:
			return
		# get site config and load chromium settings.
		site_config = frappe.get_common_site_config()

		# only when we want to chromium on separate docker / server ( not implemented/tested yet )
		self.CHROMIUM_WEBSOCKET_URL = site_config.get("chromium_websocket_url", "")
		if self.CHROMIUM_WEBSOCKET_URL:
			frappe.logger("pdf").warning("Using external chromium websocket url. Make sure it is accessible.")
			self._remote_mode = True  # //// Neoffice — see __new__
			self._devtools_url = self.CHROMIUM_WEBSOCKET_URL
			return

		# //// Neoffice — shared Chromium managed by systemd on a fixed localhost debug port. Every worker connects to
		# //// the SAME instance instead of starting its own (about one Chromium per gunicorn worker: OOM, swap, then
		# //// a stale singleton and ConnectionRefused). The browser WebSocket URL comes from /json/version.
		self._remote_port = cint(site_config.get("chromium_remote_debugging_port", 0))
		if self._remote_port:
			self._remote_mode = True
			self._devtools_url = self.fetch_devtools_url(self._remote_port)
			return

		"""
		Number of allowed open websocket connections to chromium.
		This number will basically define how many concurrent requests can be handled by one chromium instance.
		#TODO: Implement/Modify logic to handle multiple chromium instance in one class / per worker. currently we are starting one chromium.
		"""
		self.CHROME_OPEN_CONNECTIONS = site_config.get("chromium_max_concurrent", 1)
		# if we want to use persistent ( long running ) chromium for all sites.
		# current approch starts chrome per worker process.
		# TODO: Better Implement logic to support for persistent chrome proccess.
		self.USE_PERSISTENT_CHROMIUM = site_config.get("use_persistent_chromium", False)
		#  time to wait for chromium to start and provide dev tools url used in _set_devtools_url.
		self.START_TIMEOUT = site_config.get("chromium_start_timeout", 10)
		# Allow a single PDF request to opt into interactive Chromium debugging in developer mode only.
		self.debug_mode = frappe.conf.developer_mode and bool(frappe.form_dict.get("pdf_debug"))

		self._chromium_path = find_or_download_chromium_executable()
		if self._verify_chromium_installation():
			if not self._devtools_url:
				self.start_chromium_process(debug=self.debug_mode)
				# //// Neoffice — closed when the owning process exits (bench console/execute, worker shutdown);
				# //// upstream 16 only reaps what was left behind, at the next start.
				atexit.register(self._terminate_chromium)

	def _verify_chromium_installation(self):
		"""Ensures Chromium is available and executable, raising clearer errors if not."""
		if not os.path.exists(self._chromium_path):
			frappe.throw(
				f"Chromium not available at the specified path. Please check the path: {self._chromium_path}"
			)
		if not os.access(self._chromium_path, os.X_OK):
			frappe.throw(f"Chromium not executable at {self._chromium_path}")
		return True

	def start_chromium_process(self, debug=False):
		"""
		Launches Chromium in headless mode with robust logging and error handling.
		chrome switches
		https://peter.sh/experiments/chromium-command-line-switches/

		NOTE: dbus issue in docker
		  https://source.chromium.org/chromium/chromium/src/+/main:content/app/content_main.cc;l=229-241?q=DBUS_SESSION_BUS_ADDRESS&ss=chromium
		"""
		self._reap_orphaned_chromium()
		try:
			if debug:
				command_args = [
					"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",  # path to locally installed chrome browser for debugging.
					"--remote-debugging-port=0",
					"--user-data-dir=/tmp/chromium-{}-user-data".format(
						frappe.local.site + frappe.utils.random_string(10)
					),
					"--disable-gpu",
					"--no-sandbox",
					"--no-first-run",
					"",
				]
			else:
				command_args = [
					self._chromium_path,
					# 0 will automatically select a random open port from the ephemeral port range.
					"--remote-debugging-port=0",
					"--disable-gpu",  # GPU is not available in production environment.
					"--in-process-gpu",
					"--enable-features=NetworkServiceInProcess2",
					"--disable-field-trial-config",
					"--disable-background-networking",
					"--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
					"--disable-background-timer-throttling",
					"--disable-backgrounding-occluded-windows",
					"--disable-back-forward-cache",
					"--disable-breakpad",
					"--disable-client-side-phishing-detection",
					"--disable-component-extensions-with-background-pages",
					"--disable-component-update",
					"--no-default-browser-check",
					"--disable-default-apps",
					"--disable-dev-shm-usage",
					"--disable-extensions",
					"--disable-features=ImprovedCookieControls,LazyFrameLoading,GlobalMediaControls,DestroyProfileOnBrowserClose,MediaRouter,DialMediaRouteProvider,AcceptCHFrame,AutoExpandDetailsElement,CertificateTransparencyComponentUpdater,AvoidUnnecessaryBeforeUnloadCheckSync,Translate,HttpsUpgrades,PaintHolding,ThirdPartyStoragePartitioning,LensOverlay,PlzDedicatedWorker",
					"--allow-pre-commit-input",
					"--disable-hang-monitor",
					"--disable-ipc-flooding-protection",
					"--disable-popup-blocking",
					"--disable-prompt-on-repost",
					"--disable-renderer-backgrounding",
					"--force-color-profile=srgb",
					"--metrics-recording-only",
					"--no-first-run",
					"--password-store=basic",
					"--use-mock-keychain",
					"--no-service-autorun",
					"--export-tagged-pdf",
					"--disable-search-engine-choice-screen",
					"--unsafely-disable-devtools-self-xss-warnings",
					"--enable-use-zoom-for-dsf=false",
					"--use-angle",
					"--headless",
					"--hide-scrollbars",
					"--mute-audio",
					"--blink-settings=primaryHoverType=2,availableHoverTypes=2,primaryPointerType=4,availablePointerTypes=4",
					"--no-sandbox",
					"--no-startup-window",
					# related to HeadlessExperimental flag enable when Implement Deterministic rendering. check page class for more info.
					# "--enable-surface-synchronization",
					# "--run-all-compositor-stages-before-draw",
					# "--disable-threaded-animation",
					# "--disable-threaded-scrolling",
					# "--disable-checker-imaging",
				]

			self._start_chromium_process(command_args)

		except Exception as e:
			frappe.log_error(f"Error starting Chromium: {e}")
			frappe.throw(_("Could not start Chromium. Check logs for details."))

	# Apply the decorator to monitor Chromium subprocess usage for development / debugging purposes.
	# it will print and write usage data to a file ( defaults to chrome_process_usage.json).
	# from print_designer.pdf_generator.monitor_subprocess import monitor_subprocess_usage
	# @monitor_subprocess_usage(interval=0.1)
	def _start_chromium_process(self, command_args):
		if platform.system().lower() == "windows":
			# hide cmd window
			startupinfo = subprocess.STARTUPINFO()
			startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
			startupinfo.wShowWindow = subprocess.SW_HIDE
			self._chromium_process = subprocess.Popen(
				command_args,
				stdout=subprocess.DEVNULL,
				stderr=subprocess.PIPE,
				startupinfo=startupinfo,
				text=True,
				errors="replace",
			)
		else:
			self._chromium_process = subprocess.Popen(
				command_args,
				stdout=subprocess.DEVNULL,
				stderr=subprocess.PIPE,
				text=True,
				errors="replace",
				start_new_session=True,
			)
		return self._chromium_process

	def _stop_chromium_process(self):
		self._signal_chromium()
		try:
			self._chromium_process.wait(timeout=5)
		except subprocess.TimeoutExpired:
			self._signal_chromium(kill=True)
			self._chromium_process.wait()
		self._chromium_process.stderr.close()

	def _signal_chromium(self, kill=False):
		process = self._chromium_process
		if platform.system().lower() == "windows":
			process.kill() if kill else process.terminate()
			return
		try:
			os.killpg(process.pid, signal.SIGKILL if kill else signal.SIGTERM)
		except ProcessLookupError:
			pass
		except PermissionError:
			process.kill() if kill else process.terminate()

	def _reap_orphaned_chromium(self):
		"""Kill chromium processes leaked by dead workers.

		Cleanup normally happens in the caller's `finally`, but a worker killed
		mid-render (dev auto-reload, SIGKILL, crash) never runs it and its
		chromium survives forever. Such processes are reparented to init, launchd
		or a subreaper like `systemd --user`, so before starting a new one kill
		every headless process of this bench's chromium binary whose parent is
		pid 1. For the binary downloaded into the bench, which nothing else runs,
		a parent that is neither a Python worker nor chromium itself counts too.
		"""
		chromium_path = os.path.realpath(self._chromium_path)
		owners = {psutil.Process().exe(), chromium_path}
		bench_chromium_dir = os.path.join(os.path.realpath(frappe.utils.get_bench_path()), "chromium", "")
		is_bench_chromium = chromium_path.startswith(bench_chromium_dir)
		for proc in psutil.process_iter(["exe", "ppid", "cmdline"]):
			try:
				if (
					proc.info["exe"] == chromium_path
					and "--headless" in (proc.info["cmdline"] or [])
					# //// Neoffice — only what a generator starts (random port): the shared systemd Chromium, on its
					# //// fixed port, has pid 1 for parent too and must not be reaped.
					and "--remote-debugging-port=0" in (proc.info["cmdline"] or [])
					and (
						proc.info["ppid"] == 1
						or (
							is_bench_chromium
							and os.path.realpath(psutil.Process(proc.info["ppid"]).exe()) not in owners
						)
					)
				):
					for child in proc.children(recursive=True):
						child.kill()
					proc.kill()
			except (psutil.NoSuchProcess, psutil.AccessDenied):
				continue

	def _set_devtools_url(self, retry=True):
		with ChromePDFGenerator._lock:
			if not self._devtools_url:
				self._set_devtools_url_locked(retry)

	def _set_devtools_url_locked(self, retry):
		"""
		Monitor Chromium's stderr for the DevTools WebSocket URL
		----------------
		other approch: if we choose port using find_available_port we can avoid this entirely and fetch_devtools_url() method.

		NOTE:	1) in current approch output to stderr is pretty consistent.
		                2) other approch may seem reliable but it is slow compared to this in testing.

		TODO:
		final approch can be decided later after testing in production.
		"""
		stderr = self._chromium_process.stderr
		start_time = time.time()
		exited = False

		while time.time() - start_time < self.START_TIMEOUT:
			# Read a single line from stderr and check if it contains the DevTools URL.
			# Not using select() because it is not supported on Windows for non-socket file descriptors.
			line = stderr.readline()
			if not line:
				exited = True
				break
			# not sure if "DevTools listening on" is consistent in all chromium versions.
			if "DevTools listening on" in line:
				url_start = line.find("ws://")
				if url_start != -1:
					self._devtools_url = line[url_start:].strip()
					break

		if not self._devtools_url:
			alive = not exited and self._chromium_process.poll() is None
			if not (retry and alive):
				self._signal_chromium()
				raise TimeoutError("Chromium took too long to start.")
			self._stop_chromium_process()
			self.start_chromium_process(debug=self.debug_mode)
			self._set_devtools_url(retry=False)
			return

		threading.Thread(target=stderr.read, daemon=True).start()

	def ensure_devtools_url(self, force=False):
		"""Return a usable DevTools WebSocket URL, (re)establishing it if needed.

		Called by Browser.open() so a single dead/restarted Chromium recovers
		instead of 500ing on a stale URL.

		- Remote mode (shared systemd Chromium / external): re-fetch the live
		  browser URL from /json/version. The GUID changes on every Chromium
		  restart, so `force=True` (after a failed connect) picks up the new one.
		- Local mode: if the owned process died, terminate the husk and start a
		  fresh Chromium, then read its URL from stderr.
		"""
		if self._remote_mode:
			if self._remote_port:
				# //// Neoffice — the shared Chromium is always up (systemd): wait for a restart in
				# //// progress, never start it. Always return a freshly-fetched URL (its GUID changes
				# //// on every restart). Upstream-less code, see the header.
				url = self._wait_for_shared_chromium()
				if not url:
					frappe.throw(
						_("Chrome PDF: the shared Chromium does not answer on the configured debug port.")
					)
				self._devtools_url = url
				return self._devtools_url
			# External full websocket URL mode (advanced).
			if force or not self._devtools_url:
				if not self.CHROMIUM_WEBSOCKET_URL:
					frappe.throw(_("Chrome PDF: external chromium websocket url is not reachable."))
				self._devtools_url = self.CHROMIUM_WEBSOCKET_URL
			return self._devtools_url

		# Local-spawn mode.
		process_dead = not self._chromium_process or self._chromium_process.poll() is not None
		if force or process_dead:
			self._terminate_chromium()
			self._chromium_process = None
			self._devtools_url = None
			self._initialize_chromium()
			self._set_devtools_url()
		elif not self._devtools_url:
			self._set_devtools_url()
		return self._devtools_url

	# //// Neoffice — the shared Chromium is ALWAYS up. It used to be stopped after 10 idle minutes and started
	# //// on the next print through a scoped sudoers rule (an activity file fed the stopper): the first PDF
	# //// after a pause paid 2.7 s of cold start on a 4 GB instance, to save ~280 MB. systemd now enables the
	# //// unit at boot and restarts it within 2 s when it dies, so there is nothing to start here: when the
	# //// endpoint does not answer, Chromium is between a crash and its restart and we wait for it.
	def _wait_for_shared_chromium(self):
		"""Return the live DevTools URL of the shared Chromium (systemd ``chromium-pdf.service``).

		Waits up to 15 s for a restart in progress (systemd RestartSec=2 plus Chromium's own start). An
		endpoint still down after that is a genuine failure: one Error Log entry, then None.
		"""
		url = self.fetch_devtools_url(self._remote_port)
		if url:
			return url
		deadline = time.time() + 15
		while time.time() < deadline:
			time.sleep(0.25)
			url = self.fetch_devtools_url(self._remote_port)
			if url:
				return url
		frappe.log_error(
			"Chrome PDF DevTools unreachable",
			f"chromium-pdf.service did not expose a DevTools endpoint on 127.0.0.1:{self._remote_port} "
			"within 15s. Check that the unit is enabled and active (systemctl status chromium-pdf).",
		)
		return None

	def _close_browser(self):
		"""
		Close the headless Chromium browser.
		"""
		with ChromePDFGenerator._lock:
			self._close_browser_locked()

	def _close_browser_locked(self):
		if self._browsers:
			frappe.log("Cannot close Chromium as there are active browser instances.")
			return
		if self._chromium_process:
			self._stop_chromium_process()
		ChromePDFGenerator._instance = None
		self._chromium_process = None
		self._devtools_url = None
		frappe.log("Headless Chromium closed successfully.")

	def _terminate_chromium(self):
		"""//// Neoffice — added: close the Chromium this process started. Used as an atexit handler.

		Unlike _close_browser(), this ignores the active-browser bookkeeping: it runs when the owning Python
		process is shutting down, so any work in flight is already gone. Safe to call several times.
		"""
		if not self._chromium_process:
			return
		try:
			if self._chromium_process.poll() is None:
				self._stop_chromium_process()
		except Exception:
			# already reaped, or deep in interpreter shutdown: never raise from an atexit handler
			pass
		finally:
			self._chromium_process = None
			self._devtools_url = None
			ChromePDFGenerator._instance = None

	def detach_debug_browser(self):
		"""
		Detach the generator from an interactive debug Chromium process.

		This keeps the debug browser window available for inspection, while ensuring
		the next PDF request starts with a fresh generator/process instead of reusing
		the old debug session.
		"""
		ChromePDFGenerator._instance = None
		self._initialized = False
		self._chromium_process = None
		self._devtools_url = None

	# //// Neoffice — polled by _wait_for_shared_chromium() to read the DevTools URL of the shared Chromium.
	def fetch_devtools_url(self, port):
		if not port:
			return None
		url = f"http://127.0.0.1:{port}/json/version"
		try:
			response = requests.get(url, timeout=5)  # //// Neoffice — upstream sets no timeout
			response.raise_for_status()  # Raise an exception for HTTP errors
			response_data = response.json()
			return response_data["webSocketDebuggerUrl"].strip()
		except requests.RequestException:
			# //// Neoffice — upstream logs an error here. A refused connection or a timeout is EXPECTED while the
			# //// service restarts after a crash, and logging on every poll filled the Error Log;
			# //// _wait_for_shared_chromium() logs one error if it never comes back.
			return None
