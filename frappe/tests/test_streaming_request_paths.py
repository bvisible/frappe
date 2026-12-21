# //// Neoffice — added file (no upstream equivalent): tests of the `streaming_request_paths` hook backported in
# //// `frappe/app.py` (see `is_streaming_request`). Drop it with the hook when the fleet moves to v16.
import unittest
from unittest.mock import patch

from werkzeug.test import EnvironBuilder
from werkzeug.wrappers import Request

from frappe.app import is_streaming_request

NAMED_PATHS = ["/dav/", "/api/suite/drive/uploads/"]


def request_for(method: str, path: str) -> Request:
	return Request(EnvironBuilder(path=path, method=method).get_environ())


class TestStreamingRequestPaths(unittest.TestCase):
	def test_a_put_to_a_named_path_is_streamed(self):
		with patch("frappe.get_hooks", return_value=NAMED_PATHS):
			self.assertTrue(is_streaming_request(request_for("PUT", "/dav/folder/file.bin")))
			self.assertTrue(is_streaming_request(request_for("PUT", "/api/suite/drive/uploads/abc123/chunk")))

	def test_another_method_on_a_named_path_keeps_its_body_for_the_arguments(self):
		with patch("frappe.get_hooks", return_value=NAMED_PATHS):
			for method in ("POST", "GET", "DELETE", "PATCH", "PROPFIND", "MKCOL"):
				with self.subTest(method=method):
					self.assertFalse(
						is_streaming_request(request_for(method, "/api/suite/drive/uploads/abc123/finish"))
					)

	def test_a_put_elsewhere_is_not_streamed(self):
		with patch("frappe.get_hooks", return_value=NAMED_PATHS):
			self.assertFalse(is_streaming_request(request_for("PUT", "/api/method/ping")))

	def test_with_no_app_naming_a_path_nothing_is_streamed(self):
		with patch("frappe.get_hooks", return_value=[]):
			self.assertFalse(is_streaming_request(request_for("PUT", "/dav/folder/file.bin")))
