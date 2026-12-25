# Copyright (c) 2015, Frappe Technologies and Contributors
# License: MIT. See LICENSE
import frappe
from frappe.integrations.utils import OAuth2DynamicClientMetadata, create_new_oauth_client
from frappe.oauth import OAuthWebRequestValidator
from frappe.tests import IntegrationTestCase


class TestOAuthClient(IntegrationTestCase):
	def test_dynamic_client_accepts_each_registered_redirect_uri(self):
		redirect_uris = ["https://example.com/oauth/callback", "https://example.org/oauth/callback"]
		client = create_new_oauth_client(
			OAuth2DynamicClientMetadata(client_name="Test Dynamic Client", redirect_uris=redirect_uris)
		)
		validator = OAuthWebRequestValidator()

		for redirect_uri in redirect_uris:
			self.assertTrue(validator.validate_redirect_uri(client.client_id, redirect_uri, None))
		self.assertFalse(validator.validate_redirect_uri(client.client_id, "https://example.net/", None))

	# //// Neoffice — added test: the secret of a new client is long (neoffice-maintenance#1985).
	def test_the_secret_of_a_new_client_is_long_and_random(self):
		secrets_made = set()
		for index in range(2):
			client = frappe.get_doc(
				{
					"doctype": "OAuth Client",
					"app_name": f"zz secret length {index}",
					"scopes": "all openid",
					"redirect_uris": "https://client.example/callback",
					"default_redirect_uri": "https://client.example/callback",
					"grant_type": "Authorization Code",
					"response_type": "Code",
				}
			).insert(ignore_permissions=True)
			self.assertGreaterEqual(len(client.client_secret), 64)
			secrets_made.add(client.client_secret)
		self.assertEqual(len(secrets_made), 2)
