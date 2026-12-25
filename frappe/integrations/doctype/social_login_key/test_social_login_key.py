# Copyright (c) 2017, Frappe Technologies and Contributors
# License: MIT. See LICENSE
from unittest.mock import MagicMock, patch

from rauth import OAuth2Service

import frappe
from frappe.auth import CookieManager, LoginManager
from frappe.integrations.doctype.social_login_key.social_login_key import BaseUrlNotSetError
from frappe.tests import IntegrationTestCase
from frappe.utils import set_request

# //// Neoffice — login_oauth_user: see TestWhomAnExternalProviderSignsIn
from frappe.utils.oauth import consume_oauth_state, create_oauth_state, login_oauth_user, login_via_oauth2

TEST_GITHUB_USER = "githublogin@example.com"


class TestSocialLoginKey(IntegrationTestCase):
	def setUp(self) -> None:
		frappe.set_user("Administrator")
		frappe.delete_doc("User", TEST_GITHUB_USER, force=True)
		super().setUp()
		frappe.set_user("Guest")

	def test_adding_frappe_social_login_provider(self):
		frappe.set_user("Administrator")
		provider_name = "Frappe"
		social_login_key = make_social_login_key(social_login_provider=provider_name)
		social_login_key.get_social_login_provider(provider_name, initialize=True)
		self.assertRaises(BaseUrlNotSetError, social_login_key.insert)

	def test_github_login_with_private_email(self):
		github_social_login_setup()

		mock_session = MagicMock()
		mock_session.get.side_effect = github_response_for_private_email

		with patch.object(OAuth2Service, "get_auth_session", return_value=mock_session):
			login_via_oauth2("github", "iwriu", create_oauth_state(None))  # Dummy code, real state token

	def test_github_login_with_public_email(self):
		github_social_login_setup()

		mock_session = MagicMock()
		mock_session.get.side_effect = github_response_for_public_email

		with patch.object(OAuth2Service, "get_auth_session", return_value=mock_session):
			login_via_oauth2("github", "iwriu", create_oauth_state(None))  # Dummy code, real state token

	def test_normal_signup_and_github_login(self):
		github_social_login_setup()

		if not frappe.db.exists("User", TEST_GITHUB_USER):
			user = frappe.new_doc("User", email=TEST_GITHUB_USER, first_name="GitHub Login")
			user.insert(ignore_permissions=True)

		mock_session = MagicMock()
		mock_session.get.side_effect = github_response_for_login

		with patch.object(OAuth2Service, "get_auth_session", return_value=mock_session):
			login_via_oauth2("github", "iwriu", create_oauth_state(None))
		self.assertEqual(frappe.session.user, TEST_GITHUB_USER)

	def test_on_social_login_hook_receives_claims_and_can_grant_roles(self):
		github_social_login_setup()
		social_login_hook_calls.clear()

		mock_session = MagicMock()
		mock_session.get.side_effect = github_response_for_login

		state = create_oauth_state(None)
		with (
			self.patch_hooks({"on_social_login": [f"{__name__}.grant_desk_access_on_social_login"]}),
			patch.object(OAuth2Service, "get_auth_session", return_value=mock_session),
		):
			login_via_oauth2("github", "iwriu", state)

		self.assertEqual(len(social_login_hook_calls), 1)
		hook_call = social_login_hook_calls[0]
		self.assertEqual(hook_call["user"], TEST_GITHUB_USER)
		self.assertEqual(hook_call["provider"], "github")
		self.assertEqual(hook_call["claims"]["login"], "dummy_username")
		self.assertEqual(hook_call["claims"]["email"], TEST_GITHUB_USER)

		self.assertEqual(frappe.session.user, TEST_GITHUB_USER)
		self.assertIn("Desk User", frappe.get_roles(TEST_GITHUB_USER))
		self.assertEqual(frappe.local.response.get("message"), "Logged In")

	def test_on_social_login_hook_can_refuse_sign_in(self):
		github_social_login_setup()

		mock_session = MagicMock()
		mock_session.get.side_effect = github_response_for_login

		state = create_oauth_state(None)
		with (
			self.patch_hooks({"on_social_login": [f"{__name__}.refuse_social_login"]}),
			patch.object(OAuth2Service, "get_auth_session", return_value=mock_session),
		):
			self.assertRaises(frappe.PermissionError, login_via_oauth2, "github", "iwriu", state)

		self.assertEqual(frappe.session.user, "Guest")

	def test_oauth_state_helpers_reject_unknown_and_reused_tokens(self):
		"""consume_oauth_state must only resolve tokens it minted itself, and only once."""
		self.assertIsNone(consume_oauth_state("attacker-forged-token"))
		self.assertIsNone(consume_oauth_state(""))

		state = create_oauth_state("/app/some-page")
		self.assertEqual(consume_oauth_state(state), "/app/some-page")
		# same token can't be redeemed twice
		self.assertIsNone(consume_oauth_state(state))

	def test_forged_oauth_state_is_rejected_end_to_end(self):
		"""A state value that wasn't issued via create_oauth_state() must not log anyone in
		or produce a redirect, regardless of what it contains."""
		github_social_login_setup()

		mock_session = MagicMock()
		mock_session.get.side_effect = github_response_for_login

		with patch.object(OAuth2Service, "get_auth_session", return_value=mock_session):
			login_via_oauth2("github", "iwriu", "attacker-forged-token")

		self.assertEqual(frappe.session.user, "Guest")
		self.assertEqual(frappe.local.response.get("http_status_code"), 417)
		self.assertNotEqual(frappe.local.response.get("type"), "redirect")

	def test_oauth_state_cannot_be_replayed(self):
		"""A legitimate state token must not be usable a second time."""
		github_social_login_setup()

		mock_session = MagicMock()
		mock_session.get.side_effect = github_response_for_login

		state = create_oauth_state("/app/some-legit-page")

		with patch.object(OAuth2Service, "get_auth_session", return_value=mock_session):
			login_via_oauth2("github", "iwriu", state)
		self.assertEqual(frappe.session.user, TEST_GITHUB_USER)
		self.assertEqual(frappe.local.response.get("location"), "/app/some-legit-page")

		frappe.set_user("Guest")
		frappe.local.response.pop("location", None)
		frappe.local.response.pop("http_status_code", None)

		with patch.object(OAuth2Service, "get_auth_session", return_value=mock_session):
			login_via_oauth2("github", "iwriu", state)
		self.assertEqual(frappe.session.user, "Guest")
		self.assertEqual(frappe.local.response.get("http_status_code"), 417)

	def test_force_disabled_signups(self):
		key = github_social_login_setup()
		key.sign_ups = "Deny"
		key.save(ignore_permissions=True)

		mock_session = MagicMock()
		mock_session.get.side_effect = github_response_for_login

		with patch.object(OAuth2Service, "get_auth_session", return_value=mock_session):
			login_via_oauth2("github", "iwriu", create_oauth_state(None))
		self.assertEqual(frappe.session.user, "Guest")

	def test_disabled_social_login_key_is_refused(self):
		github_social_login_setup()
		self.addCleanup(frappe.db.set_value, "Social Login Key", "github", "enable_social_login", 1)
		frappe.db.set_value("Social Login Key", "github", "enable_social_login", 0)

		mock_session = MagicMock()
		mock_session.get.side_effect = github_response_for_login

		with patch.object(OAuth2Service, "get_auth_session", return_value=mock_session):
			self.assertRaises(
				frappe.PermissionError, login_via_oauth2, "github", "iwriu", create_oauth_state(None)
			)

		mock_session.get.assert_not_called()
		self.assertEqual(frappe.session.user, "Guest")

	@IntegrationTestCase.change_settings("Website Settings", disable_signup=1)
	def test_force_enabled_signups(self):
		"""Social login key can override website settings for disabled signups."""
		key = github_social_login_setup()
		key.sign_ups = "Allow"
		key.save(ignore_permissions=True)

		mock_session = MagicMock()
		mock_session.get.side_effect = github_response_for_login

		with patch.object(OAuth2Service, "get_auth_session", return_value=mock_session):
			login_via_oauth2("github", "iwriu", create_oauth_state(None))

		self.assertEqual(frappe.session.user, TEST_GITHUB_USER)


social_login_hook_calls = []


def grant_desk_access_on_social_login(user: str, provider: str, claims: dict) -> None:
	social_login_hook_calls.append({"user": user, "provider": provider, "claims": claims})
	user_doc = frappe.get_doc("User", user)
	user_doc.flags.ignore_permissions = True
	user_doc.add_roles("Desk User")


def refuse_social_login(user: str, provider: str, claims: dict) -> None:
	raise frappe.PermissionError


# //// Neoffice — added: whom an external provider signs in, and as what (neoffice-maintenance#2192)
class TestWhomAnExternalProviderSignsIn(IntegrationTestCase):
	EMAIL = "provider.login@example.com"

	def setUp(self) -> None:
		super().setUp()
		frappe.set_user("Administrator")
		frappe.delete_doc("User", self.EMAIL, force=True)
		github_social_login_setup()
		frappe.set_user("Guest")

	def existing_user(self, **values):
		user = frappe.new_doc("User", email=self.EMAIL, first_name="Provider Login", **values)
		user.flags.no_welcome_mail = True
		return user.insert(ignore_permissions=True)

	def sign_in(self, provider="keycloak", **said):
		"""What the site answers to a person the provider says all this of: the user who is signed in."""
		frappe.set_user("Guest")
		for key in ("http_status_code", "location", "type"):
			frappe.local.response.pop(key, None)
		said = {"sub": "sub-1", "id": "sub-1", "email": self.EMAIL, "given_name": "Provider", **said}
		login_oauth_user(said, provider=provider, state=create_oauth_state(None))
		return frappe.session.user

	def assert_refused(self):
		self.assertEqual(frappe.session.user, "Guest")
		self.assertEqual(frappe.local.response.get("http_status_code"), 403)
		self.assertNotEqual(frappe.local.response.get("type"), "redirect")

	def test_an_address_said_unverified_opens_no_account_and_links_none(self):
		self.existing_user()
		for said in (
			{"email_verified": False},
			{"email_verified": "false"},
			{"email_verified": 0},
			{"verified_email": False, "provider": "google"},
			{"verified_email": False, "email_verified": True},
			{"xms_edov": "0", "provider": "office_365"},
		):
			with self.subTest(said):
				self.sign_in(**said)
				self.assert_refused()
				self.assertFalse(
					frappe.db.exists(
						"User Social Login", {"parent": self.EMAIL, "provider": ("!=", "frappe")}
					)
				)

	def test_an_address_said_unverified_creates_no_account_and_is_answered_the_same(self):
		self.existing_user()
		self.sign_in(email_verified=False)
		known = (frappe.local.message_title, frappe.local.message)
		self.assert_refused()
		frappe.delete_doc("User", self.EMAIL, force=True, ignore_permissions=True)
		self.sign_in(email_verified=False)
		self.assert_refused()
		self.assertEqual((frappe.local.message_title, frappe.local.message), known)
		self.assertFalse(frappe.db.exists("User", self.EMAIL))

	def test_what_github_says_of_the_primary_address_is_read(self):
		self.existing_user()
		for verified, signed_in in ((False, "Guest"), (True, self.EMAIL)):
			session = MagicMock()
			session.get.side_effect = lambda url, *args, **kwargs: MagicMock(
				json=MagicMock(
					return_value={"login": "someone", "id": "77", "email": None}
					if url == "user"
					else [{"email": self.EMAIL, "primary": True, "verified": verified}]
				)
			)
			frappe.set_user("Guest")
			with patch.object(OAuth2Service, "get_auth_session", return_value=session):
				login_via_oauth2("github", "code", create_oauth_state(None))
			self.assertEqual(frappe.session.user, signed_in)

	def test_a_provider_that_says_it_is_verified_or_says_nothing_signs_in_as_before(self):
		self.existing_user()
		for said in (
			{"email_verified": True},
			{"email_verified": "true"},
			{"provider": "google", "verified_email": True},
			{"email_verified": None},
			# Microsoft: no word of it, and at times no `email` but the sign-in name
			{"provider": "office_365"},
			{"provider": "office_365", "email": None, "upn": self.EMAIL},
			{"provider": "facebook"},
		):
			with self.subTest(said):
				self.assertEqual(self.sign_in(**said), self.EMAIL)

	def test_an_account_already_linked_to_that_very_id_is_still_opened(self):
		"""A company's own server often never says « verified »: those who sign in with it today are not shut out."""
		self.assertEqual(self.sign_in(sub="sub-7"), self.EMAIL)
		self.assertEqual(self.sign_in(sub="sub-7", email_verified=False), self.EMAIL)
		# someone else at the same provider, with that address
		self.sign_in(sub="sub-8", email_verified=False)
		self.assert_refused()
		# the same id at another provider
		self.sign_in(provider="fairlogin", sub="sub-7", email_verified=False)
		self.assert_refused()

	def test_the_id_is_the_one_the_key_reads_and_the_address_is_none(self):
		def forget_the_key():
			# a sign-in commits: the rollback of the class does not take the key away
			frappe.db.delete("Social Login Key", {"name": "company-login"})
			frappe.db.commit()

		forget_the_key()
		self.addCleanup(forget_the_key)
		key = make_social_login_key(name="company-login", provider_name="Company Login")
		key.user_id_property = "preferred_username"
		key.db_insert()
		# an account name that is written like an address is still an account name
		said = {"provider": key.name, "preferred_username": self.EMAIL}
		self.assertEqual(self.sign_in(**said), self.EMAIL)
		self.assertEqual(self.sign_in(**said, email_verified=False), self.EMAIL)
		self.sign_in(provider=key.name, preferred_username="someone-else", email_verified=False)
		self.assert_refused()
		# a key that reads the address as the id says nothing more than the address
		key.db_set("user_id_property", "email")
		self.assertEqual(self.sign_in(provider=key.name, email_verified=True), self.EMAIL)
		self.sign_in(provider=key.name, email_verified=False)
		self.assert_refused()

	def test_an_external_provider_never_makes_a_staff_account(self):
		frappe.set_user("Administrator")
		desk_role = frappe.get_doc(
			{"doctype": "Role", "role_name": f"Desk {frappe.generate_hash(length=6)}", "desk_access": 1}
		).insert()
		for role, given in ((desk_role.name, False), ("Customer", True)):
			if not frappe.db.exists("Role", role):
				frappe.get_doc({"doctype": "Role", "role_name": role, "desk_access": 0}).insert(
					ignore_permissions=True
				)
			for already_there in (False, True):
				with self.subTest(role=role, already_there=already_there):
					frappe.set_user("Administrator")
					frappe.delete_doc("User", self.EMAIL, force=True)
					if already_there:
						self.existing_user()
					with self.change_settings("Portal Settings", default_role=role):
						self.assertEqual(self.sign_in(email_verified=True), self.EMAIL)
					user = frappe.get_doc("User", self.EMAIL)
					self.assertEqual(user.user_type, "Website User")
					self.assertEqual(role in [row.role for row in user.roles], given)


# //// Neoffice — end


def make_social_login_key(**kwargs):
	kwargs["doctype"] = "Social Login Key"
	if "provider_name" not in kwargs:
		kwargs["provider_name"] = "Test OAuth2 Provider"
	return frappe.get_doc(kwargs)


def create_or_update_social_login_key():
	# used in other tests (connected app, oauth20)
	try:
		social_login_key = frappe.get_doc("Social Login Key", "frappe")
	except frappe.DoesNotExistError:
		social_login_key = frappe.new_doc("Social Login Key")
	social_login_key.get_social_login_provider("Frappe", initialize=True)
	social_login_key.base_url = frappe.utils.get_url()
	social_login_key.enable_social_login = 0
	social_login_key.save()
	frappe.db.commit()

	return social_login_key


def create_github_social_login_key():
	if frappe.db.exists("Social Login Key", "github"):
		return frappe.get_doc("Social Login Key", "github")
	else:
		provider_name = "GitHub"
		social_login_key = make_social_login_key(social_login_provider=provider_name)
		social_login_key.get_social_login_provider(provider_name, initialize=True)

		social_login_key.client_id = "h6htd6q"
		social_login_key.client_secret = "keoererk988ekkhf8w9e8ewrjhhkjer9889"
		social_login_key.insert(ignore_permissions=True)
		return social_login_key


def github_response_for_private_email(url, *args, **kwargs):
	if url == "user":
		return_value = {
			"login": "dummy_username",
			"id": "223342",
			"email": None,
			"first_name": "Github Private",
		}
	else:
		return_value = [{"email": "github@example.com", "primary": True, "verified": True}]

	return MagicMock(status_code=200, json=MagicMock(return_value=return_value))


def github_response_for_public_email(url, *args, **kwargs):
	if url == "user":
		return_value = {
			"login": "dummy_username",
			"id": "223343",
			"email": "github_public@example.com",
			"first_name": "Github Public",
		}

	return MagicMock(status_code=200, json=MagicMock(return_value=return_value))


def github_response_for_login(url, *args, **kwargs):
	if url == "user":
		return_value = {
			"login": "dummy_username",
			"id": "223346",
			"email": None,
			"first_name": "Github Login",
		}
	else:
		return_value = [{"email": TEST_GITHUB_USER, "primary": True, "verified": True}]

	return MagicMock(status_code=200, json=MagicMock(return_value=return_value))


def github_social_login_setup():
	set_request(path="/random")
	frappe.local.cookie_manager = CookieManager()
	frappe.local.login_manager = LoginManager()

	return create_github_social_login_key()
