# //// Neoffice — added file (no upstream equivalent on Frappe 16): version-15's own. Frappe 16 took the newsletter out of the framework (32a87f53d6); the letters, the segments and the credits of neoffice_theme are built on it.
# Copyright (c) 2021, Frappe Technologies Pvt. Ltd. and Contributors
# MIT License. See LICENSE

from frappe.exceptions import ValidationError


class NewsletterAlreadySentError(ValidationError):
	pass


class NoRecipientFoundError(ValidationError):
	pass


class NewsletterNotSavedError(ValidationError):
	pass
