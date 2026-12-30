# Copyright (c) 2015, Frappe Technologies Pvt. Ltd. and Contributors
# License: MIT. See LICENSE

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, Optional

import frappe
from frappe.utils.user import get_system_managers as _get_system_managers

if TYPE_CHECKING:
	from frappe.email.doctype.email_queue.email_queue import EmailQueue


def sendmail_to_system_managers(subject, content):
	frappe.sendmail(recipients=get_system_managers(), subject=subject, content=content)


@frappe.whitelist()
def get_contact_list(txt: str, page_length: int = 20, extra_filters: str | None = None) -> list[dict]:
	"""Return email ids for a multiselect field."""
	if extra_filters:
		extra_filters = frappe.parse_json(extra_filters)

	filters = [
		["Contact Email", "email_id", "is", "set"],
	]
	if extra_filters:
		filters.extend(extra_filters)

	fields = ["first_name", "middle_name", "last_name", "company_name"]
	contacts = frappe.get_list(
		"Contact",
		fields=["full_name", "`tabContact Email`.email_id"],
		filters=filters,
		or_filters=[[field, "like", f"%{txt}%"] for field in fields]
		+ [["Contact Email", "email_id", "like", f"%{txt}%"]],
		limit_page_length=page_length,
	)

	# The multiselect field will store the `label` as the selected value.
	# The `value` is just used as a unique key to distinguish between the options.
	# https://github.com/frappe/frappe/blob/6c6a89bcdd9454060a1333e23b855d0505c9ebc2/frappe/public/js/frappe/form/controls/autocomplete.js#L29-L35
	return [
		frappe._dict(
			value=d.email_id,
			label=d.email_id,
			description=d.full_name,
		)
		for d in contacts
	]


@frappe.whitelist()
def get_recipient_avatars(emails: str) -> dict:
	"""User info for recipients who are users (the same info the comment stream shows),
	and contact images for the rest. Unknown addresses are absent."""
	try:
		addresses = frappe.parse_json(emails)
	except ValueError:
		addresses = None

	if not isinstance(addresses, list):
		return {"user_info": {}, "contact_images": {}}

	cleaned = (e.strip().lower() for e in addresses if isinstance(e, str) and e.strip())
	addresses = list(dict.fromkeys(cleaned))[:100]

	user_info = {}
	frappe.utils.add_user_info(addresses, user_info)

	# Contacts are the fallback, so only look up addresses without a user photo.
	contact_images = {}
	remaining = [a for a in addresses if not user_info.get(a, {}).get("image")]
	if remaining and frappe.has_permission("Contact"):
		for row in frappe.get_list(
			"Contact",
			fields=["`tabContact Email`.email_id", "image"],
			filters=[
				["Contact Email", "email_id", "in", remaining],
				["Contact", "image", "is", "set"],
			],
			limit_page_length=0,
		):
			if row.email_id:
				contact_images.setdefault(row.email_id.lower(), row.image)

	return {"user_info": user_info, "contact_images": contact_images}


def get_system_managers() -> list[str]:
	"""Return the email addresses of enabled System Managers, excluding Administrator."""
	return _get_system_managers(only_email=True)


@frappe.whitelist()
def relink(name: str, reference_doctype: str | None = None, reference_name: str | int | None = None):
	frappe.has_permission("Communication", "write", name, throw=True)
	frappe.db.sql(
		"""update
			`tabCommunication`
		set
			reference_doctype = %s,
			reference_name = %s,
			status = "Linked"
		where
			communication_type = "Communication" and
			name = %s""",
		(reference_doctype, reference_name, name),
	)


@frappe.whitelist()
@frappe.validate_and_sanitize_search_inputs
def get_communication_doctype(
	doctype: str, txt: str, searchfield: str, start: int, page_len: int, filters: str | list | dict
):
	can_read = frappe.get_user().get_can_read()

	com_doctypes = frappe.db.get_values(
		"DocType", {"issingle": 0, "istable": 0, "hide_toolbar": 0}, pluck="name"
	)

	results = [[dt] for dt in list(set(com_doctypes)) if dt in can_read]

	return results


def sendmail(
	recipients=None,
	sender="",
	subject="No Subject",
	message="No Message",
	as_markdown=False,
	delayed=True,
	reference_doctype=None,
	reference_name=None,
	unsubscribe_method=None,
	unsubscribe_params=None,
	unsubscribe_message=None,
	add_unsubscribe_link=1,
	attachments=None,
	content=None,
	doctype=None,
	name=None,
	reply_to=None,
	queue_separately=False,
	cc=None,
	bcc=None,
	message_id=None,
	in_reply_to=None,
	send_after=None,
	expose_recipients=None,
	send_priority=1,
	communication=None,
	retry=1,
	now=None,
	read_receipt=None,
	is_notification=False,
	inline_images=None,
	template=None,
	args=None,
	header=None,
	print_letterhead=False,
	with_container=False,
	email_read_tracker_url=None,
	x_priority: Literal[1, 3, 5] = 3,
	email_headers=None,
	raw_html=False,
	add_css=True,
	redact_message_after_send=False,
	wrapper=None,
	auto_submitted=None,
) -> EmailQueue | None:
	"""Send email using user's default **Email Account** or global default **Email Account**.


	    :param recipients: List of recipients.
	    :param sender: Email sender. Default is current user or default outgoing account.
	    :param subject: Email Subject.
	    :param message: (or `content`) Email Content.
	    :param as_markdown: Convert content markdown to HTML.
	    :param delayed: Send via scheduled email sender **Email Queue**. Don't send immediately. Default is true
	    :param send_priority: Priority for Email Queue, default 1.
	    :param reference_doctype: (or `doctype`) Append as communication to this DocType.
	    :param reference_name: (or `name`) Append as communication to this document name.
	    :param unsubscribe_method: Unsubscribe url with options email, doctype, name. e.g. `/api/method/unsubscribe`
	    :param unsubscribe_params: Unsubscribe paramaters to be loaded on the unsubscribe_method [optional] (dict).
	    :param attachments: List of attachments.
	    :param reply_to: Reply-To Email Address.
	    :param message_id: Used for threading. If a reply is received to this email, Message-Id is sent back as In-Reply-To in received email.
	    :param in_reply_to: Name of the Communication this email replies to. Its Message-Id is sent as In-Reply-To.
	    :param send_after: Send after the given datetime.
	    :param expose_recipients: Controls recipient visibility. "header" shows all TO recipients in the To header.
	"footer" adds "This email was sent to..." text in footer. None (default) hides TO recipients from each other.
	Note: CC header is always visible regardless of this setting (as per email semantics).
	    :param communication: Communication link to be set in Email Queue record
	    :param inline_images: List of inline images as {"filename", "filecontent"}. All src properties will be replaced with random Content-Id
	    :param template: Name of html template from templates/emails folder
	    :param args: Arguments for rendering the template
	    :param header: Append header in email
	    :param with_container: Wraps email inside a styled container
	    :param x_priority: 1 = HIGHEST, 3 = NORMAL, 5 = LOWEST
	    :param email_headers: Additional headers to be added in the email, e.g. {"X-Custom-Header": "value"} or {"Custom-Header": "value"}. Automatically prepends "X-" to the header name if not present.
	    :param raw_html: Whether to treat email template as a complete HTML file
	    :param add_css: Whether to add CSS from hooks/email_css to the email template
	    :param redact_message_after_send: Replace the message body with a placeholder once sent, for emails carrying sensitive content.
	    :param auto_submitted: Value of the `Auto-Submitted` header (RFC 3834), e.g. "auto-replied".
	"""

	# //// Neoffice — remember what the caller asked for: the sender block below rewrites `reply_to`
	# //// in every branch (neoffice-maintenance#1288, 2026-10-07). See the end of the block.
	explicit_reply_to = reply_to
	reply_to_is_locked = False

	# //// NeoMail sender configuration
	# Special case: HD Ticket uses its own email account
	if reference_doctype == "HD Ticket":
		ticket_email_account = None
		if communication:
			ticket_email_account = frappe.db.get_value("Communication", communication, "email_account")

		# //// Neoffice — fall back on the TICKET's account when no Communication is
		# //// given. Only reply_via_agent passes communication=; the acknowledgement and
		# //// the satisfaction mail do not, so they fell back on the default outgoing
		# //// account: a customer writing to the support address got an answer from
		# //// another mailbox that is NOT fetched (enable_incoming=0), and their reply was
		# //// silently lost. The ticket already carries the account: frappe.email.receive
		# //// writes email_account (recipient_account_field) before the insert.
		# //// Seen on three tickets on 2026-08-12.
		if not ticket_email_account and (reference_name or name):
			try:
				ticket_email_account = frappe.db.get_value(
					"HD Ticket", reference_name or name, "email_account"
				)
			except Exception:
				# //// Neoffice — no helpdesk app or no table: fall back on the default
				ticket_email_account = None

		# //// Neoffice — an account that does not send must never become the sender
		# //// (SMTP would refuse it and the mail would be lost instead of leaving from the default).
		if ticket_email_account and not frappe.db.get_value(
			"Email Account", ticket_email_account, "enable_outgoing"
		):
			ticket_email_account = None

		if ticket_email_account:
			default_outgoing = frappe.db.get_value("Email Account", ticket_email_account, "email_id")
			reply_to = None
			# //// Neoffice — a ticket is answered through its own mailbox, which is fetched: an
			# //// agent's address as Reply-To would take the customer's reply out of the ticket.
			reply_to_is_locked = True
		else:
			default_outgoing = None
	else:
		default_outgoing = None

	# //// Neoffice — keep a sender that IS one of our sending mailboxes.
	# //// This block exists to avoid Stalwart's 501 5.5.4 refusals when older code
	# //// passes sender=info@<customer-domain>: an address the system cannot serve.
	# //// But when the sender matches an Email Account with enable_outgoing=1, it
	# //// has its own SMTP credentials: overwriting it avoids no refusal and sends
	# //// the mail through the bulk relay, with its mass-mailing headers.
	# //// In practice the support alerts left through that relay and ended in a
	# //// recipient's spam folder, unseen (2026-08-13). They now leave from the
	# //// support mailbox itself, over its own SMTP, like the acknowledgements,
	# //// which do arrive.
	if default_outgoing is None and sender:
		from frappe.utils import parse_addr as _neo_parse_addr

		bare_sender = _neo_parse_addr(sender)[1] or sender
		if frappe.db.get_value("Email Account", {"email_id": bare_sender, "enable_outgoing": 1}, "name"):
			default_outgoing = bare_sender
			reply_to = None
	# ////

	# Use the default outgoing Email Account (NeoMail)
	if default_outgoing is None:
		default_outgoing = frappe.db.get_value("Email Account", {"default_outgoing": 1}, "email_id")
		# //// Neoffice — only an address can be answered to. An account named without one (a statement of accounts
		# //// sent by the scheduler passes "Administrator") made EMail.validate raise, and the mail was dropped
		# //// although its document said it had been sent.
		from frappe.utils import validate_email_address as _neo_validate_sender

		if sender != default_outgoing and _neo_validate_sender(sender):
			reply_to = sender
		else:
			reply_to = None

	# //// Neoffice — the Reply-To the caller asked for wins (neoffice-maintenance#1288, 2026-10-07).
	# //// Upstream passes `reply_to` straight to the queue; the block above overwrote it with
	# //// `None` or with `sender` in every branch and never read it, so the website contact form
	# //// (`sendmail(recipients=<shop>, reply_to=<visitor>)`, no sender) left with the shop's own
	# //// mailbox as Reply-To: the shop received its customers' messages with no way to answer.
	# //// An address that is not one is ignored, as it always was (EmailBody would raise on it now
	# //// that it is read). A ticket mail keeps its mailbox (`reply_to_is_locked`). Keep for as long
	# //// as the block above rewrites `reply_to`.
	if explicit_reply_to and not reply_to_is_locked:
		from frappe.utils import validate_email_address as _neo_validate_email_address

		if _neo_validate_email_address(explicit_reply_to):
			reply_to = explicit_reply_to

	if frappe.session.user and frappe.session.user != "Guest" and frappe.session.user != "Administrator":
		user = frappe.db.get_value("User", frappe.session.user, "full_name") + " | "
	else:
		user = ""

	from frappe.defaults import get_global_default, get_user_default

	# NOTE: this local MUST NOT be called `name` — `name` is a sendmail kwarg
	# (legacy alias of reference_name, see the QueueBuilder call below). Naming
	# it `name` shadowed the kwarg and stamped every Email Queue row's
	# reference_name with the sender display name instead of the document
	# (fleet-wide traceability loss, found 2026-07-08).
	# //// Neoffice — guards: on a site with no company yet or no default outgoing
	# //// Email Account (fresh sites, CI runners), these concatenations made EVERY
	# //// sendmail die in TypeError. Without an outgoing account, keep the caller's
	# //// sender instead of forging a broken one.
	sender_display = user + (get_user_default("Company") or get_global_default("company") or "")
	if default_outgoing:
		# //// Neoffice — the theme says the name a recipient reads on the mailbox the hub manages
		# //// (neoffice_theme/mail_route.py `sender_name`): the line above loses the name the caller gave and the company
		# //// of the document, and signs an automatic mail with whoever is signed in, a customer on their own order
		# //// included. None = a mailbox of the client's own, named as before. `format_sender` quotes a name that holds a
		# //// comma or a bracket, which made the whole mail invalid. Remove with this sender block.
		from frappe.email.email_body import format_sender

		for method in frappe.get_hooks("mail_sender_name"):
			named = frappe.get_attr(method)(
				sender, default_outgoing, doctype or reference_doctype, name or reference_name
			)
			sender_display = sender_display if named is None else named
		sender = format_sender((sender_display,), default_outgoing)
	# ////

	from frappe.utils.jinja import get_email_from_template

	if recipients is None:
		recipients = []
	if cc is None:
		cc = []
	if bcc is None:
		bcc = []

	# //// Neoffice — the platform's own address receives no mail of a site, and an empty recipient is left out: an
	# //// employee without an address arrives here as None, and the test on it stopped the whole run that was sending
	# //// (the weekly reminders of hrms, after 325 mails). A new list: removing from the one being read skips the next.
	if not isinstance(recipients, str):
		recipients = [
			recipient for recipient in recipients if recipient and "administrator@neoffice.net" not in recipient
		]
	# ////

	text_content = None
	if template:
		message, text_content = get_email_from_template(template, args)

	message = content or message

	if as_markdown:
		from frappe.utils import md_to_html

		message = md_to_html(message)

	if not delayed:
		now = True

	if communication and not (recipients or cc or bcc):
		frappe.throw(frappe._("At least one recipient is required"))

	from frappe.email.doctype.email_queue.email_queue import QueueBuilder

	builder = QueueBuilder(
		recipients=recipients,
		sender=sender,
		subject=subject,
		message=message,
		text_content=text_content,
		reference_doctype=doctype or reference_doctype,
		reference_name=name or reference_name,
		add_unsubscribe_link=add_unsubscribe_link,
		unsubscribe_method=unsubscribe_method,
		unsubscribe_params=unsubscribe_params,
		unsubscribe_message=unsubscribe_message,
		attachments=attachments,
		reply_to=reply_to,
		cc=cc,
		bcc=bcc,
		message_id=message_id,
		in_reply_to=in_reply_to,
		send_after=send_after,
		expose_recipients=expose_recipients,
		send_priority=send_priority,
		queue_separately=queue_separately,
		communication=communication,
		read_receipt=read_receipt,
		is_notification=is_notification,
		inline_images=inline_images,
		header=header,
		print_letterhead=print_letterhead,
		with_container=with_container,
		email_read_tracker_url=email_read_tracker_url,
		x_priority=x_priority,
		email_headers=email_headers,
		raw_html=raw_html,
		add_css=add_css,
		redact_message_after_send=redact_message_after_send,
		wrapper=wrapper,
		auto_submitted=auto_submitted,
	)

	# build email queue and send the email if send_now is True.

	q = builder.process(send_now=False)
	# //// Neoffice — upstream sends at once only a mail asked for with now=True, after the commit; we also send the
	# //// others right after the caller's commit, so that a mail leaves through the NeoMail API without waiting for
	# //// the queue flush. The send we force is ours, not the caller's: when it fails (the hub answers 503 for a few
	# //// seconds at each of its restarts) the row stays "Not Sent" for the flush and the caller's action goes on
	# //// (neoffice-maintenance#2488). It waits for the commit because a send commits, and a commit in the middle of a
	# //// request or a job destroys the caller's savepoints and keeps what it wrote even when it fails later (#2654);
	# //// an action rolled back sends nothing. Under test we do not force it (#1832): the mail stays queued, which is
	# //// what the frappe, erpnext and hrms tests read. A mail queued separately goes to its background job.
	# //// 16: a caller's own now=True keeps upstream's after-commit send, under test too (v15 kept it queued, for
	# //// the savepoints of the apps' tests: the send now waits for the commit).
	if now:
		if q:
			frappe.db.after_commit.add(q.send)
	elif not frappe.in_test:
		_neoffice_send_after_commit(q)
	return q


# //// Neoffice — added function (no upstream equivalent): the deferred immediate send of sendmail (#2654).
def _neoffice_send_after_commit(queue_doc) -> None:
	name = getattr(queue_doc, "name", None)
	if not name:
		return

	def send():
		from frappe.email.doctype.email_queue.email_queue import EmailQueue

		# //// Neoffice — see the block marker below: send_after check (2b337a90ab "fix(email): a mail asked for later waits for the queue")
		from frappe.utils import get_datetime, now_datetime

		try:
			# //// Neoffice — gone when the caller went back to a savepoint taken before the sendmail
			if frappe.db.exists("Email Queue", name):
				queued = EmailQueue.find(name)
				# //// Neoffice — a mail due later is the queue's to send: EmailQueue.send() does not read
				# //// send_after, so this forced send left at once a mail asked for tomorrow, or one spread over
				# //// the next minutes (neoffice-maintenance#4025). flush() sends it when it is due.
				due = getattr(queued, "send_after", None)
				if due and get_datetime(due) > now_datetime():
					return
				queued.send()
		except Exception:
			# SendMailContext has left the row "Not Sent" (the flush retries it) or "Error", and committed it;
			# raising here would fail a request whose work is already committed (#2488)
			pass

	# //// Neoffice — sent right after the caller's commit (#2654)
	frappe.db.after_commit.add(send)
	# a GET request ends in a rollback unless it asks for a commit: the row, and its mail, would go with it
	if getattr(frappe.local, "request", None) is not None:
		frappe.local.flags.commit = True
