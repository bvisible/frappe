// login.js
// don't remove this line (used in test)

window.disable_signup = {{ disable_signup and "true" or "false" }};
window.show_footer_on_login = {{ show_footer_on_login and "true" or "false" }};

window.login = {};

window.verify = {};

login.bind_events = function () {
	$(window).on("hashchange", function () {
		login.route();
	});

	$(".form-login").on("submit", function (event) {
		event.preventDefault();
		var args = {};
		args.cmd = "login";
		args.usr = ($("#login_email").val() || "").trim();
		args.pwd = $("#login_password").val();
		let hasError = false;
		if (!args.usr) {
			login.show_field_error("login_email", {{ _("Email is required.") | tojson }});
			hasError = true;
		}
		if (!args.pwd) {
			login.show_field_error("login_password", {{ _("Password is required.") | tojson }});
			hasError = true;
		}
		if (hasError) return false;
		login.call(args, null, "/api/method/login");
		return false;
	});

	$(".page-card-body input").on("input", function () {
		$(this).closest(".form-group").removeClass("invalid").find(".field-error").text("");
		$(this).closest(".page-card-body").removeClass("invalid").find(".login-error-banner, .login-success-banner").addClass("hidden");
	});

	$(".form-signup").on("submit", function (event) {
		event.preventDefault();
		var args = {};
		args.cmd = "frappe.core.doctype.user.user.sign_up";
		args.email = ($("#signup_email").val() || "").trim();
		args.redirect_to = frappe.utils.sanitise_redirect(frappe.utils.get_url_arg("redirect-to"));
		args.full_name = frappe.utils.xss_sanitise(($("#signup_fullname").val() || "").trim());
		if (!args.email || !validate_email(args.email)) {
			login.show_field_error("signup_email", {{ _("Please enter a valid email.") | tojson }});
			return false;
		}
		if (!args.full_name) {
			login.show_field_error("signup_fullname", {{ _("Full name is required.") | tojson }});
			return false;
		}
		login.call(args);
		return false;
	});

	$(".form-forgot").on("submit", function (event) {
		event.preventDefault();
		var args = {};
		args.cmd = "frappe.core.doctype.user.user.reset_password";
		args.user = ($("#forgot_email").val() || "").trim();
		if (!args.user || !validate_email(args.user)) {
			login.show_field_error("forgot_email", {{ _("Invalid Email.") | tojson }});
			return false;
		}
		login.call(args, null, "/", "section.for-forgot .login-success-banner .es-alert__title");
		return false;
	});

	$("#forgot_email").on("input", function () {
		$(".btn-forgot").text({{ _("Send Link") | tojson }}).prop("disabled", !$(this).val().trim());
	});

	$("#login_with_email_link_email").on("input", function () {
		$(".form-login-with-email-link .btn-login-with-email-link")
			//// Neoffice — the button asks for a code (login.code), not only a link.
			.text({{ _("Send me a code") | tojson }}).prop("disabled", false);
		$("section.for-login-with-email-link .resend-link").addClass("hidden");
	});

	//// Neoffice — upstream posts the address to send_login_link and shows "Login link sent". The sign-in is
	//// a code (and the link beside it) now: two steps, frappe/passwordless.py, `login.code` below.
	$(".form-login-with-email-link").on("submit", function (event) {
		event.preventDefault();
		login.code.request(($("#login_with_email_link_email").val() || "").trim());
		return false;
	});

	//// Neoffice — step two of the code sign-in: the code typed, checked by login.code.verify.
	$(".form-login-code").on("submit", function (event) {
		event.preventDefault();
		login.code.verify();
		return false;
	});

	//// Neoffice — added (maintenance#2192): « resend the code » asks for a new code for the address
	//// it was first sent to.
	$(".btn-resend-code").on("click", function (event) {
		event.preventDefault();
		login.code.request(login.code.email);
		return false;
	});

	$("#signup_fullname, #signup_email").on("input", function () {
		var name = $("#signup_fullname").val().trim();
		var email = $("#signup_email").val().trim();
		$(".form-signup .btn-signup").text({{ _("Create Account") | tojson }}).prop("disabled", !(name && email));
	});

	$(".btn-resend-link").on("click", function (e) {
		e.preventDefault();
		$(".form-login-with-email-link").trigger("submit");
	});

	$(".toggle-password").click(function () {
		var input = $($(this).attr("toggle"));
		var isPassword = input.attr("type") == "password";
		input.attr("type", isPassword ? "text" : "password");
		$(this).find("use").attr("href", isPassword ? "#icon-eye-off" : "#icon-eye");
	});

	{% if ldap_settings and ldap_settings.enabled %}
	$(".btn-ldap-login").on("click", function () {
		var args = {};
		args.cmd = "{{ ldap_settings.method }}";
		args.usr = ($("#login_email").val() || "").trim();
		args.pwd = $("#login_password").val();
		if (!args.usr || !args.pwd) {
			login.set_status({{ _("Both login and password required") | tojson }}, 'red');
			return false;
		}
		login.call(args);
		return false;
	});
	{% endif %}
}


login.route = function () {
	var route = window.location.hash.slice(1);
	if (!route) route = "login";
	route = route.replaceAll("-", "_");
	login[route]();
}

login.reset_sections = function (hide) {
	if (hide || hide === undefined) {
		$("section.for-login").toggle(false);
		$("section.for-email-login").toggle(false);
		$("section.for-forgot").toggle(false);
		$("section.for-login-with-email-link").toggle(false);
		$("section.for-signup").toggle(false);
		var $forms = $(".form-forgot, .form-signup, .form-login-with-email-link");
		$forms.find("input:not([type='submit'])").val("");
		$forms.find(".page-card-body").removeClass("invalid");
		$forms.find(".form-group").removeClass("invalid").find(".field-error").text("");
		$forms.find(".login-error-banner, .login-success-banner").addClass("hidden");
		$(".es-button[aria-busy]").removeAttr("aria-busy");
		$(".form-forgot .btn-forgot").prop("disabled", true).text({{ _("Send Link") | tojson }});
		$(".form-signup .btn-signup").prop("disabled", true).text({{ _("Create Account") | tojson }});
		//// Neoffice — the button asks for a code (login.code), not only a link.
		$(".form-login-with-email-link .btn-login-with-email-link").prop("disabled", false).text({{ _("Send me a code") | tojson }});
		$(".btn-login-option.btn-login-with-email-link").prop("disabled", false);
		$("section.for-login-with-email-link .resend-link").addClass("hidden");
	}
	$('section:not(.signup-disabled) .indicator').each(function () {
		$(this).removeClass().addClass('indicator').addClass('blue')
			.text($(this).attr('data-text'));
	});
}

login.login = function () {
	login.reset_sections();
	$(".for-login").toggle(true);
}

login.email = function () {
	login.reset_sections();
	$(".for-email-login").toggle(true);
	$("#login_email").focus();
}

login.steptwo = function () {
	login.reset_sections();
	$(".for-login").toggle(true);
	$("#login_email").focus();
}

login.forgot = function () {
	login.reset_sections();
	if ($("#login_email").val()) {
		$("#forgot_email").val($("#login_email").val());
		$(".btn-forgot").prop("disabled", false);
	}
	$(".for-forgot").toggle(true);
	$("#forgot_email").focus();
}

login.login_with_email_link = function () {
	login.reset_sections();
	//// Neoffice — coming back to this section starts again at the address, never on a stale code form.
	login.code.show_first_step();
	if ($("#login_email").val()) {
		$("#login_with_email_link_email").val($("#login_email").val());
	}
	$(".for-login-with-email-link").toggle(true);
	$("#login_with_email_link_email").focus();
}

login.signup = function () {
	login.reset_sections();
	$(".for-signup").toggle(true);
	$("#signup_fullname").focus();
}


//// Neoffice — the code sign-in (frappe/passwordless.py): ask for a code, type it, land on the right page.
//// The answers are plain objects ({ok, reason}) rather than HTTP errors, and say the same for every address.
login.code = (function () {
	var texts = {
		address: {{ _("Valid Login id required.") | tojson }},
		busy: {{ _("Too many requests. Please try again later.") | tojson }},
		wrong: {{ _("This code is not valid. Check it and try again.") | tojson }},
		locked: {{ _("Too many wrong codes. Ask for a new code.") | tojson }},
		refused: {{ _("Signing in with a code is not available for this account. Use your password.") | tojson }},
		no_account: {{ _("No account uses this address here.") | tojson }},
		failed: {{ _("Oops! Something went wrong.") | tojson }},
		success: {{ _("Success") | tojson }},
		sent: {{ _("A new code is on its way.") | tojson }},
	};
	var resend_timer = null;

	function post(method, args) {
		return fetch("/api/method/frappe.passwordless." + method, {
			method: "POST",
			credentials: "same-origin",
			headers: {
				"Content-Type": "application/json",
				"Accept": "application/json",
				"X-Frappe-CSRF-Token": window.csrf_token || "",
			},
			body: JSON.stringify(args),
		}).then(function (response) {
			return response.json().catch(function () { return {}; }).then(function (body) {
				return { status: response.status, body: body.message || {} };
			});
		});
	}

	//// Neoffice — 16: what goes wrong is said in upstream's red banner and the wait is its button spinner,
	//// not the button's own text. login.show_loading() takes the section's first solid button, which is
	//// step one's even while step two is on screen: this takes the one on screen.
	function busy() {
		var button = $(".for-login-with-email-link .es-button[data-variant='solid']:visible").first();
		$(".for-login-with-email-link .login-error-banner").addClass("hidden");
		button.data("label", button.text().trim()).attr("aria-busy", "true")
			.html('<span class="es-spinner" aria-hidden="true"></span>');
	}

	function say(message) {
		login.hide_loading();
		login.show_error_banner(message);
	}

	function count_down(seconds) {
		var link = $(".btn-resend-code");
		clearInterval(resend_timer);
		var left = seconds;
		link.css("pointer-events", "none").css("opacity", 0.5);
		resend_timer = setInterval(function () {
			left -= 1;
			if (left <= 0) {
				clearInterval(resend_timer);
				link.css("pointer-events", "").css("opacity", "");
			}
		}, 1000);
	}

	return {
		email: "",
		show_first_step: function () {
			clearInterval(resend_timer);
			$(".form-login-code").hide();
			$(".form-login-with-email-link").show();
			$("#login_code").val("");
			$(".form-login-code .login-error-banner").addClass("hidden");
			$(".form-login-code .form-group").removeClass("invalid").find(".field-error").text("");
		},
		request: function (email) {
			if (!email) {
				login.show_field_error("login_with_email_link_email", texts.address);
				return;
			}
			var self = this;
			busy();
			post("request_code", {
				email: email,
				redirect_to: frappe.utils.sanitise_redirect(frappe.utils.get_url_arg("redirect-to")) || "",
			}).then(function (r) {
				if (r.status === 429) return say(texts.busy);
				if (!r.body.ok) return say(r.body.reason === "invalid_address" ? texts.address : texts.failed);
				self.email = email;
				login.hide_loading();
				$(".form-login-with-email-link").hide();
				$(".form-login-code").show();
				$("#login_code").val("").focus();
				count_down(r.body.resend_in || 30);
			}).catch(function () {
				say(texts.failed);
			});
		},
		verify: function () {
			var code = ($("#login_code").val() || "").replace(/\s+/g, "");
			if (!/^\d{6}$/.test(code)) {
				login.show_field_error("login_code", texts.wrong);
				return;
			}
			busy();
			post("verify_code", { email: this.email, code: code }).then(function (r) {
				var result = r.body;
				if (r.status === 429) return say(texts.busy);
				if (result.ok && result.status === "signed_in") {
					login.set_status(texts.success, "green");
					window.location.href = result.redirect_to;
					return;
				}
				if (result.ok && result.status === "unknown_address") return say(texts.no_account);
				var reason = { locked: texts.locked, not_allowed: texts.refused }[result.reason] || texts.wrong;
				say(reason);
				$("#login_code").val("").focus();
			}).catch(function () {
				say(texts.failed);
			});
		},
	};
})();

// Login
login.call = function (args, callback, url="/", error_msg=null) {
	login.show_loading();

	return frappe.call({
		type: "POST",
		url: url,
		args: args,
		callback: callback,
		freeze: true,
		error_msg: error_msg,
		statusCode: login.login_handlers
	});
}

login.show_loading = function () {
	var $btn = $(document.activeElement).filter('section:visible .es-button[data-variant="solid"]');
	if (!$btn.length) {
		$btn = $('section:visible .es-button[data-variant="solid"]').first();
	}
	$btn.not("[aria-busy]").each(function () {
		$(this)
			.data("label", $(this).text().trim())
			.attr("aria-busy", "true")
			.html('<span class="es-spinner" aria-hidden="true"></span>');
	});
};

login.hide_loading = function () {
	$('.es-button[aria-busy="true"]').each(function () {
		$(this).removeAttr("aria-busy").text($(this).data("label") || "");
	});
};

login.set_status = function (message, color) {
	var $btn = $('section:visible .es-button[aria-busy="true"]');
	if (!$btn.length) {
		$btn = $('section:visible .es-button[data-variant="solid"]').first();
	}
	$btn.removeAttr("aria-busy").text(message);
	if (color == "red") {
		$('section:visible .page-card-body').addClass("invalid");
	}
}

login.show_field_error = function (input_id, message) {
	var $formGroup = $("#" + input_id).closest(".form-group");
	$formGroup.addClass("invalid").find(".field-error").text(message);
};

login.show_error_banner = function (message) {
	$("section:visible .login-error-banner").removeClass("hidden").find(".es-alert__title").text(message);
};

login.show_success_banner = function (message) {
	$("section:visible .login-success-banner").removeClass("hidden").find(".es-alert__title").text(message);
};

login.set_invalid = function (message) {
	$(".login-content.page-card").addClass('invalid-login');
	setTimeout(() => {
		$(".login-content.page-card").removeClass('invalid-login');
	}, 500)
	if ($("section.for-forgot").is(":visible")) {
		login.hide_loading();
		login.show_error_banner(message);
		return;
	}
	if ($("section.for-login-with-email-link").is(":visible")) {
		login.show_error_banner(message);
		return;
	}
	login.hide_loading();
	$("section:visible .page-card-body").addClass("invalid");
	if ($("section:visible .login-error-banner").length) {
		login.show_error_banner(message);
	} else {
		login.set_status(message, 'red');
	}
	$("#login_password").focus();
}

login.login_handlers = (function () {
	var get_error_handler = function (default_message) {
		return function (xhr, data) {
			if (xhr.responseJSON) {
				data = xhr.responseJSON;
			}

			var message = default_message;
			if (data._server_messages) {
				message = ($.map(JSON.parse(data._server_messages || '[]'), function (v) {
					// temp fix for messages sent as dict
					try {
						return JSON.parse(v).message;
					} catch (e) {
						return v;
					}
				}) || []).join('<br>') || default_message;
			}

			login.set_invalid(message);
			if (message !== default_message) {
				login.reset_sections(false);
			}
		};
	}

	var login_handlers = {
		200: function (data) {
			if (data.message == 'Logged In') {
				login.set_status({{ _("Success") | tojson }}, 'green');
				document.body.innerHTML = `{% include "templates/includes/splash_screen.html" %}`;
				//// Neoffice — upstream: `window.location.href = sanitise_redirect(get_url_arg("redirect-to"))
				//// || data.home_page;` on one line. Split in two by e871579bc5 (2026-01-05 "fix: simplify
				//// redirect logic for System Users on login") after an earlier attempt (62ec7bd570) broke
				//// redirect-to whenever home_page was "/". Behaviour now matches upstream for System Users;
				//// only the Website User branch below still differs. TO REVIEW: this hunk is a pure
				//// refactor — it could go back to upstream's one-liner at the merge.
				// System Users: use redirect-to if provided, otherwise use home_page
				var redirect_to = frappe.utils.sanitise_redirect(frappe.utils.get_url_arg("redirect-to"));
				window.location.href = redirect_to || data.home_page;
			} else if (data.message == 'Password Reset') {
				login.set_status({{ _("Reset link emailed") | tojson }}, 'green');
			} else if (data.message == "No App") {
				login.set_status({{ _("Success") | tojson }}, 'green');
				if (localStorage) {
					var last_visited =
						localStorage.getItem("last_visited")
						|| frappe.utils.sanitise_redirect(frappe.utils.get_url_arg("redirect-to"));
					localStorage.removeItem("last_visited");
				}

				//// Neoffice — upstream knows the page a customer left only when the link says so (redirect-to) or the
				//// cart wrote it down (last_visited). The menu, the product cards and the reviews of a shop link a bare
				//// /login, so a buyer who signed in lost their page and ended on the site's home. The page they left
				//// is the referrer; the login and password pages are not ones to come back to (neoffice-maintenance#2122).
				if (!last_visited && document.referrer) {
					var page_left = new URL(document.referrer);
					if (page_left.origin === window.location.origin
						&& !["/login", "/update-password"].includes(page_left.pathname)) {
						last_visited = page_left.pathname + page_left.search;
					}
				}

				//// Neoffice — added (0fc74d1ad5, 2025-12-08 "fix: ignore redirect-to=/app for Website Users
				//// (No App response)"): a Website User signing in from a /app URL was sent back to /app,
				//// which they have no access to — a dead end, and the previous fix only covered the
				//// "Logged In" branch, not "No App". last_visited is cleared when it points at the desk.
				//// This is the client half of RULE #1b: a portal user must never be pushed into /app.
				// For Website Users, ignore redirect-to if it points to /app (they don't have access)
				if (last_visited && (last_visited === "/app" || last_visited.startsWith("/app/"))) {
					last_visited = null;
				}

				//// Neoffice — upstream applies data.redirect_to and last_visited as two independent ifs, so a
				//// redirect_to could be overwritten by last_visited a line later. Ours makes them exclusive
				//// (0fc74d1ad5).
				if (data.redirect_to) {
					window.location.href = frappe.utils.sanitise_redirect(data.redirect_to);
				} else if (last_visited && last_visited != "/login") {
					window.location.href = last_visited;
				} else {
					window.location.href = data.home_page;
				}
			} else if (window.location.hash === '#forgot') {
				// Always show the same message regardless of whether the account
				// exists or not, to prevent username enumeration (CWE-204).
				login.set_status({{ _("Sent") | tojson }}, 'green');
				$("section:visible .login-success-banner").removeClass("hidden");
			} else if (window.location.hash === '#signup') {
				if (cint(data.message[0]) == 0) {
					login.hide_loading();
					$("section:visible .login-success-banner").addClass("hidden");
					login.show_error_banner(data.message[1]);
				} else {
					login.set_status({{ _("Success") | tojson }}, 'green');
					$("section:visible .login-error-banner").addClass("hidden");
					login.show_success_banner(data.message[1]);
				}
			}

			//OTP verification
			if (data.verification && data.message != 'Logged In') {
				login.set_status({{ _("Success") | tojson }}, 'green');

				document.cookie = "tmp_id=" + data.tmp_id;

				if (data.verification.method == 'OTP App') {
					continue_otp_app(data.verification.setup, data.verification.qrcode);
				} else if (data.verification.method == 'SMS') {
					continue_sms(data.verification.setup, data.verification.prompt);
				} else if (data.verification.method == 'Email') {
					continue_email(data.verification.setup, data.verification.prompt);
				}
			}
		},
		401: get_error_handler({{ _("Invalid credentials, try again.") | tojson }}),
		417: get_error_handler({{ _("Oops! Something went wrong.") | tojson }}),
		429: get_error_handler({{ _("Too many requests. Please try again later.") | tojson }}),
		500: get_error_handler({{ _("Something went wrong.") | tojson }}),
	};

	return login_handlers;
})();

frappe.ready(function () {

	login.bind_events();
	if (window.show_footer_on_login) {
		$("body .web-footer").show();
	}

	$(".form-signup, .form-forgot, .form-login-with-email-link").removeClass("hide");
	$(document).trigger('login_rendered');
});

var verify_token = function (event) {
	$(".form-verify").on("submit", function (eventx) {
		eventx.preventDefault();
		var args = {};
		args.cmd = "login";
		args.otp = $("#login_token").val();
		args.tmp_id = frappe.get_cookie('tmp_id');
		if (!args.otp) {
			{# striptags is used to remove newlines, e is used for escaping #}
			frappe.msgprint("{{ _('Login token required') | striptags | e }}");
			return false;
		}
		login.call(args);
		return false;
	});
}

var request_otp = function (r) {
	$('.login-content').empty();
	$('.login-content:visible').append(
		`<div id="twofactor_div">
			<form class="form-verify">
				<div class="page-card-head p-0">
					<span class="indicator blue" data-text="Verification">{{ _("Verification") | e }}</span>
				</div>
				<div id="otp_div"></div>
				<input type="text" id="login_token" autocomplete="one-time-code" inputmode="numeric" class="form-control" placeholder="{{ _("Verification Code") | e }}" required="">
				<button class="es-button w-full mt-3" data-variant="solid" id="verify_token">{{ _("Verify") | e }}</button>
			</form>
		</div>`
	);
	// add event handler for submit button
	verify_token();
	$("#login_token").get(0)?.focus();
}

var continue_otp_app = function (setup, qrcode) {
	request_otp();
	var qrcode_div = $('<div class="text-muted" style="padding-bottom: 15px;"></div>');

	if (setup) {
		direction = $('<div>').attr('id', 'qr_info').text({{ _("Enter Code displayed in OTP App.") | tojson }});
		qrcode_div.append(direction);
		$('#otp_div').prepend(qrcode_div);
	} else {
		direction = $('<div>').attr('id', 'qr_info').text({{ _("OTP setup using OTP App was not completed. Please contact Administrator.") | tojson }});
		qrcode_div.append(direction);
		$('#otp_div').prepend(qrcode_div);
	}
}

var continue_sms = function (setup, prompt) {
	request_otp();
	var sms_div = $('<div class="text-muted" style="padding-bottom: 15px;"></div>');

	if (setup) {
		sms_div.append(prompt)
		$('#otp_div').prepend(sms_div);
	} else {
		direction = $('<div>').attr('id', 'qr_info').html(prompt || {{ _("SMS was not sent. Please contact Administrator.") | tojson }});
		sms_div.append(direction);
		$('#otp_div').prepend(sms_div)
	}
}

var continue_email = function (setup, prompt) {
	request_otp();
	var email_div = $('<div class="text-muted" style="padding-bottom: 15px;"></div>');

	if (setup) {
		email_div.append(prompt)
		$('#otp_div').prepend(email_div);
	} else {
		var direction = $('<div>').attr('id', 'qr_info').html(prompt || {{ _("Verification code email not sent. Please contact Administrator.") | tojson }});
		email_div.append(direction);
		$('#otp_div').prepend(email_div);
	}
}

login.route();
