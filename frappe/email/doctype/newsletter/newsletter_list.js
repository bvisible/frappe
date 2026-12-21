//// Neoffice — added file (no upstream equivalent on Frappe 16): version-15's own. Frappe 16 took the newsletter out of the framework (32a87f53d6); the letters, the segments and the credits of neoffice_theme are built on it.
frappe.listview_settings["Newsletter"] = {
	add_fields: ["subject", "email_sent", "schedule_sending"],
	get_indicator: function (doc) {
		if (doc.email_sent) {
			return [__("Sent"), "green", "email_sent,=,Yes"];
		} else if (doc.schedule_sending) {
			return [__("Scheduled"), "purple", "email_sent,=,No|schedule_sending,=,Yes"];
		} else {
			return [__("Not Sent"), "gray", "email_sent,=,No"];
		}
	},
};
