//// Neoffice — added file (no upstream equivalent on Frappe 16): version-15's own. Frappe 16 took the blog out of the framework (64db88228f); the blog of the site editor (builder), of Suite and of the client sites is built on it.
frappe.listview_settings["Blog Post"] = {
	add_fields: ["title", "published", "blogger", "blog_category"],
	get_indicator: function (doc) {
		if (doc.published) {
			return [__("Published"), "green", "published,=,1"];
		} else {
			return [__("Not Published"), "gray", "published,=,0"];
		}
	},
};
