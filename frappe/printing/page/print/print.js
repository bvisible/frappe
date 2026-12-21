const STANDARD_PRINT_STYLES = ["Redesign", "Modern", "Classic", "Striped", "Monochrome"];

frappe.pages["print"].on_page_load = function (wrapper) {
	frappe.ui.make_app_page({
		parent: wrapper,
	});

	let print_view = new frappe.ui.form.PrintView(wrapper);

	$(wrapper).on("hide", () => frappe.app?.sidebar?.unfold_after_leaving_page());
	$(wrapper).bind("show", () => {
		frappe.app?.sidebar?.fold_for_page();
		const route = frappe.get_route();
		const doctype = route[1];
		const docname = route.slice(2).join("/");
		if (!frappe.route_options || !frappe.route_options.frm) {
			frappe.model.with_doc(doctype, docname, () => {
				let frm = { doctype: doctype, docname: docname };
				frm.doc = frappe.get_doc(doctype, docname);
				frappe.model.with_doctype(doctype, () => {
					frm.meta = frappe.get_meta(route[1]);
					frm.meta.module &&
						frappe.app.sidebar?.show_sidebar_for_module?.(frm.meta.module);
					print_view.show(frm);
				});
			});
		} else {
			print_view.frm = frappe.route_options.frm.doctype
				? frappe.route_options.frm
				: frappe.route_options.frm.frm;
			delete frappe.route_options.frm;
			let meta = print_view.frm.meta;
			print_view.show(print_view.frm);
		}
	});
};

frappe.ui.form.PrintView = class {
	constructor(wrapper) {
		this.wrapper = $(wrapper);
		this.page = wrapper.page;
		this.make();

		this.wrapper.on("show", () => {
			this.page.sidebar.show();
		});
	}

	make() {
		this.print_wrapper = this.page.main.empty().html(
			`<div class="print-preview-wrapper"><div class="print-preview">
				${frappe.render_template("print_skeleton_loading")}
				<iframe class="print-format-container" width="100%" height="0" frameBorder="0" scrolling="no">
				</iframe>
			</div>
			<div class="page-break-message text-muted text-center text-medium margin-top"></div>
		</div>
		<div class="preview-beta-wrapper">
			<iframe width="100%" height="0" frameBorder="0"></iframe>
		</div>
		<!-- //// Neoffice — added: the embedded PDF.js viewer (preview_pdfjs) that shows the server-rendered PDF, with its loader (e1a3fd4e35 2026-06-12, d05d858045 2026-06-13). -->
		<div class="pdfjs-preview-wrapper" style="display:none">
			<div class="pdfjs-loader" style="display:none">
				<div class="pdfjs-spinner"></div>
				<div class="pdfjs-loader-text">${__("Preparing document…")}</div>
			</div>
			<iframe class="pdfjs-frame" width="100%" height="100%" frameBorder="0"
				style="border:0;display:block;border-radius:0 0 16px 16px"></iframe>
		</div>
		`
		);
		this.preview_bar = new frappe.ui.PrintPreviewBar({
			parent: this.print_wrapper.find(".preview-beta-wrapper"),
			get_metrics: (doc) => this.get_page_metrics(doc),
		});

		const htmlSkeleton = `
		<!DOCTYPE html>
		<html lang="en">
			<head>
				<meta charset="UTF-8" />
				<meta name="viewport" content="width=device-width, initial-scale=1.0" />
			</head>
			<body>
			</body>
		</html>
		`;
		document.querySelector("iframe.print-format-container").srcdoc = htmlSkeleton;

		this.print_settings = frappe.model.get_doc(":Print Settings", "Print Settings");
		this.setup_menu();
		this.setup_toolbar();
		this.setup_sidebar();
		//// Neoffice — the language selector keeps only the languages enabled on the site; upstream lists every
		//// Language record (4c842a98fc 2023-10-30 "First change v15", no rationale given).
		//// added
		frappe.db.get_list('Language', {filters: {"enabled":1}, fields: ['language_code']}).then(r => {
			let array_code = []
			r.forEach(function(item) {
				array_code.push(item.language_code)
			})
			$('select[data-fieldname="language"] option').each(function() {
				if ( !array_code.includes($(this).val()) ) {
					$(this).remove();
				}
			});
		});
		////
		this.setup_keyboard_shortcuts();
	}

	set_title() {
		this.page.set_title(__(this.frm.docname));
	}

	setup_toolbar() {
		//// Neoffice: the embedded PDF.js viewer shows the REAL server-rendered
		//// PDF, so Print / Download become first-class page actions that drive
		//// the viewer (legacy paths kept as fallbacks: print server, raw/QZ).
		this.page.set_primary_action(__("Print"), () => this.print_pdfjs(), "printer");

		//// Neoffice — compact toolbar (2026-11-09). Upstream's four labelled buttons ("Download PDF", "Full Page",
		//// "Refresh", "Back to form") need ~680px, and below 992px Frappe hides the whole row (`hidden-xs hidden-md`
		//// on .custom-actions), so on a small screen the download button was only reachable through the ⋯ menu.
		//// Now: the row stays visible at every width; Refresh and Full Page are an icon alone, Download and Back keep
		//// a one-word label that folds into its icon on a narrow head (setup_compact_toolbar); the full label stays
		//// the tooltip and the ⋯ menu entry. When even the icons do not fit, the page's overflow manager moves the
		//// lowest data-pao-priority first into ⋯ (page.js redistribute_custom_actions). The full label is kept
		//// as the button's data-label on purpose: the theme finds these buttons by it (simple_print_bar).
		this.page.custom_actions.removeClass("hidden-xs hidden-md");

		this.add_compact_button(__("Download PDF"), () => this.download_pdfjs(), {
			icon: "es-line-download",
			short_label: __("Download"),
			priority: 4,
		});

		//// Neoffice — Full Page: an icon alone (the note above), the first button to move into the ⋯ menu when the row is full.
		this.add_compact_button(__("Full Page"), () => this.render_page("/printview?"), {
			icon: "full-page",
			priority: 1,
		});

		//// Neoffice — upstream's "PDF" button (render_pdf, opens the PDF in a new tab) is removed: "Download PDF" above
		//// replaces it and falls back to render_pdf when the viewer has no document (e1a3fd4e35 2026-06-12).
		this.add_compact_button(__("Refresh"), () => this.refresh_print_format(), {
			icon: "refresh",
			priority: 2,
		});

		//// Neoffice — 16: upstream added an "Email" action (email_doc); it keeps its place in our compact row.
		//// Upstream's mobile / desktop split (add_button / add_action_icon) is replaced by this one row, as on 15.
		this.add_compact_button(__("Email"), () => this.email_doc(), { icon: "mail", priority: 2 });

		//// Neoffice — upstream adds a "Form" button on mobile and an unlabeled Form icon on desktop; one "Back to
		//// form" button everywhere instead (1ef01abd26 2026-06-12), now an arrow and the word "Back".
		this.add_compact_button(__("Back to form"), () => this.go_to_form_view(), {
			icon: "es-line-arrow-left",
			short_label: __("Back"),
			priority: 3,
		});

		this.setup_compact_toolbar();
	}

	//// Neoffice — added (see setup_toolbar): a toolbar button that shows an icon and, optionally, a short label
	//// (class print-btn-label, hidden by .print-toolbar-compact). `label` stays the button's tooltip, its
	//// data-label and its ⋯ menu entry. `priority`: the lower, the sooner it moves into ⋯ when the row is full.
	add_compact_button(label, click, { icon, short_label, priority }) {
		const $button = this.page.add_button(label, click, { icon: icon });
		//// Neoffice — 16: add_button builds an es-button whose label is a span: drop the span, keep the icon
		$button.children(".es-button__label").remove();
		if (short_label) {
			$button.append($('<span class="print-btn-label"></span>').text(short_label));
		} else {
			$button.attr("data-icon-button", "true"); // 16's square icon button
		}
		return $button.attr({ title: label, "aria-label": label, "data-pao-priority": priority });
	}

	//// Neoffice — added (see setup_toolbar): fold the labels of Download and Back into their icons when the page
	//// head is narrow. Measured on the head, not the window: the cockpit's sidebar takes 60 to 250px of it.
	setup_compact_toolbar() {
		const head = this.page.wrapper.find(".page-head").get(0);
		if (!head || !window.ResizeObserver) return;
		const COMPACT_BELOW = 720;
		const update = () =>
			this.page.wrapper.toggleClass("print-toolbar-compact", head.clientWidth < COMPACT_BELOW);
		new ResizeObserver(update).observe(head);
		update();
	}

	//// Neoffice ▼▼▼ embedded PDF.js preview (vendored viewer, thumbnails on)
	viewer_app() {
		const iframe = this.print_wrapper.find(".pdfjs-preview-wrapper iframe").get(0);
		try {
			return iframe && iframe.contentWindow && iframe.contentWindow.PDFViewerApplication;
		} catch (e) {
			return null; // cross-origin safety net — never expected (same origin)
		}
	}

	preview_pdfjs() {
		this.print_wrapper.find(".print-preview-wrapper").hide();
		this.print_wrapper.find(".preview-beta-wrapper").hide();
		const $wrap = this.print_wrapper.find(".pdfjs-preview-wrapper").show();
		// Height: under the cockpit the wrapper is a flex child that fills the
		// panel exactly (cockpit.css), so drop any inline height. Elsewhere,
		// fall back to a viewport measurement.
		if (document.body.classList.contains("neoffice-cockpit")) {
			$wrap.css("height", "");
		} else {
			const top = $wrap.get(0).getBoundingClientRect().top;
			$wrap.css("height", Math.max(420, window.innerHeight - top - 14) + "px");
		}

		// Loader stays up until the viewer reports the document is rendered —
		// server-side Chrome PDF generation can take a few seconds, and an
		// empty grey viewer in the meantime reads as "broken".
		const $loader = $wrap.find(".pdfjs-loader").show();
		clearTimeout(this._pdfjs_loader_timeout);
		// safety net: never strand the spinner if no load/error event fires
		this._pdfjs_loader_timeout = setTimeout(() => $loader.hide(), 30000);

		// PDF.js v6 no longer URL-decodes the ?file= query param, so drive
		// the viewer programmatically instead: boot it once with an empty
		// file, then open() each (re)rendered PDF — also lets us force the
		// thumbnail sidebar open through the proper API.
		const iframe = $wrap.find("iframe").get(0);
		const pdf_url = new URL(this.get_pdf_url(), window.location.origin).href;
		const open_in_viewer = () => {
			const app = this.viewer_app();
			if (!app) return;
			try {
				// official AppOption, consulted on every document load:
				// 1 = SidebarView.THUMBS → thumbnails open by default
				iframe.contentWindow.PDFViewerApplicationOptions.set("sidebarViewOnLoad", 1);
			} catch (e) {
				// option surface moved — viewer still works, sidebar closed
			}
			try {
				// the v6 viewer styles itself with CSS light-dark() following
				// prefers-color-scheme (the OS) — pin it to the DESK theme
				const desk_theme =
					document.documentElement.getAttribute("data-theme-mode") ||
					document.documentElement.getAttribute("data-theme") ||
					"light";
				iframe.contentWindow.document.documentElement.style.colorScheme =
					desk_theme.includes("dark") ? "dark" : "light";
			} catch (e) {
				// theming is cosmetic — never block the preview on it
			}
			app.initializedPromise.then(() => {
				this.hijack_viewer_print(iframe, app);
				const drop_loader = () => {
					clearTimeout(this._pdfjs_loader_timeout);
					$loader.hide();
				};
				app.eventBus.on("documentloaded", drop_loader, { once: true });
				app.eventBus.on("documenterror", drop_loader, { once: true });
				app.open({ url: pdf_url });
			});
		};
		//// Neoffice — PDF.js viewer: boot it once, then open each PDF in it.
		if (iframe.getAttribute("data-viewer-booted")) {
			open_in_viewer();
		} else {
			//// Neoffice — PDF.js block (see ▼▼▼ above): boot the vendored viewer once, then open() each PDF.
			iframe.addEventListener(
				"load",
				() => {
					iframe.setAttribute("data-viewer-booted", "1");
					open_in_viewer();
				},
				{ once: true }
			);
			//// Neoffice — PDF.js block continues (see ▼▼▼ above).
			// explicit empty file → the generic viewer skips its default doc
			iframe.setAttribute("src", "/assets/frappe/pdfjs/web/viewer.html?file=");
		}
	}

	print_pdfjs() {
		// print server / raw (QZ tray) printing keep their dedicated flow
		if (cint(this.print_settings.enable_print_server) || this.is_raw_printing()) {
			return this.printit();
		}
		const app = this.viewer_app();
		if (app && app.pdfDocument) {
			return this.print_pdf_natively(app);
		}
		//// Neoffice — 16: upstream's Print may print the generated PDF (Print Settings); the fallback follows it.
		if (cint(this.print_settings.print_generated_pdf)) return this.print_pdf();
		this.render_page("/printview?", true);
	}

	// PDF.js prints by rasterizing every page onto a canvas at `printResolution`
	// dpi (150 by default), so text, logos and the QR bill come out of the
	// printer visibly fuzzy. Hand the PDF bytes the viewer already holds to the
	// browser's own PDF printer instead: vector output, no server round-trip.
	// Falls back to the viewer's raster print if the browser refuses the frame.
	print_pdf_natively(app) {
		return app.pdfDocument
			.getData()
			.then((data) => {
				const url = URL.createObjectURL(new Blob([data], { type: "application/pdf" }));
				let iframe = this._native_print_frame;
				if (iframe) {
					URL.revokeObjectURL(iframe.getAttribute("data-blob-url"));
				} else {
					iframe = document.createElement("iframe");
					// must stay rendered — a display:none frame never loads the
					// PDF plugin — just invisible and out of the way
					iframe.setAttribute(
						"style",
						"position:fixed;right:0;bottom:0;width:1px;height:1px;" +
							"opacity:0;border:0;pointer-events:none"
					);
					document.body.appendChild(iframe);
					this._native_print_frame = iframe;
				}
				iframe.setAttribute("data-blob-url", url);
				return new Promise((resolve, reject) => {
					// no load event = no PDF plugin (or it is blocked)
					const timeout = setTimeout(() => reject(new Error("pdf frame timeout")), 10000);
					iframe.onload = () => {
						clearTimeout(timeout);
						try {
							iframe.contentWindow.focus();
							iframe.contentWindow.print();
							resolve();
						} catch (e) {
							reject(e);
						}
					};
					iframe.setAttribute("src", url);
				});
			})
			.catch(() => app.eventBus.dispatch("print", { source: this }));
	}

	// The viewer's own printer icon and Ctrl+P go through that same raster print
	// service — route them to the native path too, so quality does not depend on
	// which print control the user reaches for.
	hijack_viewer_print(iframe, app) {
		let doc;
		try {
			doc = iframe.contentWindow.document;
		} catch (e) {
			return; // cross-origin safety net — never expected (same origin)
		}
		if (doc.documentElement.dataset.neofficePrintHijacked) return;
		doc.documentElement.dataset.neofficePrintHijacked = "1";

		const take_over = (e) => {
			e.preventDefault();
			e.stopPropagation();
			this.print_pdf_natively(app);
		};
		// capture on the document: runs before the viewer's own handlers, which
		// sit on the buttons themselves
		doc.addEventListener(
			"click",
			(e) => {
				if (e.target.closest?.("#printButton, #secondaryPrint")) take_over(e);
			},
			true
		);
		doc.addEventListener(
			"keydown",
			(e) => {
				if ((e.ctrlKey || e.metaKey) && !e.shiftKey && !e.altKey && e.key?.toLowerCase() === "p") {
					take_over(e);
				}
			},
			true
		);
	}

	download_pdfjs() {
		const app = this.viewer_app();
		if (app && app.pdfDocument) {
			return app.eventBus.dispatch("download", { source: this });
		}
		//// Neoffice — no document in the viewer yet: fall back to upstream's PDF download (render_pdf).
		this.render_pdf();
	}
	//// Neoffice ▲▲▲ embedded PDF.js preview

	setup_sidebar() {
		this.sidebar = this.page.sidebar.addClass("print-preview-sidebar");
		this.add_sidebar_heading(__("Format"));

		this.print_format_field = this.add_sidebar_item({
			fieldtype: "Link",
			fieldname: "print_format",
			options: "Print Format",
			label: __("Print Format"),
			get_query: () => {
				const restricted = frappe.meta.get_restricted_print_formats(this.frm.doctype);
				return {
					filters: {
						doc_type: this.frm.doctype,
						print_format_for: ["in", ["DocType", ""]],
						...(restricted.length && { name: ["not in", restricted] }),
					},
				};
			},
			change: () => {
				frappe.model.user_settings.save(
					this.frm.doctype,
					"print_format",
					this.selected_format()
				);
				this.update_letterhead_for_print_format().then(() => this.refresh_print_format());
			},
		});
		this.print_format_selector = this.print_format_field.$input;

		this.language_field = this.add_sidebar_item({
			fieldtype: "Link",
			fieldname: "language",
			label: __("Language"),
			options: "Language",
			change: () => {
				this.set_user_lang();
				this.preview();
			},
		});
		this.language_selector = this.language_field.$input;

		let description = "";
		if (!cint(this.print_settings.repeat_header_footer)) {
			description = __("{0} is disabled", [
				`<a href="/desk/print-settings/Print Settings">${__(
					"Repeat Header and Footer"
				)}</a>`,
			]);
		}
		const print_view = this;
		this.letterhead_field = this.add_sidebar_item({
			fieldtype: "Link",
			fieldname: "letterhead",
			options: "Letter Head",
			label: __("Letter Head"),
			description: description,
			change: function () {
				this.set_description(this.get_value() ? description : "");
				print_view.preview();
			},
		});
		this.letterhead_selector = this.letterhead_field.$input;
		this.setup_style_picker();
		this.setup_page_settings();
		this.sidebar_dynamic_section = $(`<div class="dynamic-settings"></div>`).appendTo(
			this.sidebar
		);
	}

	add_sidebar_heading(label, parent) {
		return $(`<div class="print-sidebar-heading">${label}</div>`).appendTo(
			parent || this.sidebar
		);
	}

	setup_page_settings() {
		this.page_overrides = {};
		this.page_settings = $(`<div class="print-page-settings"></div>`).appendTo(this.sidebar);
		this.add_sidebar_heading(__("Page"), this.page_settings);
		const set = (key, value) => {
			if (value === "" || value == null) delete this.page_overrides[key];
			else this.page_overrides[key] = value;
			this.preview();
		};
		const make = (df) =>
			frappe.ui.form.make_control({ df, parent: this.page_settings, render_input: 1 });
		make({
			fieldtype: "Select",
			fieldname: "pdf_page_size",
			label: __("Paper Size"),
			options: [
				{ label: __("Default"), value: "" },
				"A4",
				"A5",
				"A3",
				"Letter",
				"Legal",
				"Tabloid",
			],
			change() {
				set("pdf_page_size", this.get_value());
			},
		});
		make({
			fieldtype: "Select",
			fieldname: "page_orientation",
			label: __("Orientation"),
			options: [
				{ label: __("Default"), value: "" },
				{ label: __("Portrait"), value: "Portrait" },
				{ label: __("Landscape"), value: "Landscape" },
			],
			change() {
				set("page_orientation", this.get_value());
			},
		});
	}

	make_default_format() {
		const format = this.selected_format();
		if (format === "Standard") {
			frappe.show_alert({
				message: __("Standard is used when no default is set"),
				indicator: "blue",
			});
			return;
		}
		frappe.call("frappe.printing.doctype.print_format.print_format.make_default", {
			name: format,
		});
	}

	get_print_settings_param() {
		const settings = Object.assign({}, this.additional_settings);
		if (!this.get_print_format().raw_printing) {
			Object.assign(settings, this.page_overrides);
		}
		if (this.selected_format() === "Standard") {
			if (this.print_font) settings.print_font = this.print_font;
		}
		return settings;
	}

	setup_style_picker() {
		this.style_picker = $(`<div class="print-style-picker">
			<div class="print-sidebar-heading">${__("Style")}</div>
			<div class="form-group"><div class="print-style-options"></div></div>
		</div>`).appendTo(this.sidebar);
		const print_view = this;
		frappe.ui.form.make_control({
			df: {
				fieldtype: "Select",
				fieldname: "print_font",
				label: __("Font"),
				options: [
					{ label: __("Default"), value: "" },
					"Inter",
					"Roboto",
					"Open Sans",
					"Lato",
					"Noto Sans",
					"IBM Plex Sans",
					"Lora",
					"Merriweather",
				],
				change() {
					print_view.print_font = this.get_value();
					print_view.preview();
				},
			},
			parent: this.style_picker,
			render_input: 1,
		});
		this.style_picker.on("click", ".print-style-option", (e) => {
			this.print_style = e.currentTarget.dataset.style;
			this.render_style_options();
			this.preview();
		});
		frappe
			.xcall("frappe.printing.page.print.print.get_print_styles", undefined, "GET")
			.then((names) => {
				const rank = (name) =>
					STANDARD_PRINT_STYLES.includes(name)
						? STANDARD_PRINT_STYLES.indexOf(name)
						: STANDARD_PRINT_STYLES.length;
				this.print_styles = names.sort((a, b) => rank(a) - rank(b));
				this.render_style_options();
			});
	}

	render_style_options() {
		const styles = this.print_styles || [];
		const active = this.print_style || this.print_settings.print_style;
		this.style_picker.find(".print-style-options").html(
			styles
				.map((name) => {
					const slug = frappe.scrub(name).replace(/_/g, "-");
					const selected = name === active;
					return `<button type="button" class="print-style-option${
						selected ? " active" : ""
					}" data-style="${frappe.utils.escape_html(name)}" aria-pressed="${selected}">
						<span class="print-style-thumb print-style-thumb--${frappe.utils.escape_html(slug)}">
							<span class="thumb-label"></span>
							<span class="thumb-fields"><i></i><i></i></span>
							<span class="thumb-table"><i></i><i></i><i></i></span>
						</span>
						<span class="print-style-name">${frappe.utils.escape_html(this.print_style_label(name))}</span>
					</button>`;
				})
				.join("")
		);
		this.toggle_style_picker();
	}

	print_style_label(name) {
		return STANDARD_PRINT_STYLES.includes(name) ? __(name) : name;
	}

	toggle_style_picker() {
		this.style_picker?.toggle(
			this.selected_format() === "Standard" && !!(this.print_styles || []).length
		);
		this.page_settings?.toggle(!this.get_print_format().raw_printing);
	}

	get_print_style() {
		if (this.selected_format() !== "Standard") return "";
		return this.print_style || this.print_settings.print_style || "";
	}

	add_sidebar_item(df, is_dynamic) {
		if (df.fieldtype == "Select") {
			df.input_class = "btn btn-default btn-sm text-left";
		}

		let field = frappe.ui.form.make_control({
			df: df,
			parent: is_dynamic ? this.sidebar_dynamic_section : this.sidebar,
			render_input: 1,
		});

		if (df.default != null) {
			field.set_input(df.default);
		}

		return field;
	}

	setup_menu() {
		this.page.clear_menu();

		this.page.add_menu_item(__("Full Page"), () => this.render_page("/printview?"));
		this.page.add_menu_item(
			__("Refresh"),
			() => this.refresh_print_format(),
			false,
			"Shift+R"
		);
		if (frappe.model.can_write("Print Format")) {
			this.page.add_menu_item(__("Set as Default Format"), () => this.make_default_format());
		}

		this.page.add_menu_item(__("Print Settings"), () => {
			frappe.set_route("Form", "Print Settings");
		});

		if (this.print_settings.enable_raw_printing == "1") {
			this.page.add_menu_item(__("Raw Printing Setting"), () => {
				this.printer_setting_dialog();
			});
		}

		if (frappe.model.can_create("Print Format")) {
			this.page.add_menu_item(__("Customize"), () => this.edit_print_format());
		}

		if (cint(this.print_settings.enable_print_server)) {
			this.page.add_menu_item(__("Select Network Printer"), () =>
				this.network_printer_setting_dialog()
			);
		}
	}

	show(frm) {
		this.frm = frm;
		this.set_title();
		this.set_breadcrumbs();
		this.setup_customize_dialog();

		//// Neoffice — upstream's "Try the new Print Designer" link (and its Frappe Cloud marketplace link) is commented
		//// out below (284de7ffe5 2023-12-09 "Remove try builder", no rationale given).
		//// 16 removed that link itself: nothing left to comment out.
		let tasks = [
			this.set_default_print_format,
			this.set_default_print_language,
			this.update_letterhead_for_print_format,
			this.preview,
		].map((fn) => fn.bind(this));

		this.setup_additional_settings();
		//// Neoffice — tell the apps which document the page shows, so they can offer their own way to print it (the
		//// office's printers through Neodesk: neoffice_theme/public/js/neodesk_printing.js, 16.10.2026). Upstream
		//// has no hook here and keeps its PrintView local to the page; a handler receives this view (its page, frm,
		//// and the print format, letter head and language chosen in it).
		$(document).trigger("print-view-show", [this]);
		return frappe.run_serially(tasks);
	}

	set_breadcrumbs() {
		const items = frappe.ui.form.get_breadcrumbs(this.frm);
		// the form is one page back from here, so the document stays a way to reach it
		items[items.length - 1].href = `/desk/${frappe.router.slug(
			this.frm.doctype
		)}/${encodeURIComponent(this.frm.docname)}`;
		items.push({ label: __("Print") });
		this.page.set_breadcrumbs(items);
	}

	setup_additional_settings() {
		this.additional_settings = {};
		this.sidebar_dynamic_section.empty();
		frappe
			.xcall("frappe.printing.page.print.print.get_print_settings_to_show", {
				doctype: this.frm.doc.doctype,
				docname: this.frm.doc.name,
			})
			.then((settings) => this.add_settings_to_sidebar(settings));
	}

	add_settings_to_sidebar(settings) {
		for (let df of settings) {
			let field = this.add_sidebar_item(
				{
					...df,
					change: () => {
						const val = field.get_value();
						this.additional_settings[field.df.fieldname] = val;
						this.preview();
					},
				},
				true
			);
		}
	}

	edit_print_format() {
		let print_format = this.get_print_format();
		let is_custom_format =
			print_format.name &&
			(print_format.print_format_builder || print_format.print_format_builder_beta) &&
			print_format.standard === "No";

		let is_standard_jinja_custom =
			print_format.standard === "Yes" &&
			print_format.custom_format &&
			print_format.print_format_type === "Jinja";

		if (is_standard_jinja_custom) {
			frappe.model.with_doctype("Print Format", () => {
				frappe.model.with_doc("Print Format", print_format.name, () => {
					let newdoc = frappe.model.copy_doc(
						frappe.get_doc("Print Format", print_format.name)
					);
					frappe.set_route("Form", "Print Format", newdoc.name);
				});
			});
			return;
		}

		let is_editable = print_format.name && print_format.custom_format;

		if (is_editable) {
			frappe.model.clear_doc("Print Format", print_format.name);
			frappe.set_route("Form", "Print Format", print_format.name);
			return;
		}

		if (is_custom_format) {
			if (print_format.print_format_builder_beta) {
				frappe.set_route("print-format-builder-beta", print_format.name);
			} else {
				frappe.set_route("print-format-builder", print_format.name);
			}
			return;
		}
		// start a new print format
		frappe.prompt(
			[
				{
					label: __("New Print Format Name"),
					fieldname: "print_format_name",
					fieldtype: "Data",
					reqd: 1,
				},
				{
					label: __("Based On"),
					fieldname: "based_on",
					fieldtype: "Read Only",
					default: print_format.name || "Standard",
				},
			],
			(data) => {
				frappe.call({
					method: "frappe.printing.doctype.print_format.print_format.create_custom_format",
					args: {
						doctype: this.frm.doctype,
						name: data.print_format_name,
						based_on: data.based_on,
					},
					callback: (r) => {
						if (r.message) {
							frappe.set_route("print-format-builder-beta", r.message.name);
							this.set_print_format_value(data.print_format_name);
						}
					},
				});
			},
			__("New Custom Print Format"),
			__("Start")
		);
	}

	refresh_print_format() {
		this.toggle_style_picker();
		this.set_default_print_language();
		this.preview();
	}

	async update_letterhead_for_print_format() {
		const format_name = this.selected_format();
		if (!format_name || format_name === "Standard") {
			return this.set_default_letterhead();
		}
		const { format_data } = this.get_print_format(format_name);
		let letter_head = null;
		try {
			letter_head = format_data ? JSON.parse(format_data)?.letter_head : null;
		} catch (_) {
			// malformed format_data — fall through to default letterhead
		}
		if (letter_head) {
			this.set_letterhead_value(letter_head);
		} else if (letter_head === "") {
			this.set_letterhead_value("");
		} else {
			return this.set_default_letterhead();
		}
	}

	// bind_events () {
	// 	// // hide print view on pressing escape, only if there is no focus on any input
	// 	// $(document).on("keydown", function (e) {
	// 	// 	if (e.which === 27 && me.frm && e.target === document.body) {
	// 	// 		me.hide();
	// 	// 	}
	// 	// });
	// }

	setup_customize_dialog() {
		let print_format = this.get_print_format();
		$(document).on("new-print-format", (e) => {
			frappe.prompt(
				[
					{
						label: __("New Print Format Name"),
						fieldname: "print_format_name",
						fieldtype: "Data",
						reqd: 1,
					},
					{
						label: __("Based On"),
						fieldname: "based_on",
						fieldtype: "Read Only",
						default: print_format.name || "Standard",
					},
				],
				(data) => {
					frappe.call({
						method: "frappe.printing.doctype.print_format.print_format.create_custom_format",
						args: {
							doctype: this.frm.doctype,
							name: data.print_format_name,
							based_on: data.based_on,
						},
						callback: (r) => {
							if (r.message) {
								frappe.set_route("print-format-builder-beta", r.message.name);
							}
						},
					});
				},
				__("New Custom Print Format"),
				__("Start")
			);
		});
	}

	on_preview_load(iframe) {
		const doc = iframe.contentDocument;
		if (!doc?.body) return;
		this.preview_bar.attach(iframe);
		doc.addEventListener("keydown", (e) => this.handle_print_keys(e));
	}

	get_page_metrics(doc) {
		const body = doc.body;
		const body_rect = body.getBoundingClientRect();
		const scale = body.offsetHeight / (body_rect.height || 1);
		const bottom_of = (el) => (el.getBoundingClientRect().bottom - body_rect.top) * scale;
		const height_of = (el) => (el ? el.getBoundingClientRect().height * scale : 0);
		const header = doc.querySelector(".document-header-content");
		const repeated = this.print_settings?.repeat_header_footer
			? (header ? bottom_of(header) - parseFloat(getComputedStyle(body).paddingTop) : 0) +
			  height_of(doc.querySelector(".document-footer-content"))
			: 0;
		return {
			top: body.offsetTop,
			width: body.offsetWidth,
			starts: frappe.ui.PrintPreviewBar.measure_pages({
				page: body,
				page_height: parseFloat(getComputedStyle(body).minHeight) || body.offsetHeight,
				breaks: ".section.page-break, .print-format > .page-break:not(:last-child)",
				repeated,
			}),
		};
	}

	handle_print_keys(e) {
		if (!(e.ctrlKey || e.metaKey) || e.altKey) return;
		const key = e.key.toLowerCase();
		if (key === "p") {
			e.preventDefault();
			e.shiftKey ? this.render_pdf() : this.printit();
		} else if (key === "e" && e.shiftKey) {
			e.preventDefault();
			this.email_doc();
		}
	}

	email_doc() {
		const settings = this.get_print_settings_param();
		const print_options = {
			print_format: this.selected_format(),
			letter_head: this.selected_letterhead() || "",
			print_style: this.get_print_style() || undefined,
			print_settings: Object.keys(settings).length ? settings : undefined,
		};
		const set_print_options = (composer) => {
			if (this.lang_code) composer.dialog.set_value("print_language", this.lang_code);
		};
		const form = this.frm.email_doc
			? this.frm
			: frappe.views.formview?.[this.frm.doctype]?.frm;
		if (form && form.docname === this.frm.docname) {
			set_print_options(form.email_doc(undefined, print_options));
			return;
		}
		frappe.set_route("Form", this.frm.doctype, this.frm.docname).then(() => {
			const frm = frappe.views.formview?.[this.frm.doctype]?.frm;
			frm && set_print_options(frm.email_doc(undefined, print_options));
		});
	}

	setup_keyboard_shortcuts() {
		this.wrapper.find(".print-toolbar a.btn-default").each((i, el) => {
			frappe.ui.keys.get_shortcut_group(this.frm.page).add($(el));
		});

		[
			//// Neoffice — 16 added these two shortcuts: here they do what the Print and Download PDF buttons do.
			["ctrl+p", () => this.print_pdfjs(), __("Print")],
			["shift+ctrl+p", () => this.download_pdfjs(), __("Download PDF")],
			["shift+ctrl+e", () => this.email_doc(), __("Email")],
		].forEach(([shortcut, action, description]) => {
			frappe.ui.keys.add_shortcut({
				shortcut,
				action: (e) => {
					e?.preventDefault?.();
					action();
				},
				page: this.page,
				description,
				ignore_inputs: true,
			});
		});
	}

	set_default_letterhead() {
		const get_default = () =>
			frappe.db
				.get_value("Letter Head", { disabled: 0, is_default: 1 }, "name")
				.then(({ message }) => {
					this.set_letterhead_value(message?.name || "");
				});

		if (!this.frm.doc.letter_head) return get_default();

		return frappe.db
			.get_value("Letter Head", { name: this.frm.doc.letter_head, disabled: 0 }, "name")
			.then(({ message }) =>
				message?.name ? this.set_letterhead_value(message.name) : get_default()
			);
	}

	set_user_lang() {
		this.lang_code = this.language_field
			? this.language_field.get_value()
			: this.language_selector.val();
	}

	set_default_print_language() {
		let print_format = this.get_print_format();
		this.lang_code =
			this.frm.doc.language || print_format.default_print_language || frappe.boot.lang;
		if (this.language_field) this.language_field.set_input(this.lang_code);
		else this.language_selector.val(this.lang_code);
	}

	toggle_raw_printing() {
		const is_raw_printing = this.is_raw_printing();
		this.wrapper.find(".btn-print-preview").toggle(!is_raw_printing);
		this.wrapper.find(".btn-download-pdf").toggle(!is_raw_printing);
	}

	renders_via_generator(print_format) {
		return (
			!!print_format.print_format_builder_beta &&
			!print_format.custom_format &&
			!print_format.raw_printing
		);
	}

	preview() {
		this.toggle_style_picker();
		this.toggle_raw_printing();
		let print_format = this.get_print_format();
		//// Neoffice — 16: the builder-format test is renders_via_generator(). Upstream 16 sends every non-raw
		//// format into this wrapper; only builder formats stay here, the others show the real PDF below, as on 15.
		if (this.renders_via_generator(print_format)) {
			//// Neoffice — the builder-beta preview also hides the PDF.js viewer (e1a3fd4e35 2026-06-12), and its iframe
			//// is set to 100vh before preview_beta() sizes it (4c842a98fc 2023-10-30 "First change v15", no rationale).
			//// 16: preview_beta() sets its own height right after, so the 100vh line below has no effect.
			this.print_wrapper.find(".print-preview-wrapper").hide();
			this.print_wrapper.find(".pdfjs-preview-wrapper").hide(); //// added
			this.print_wrapper.find(".preview-beta-wrapper").show();
			this.print_wrapper.find('.preview-beta-wrapper iframe').css("height","100vh"); //// added
			this.preview_beta();
			return;
		}

		//// Neoffice: default preview = the real PDF in the embedded PDF.js
		//// viewer. Only raw printing keeps the legacy HTML message path
		//// (there is no PDF to show for raw commands).
		if (!print_format.raw_printing) {
			this.preview_pdfjs();
			return;
		}

		this.print_wrapper.find(".preview-beta-wrapper").hide();
		this.print_wrapper.find(".pdfjs-preview-wrapper").hide(); //// added
		this.print_wrapper.find(".print-preview-wrapper").show();

		this.get_print_html((out) => {
			if (!out.html) {
				out.html = this.get_no_preview_html();
			}

			const $print_format = this.print_wrapper.find("iframe");
			this.$print_format_body = $print_format.contents();
			this.setup_print_format_dom(out, $print_format);

			const print_height = $print_format.get(0).offsetHeight;
			const $message = this.wrapper.find(".page-break-message");

			const print_height_inches = frappe.dom.pixel_to_inches(print_height);
			// if contents are large enough, indicate that it will get printed on multiple pages
			// Maximum height for an A4 document is 11.69 inches
			if (print_height_inches > 11.69) {
				$message.text(__("This may get printed on multiple pages"));
			} else {
				$message.text("");
			}
		});
	}

	preview_beta() {
		const iframe = this.print_wrapper.find(".preview-beta-wrapper iframe");
		let params = new URLSearchParams({
			doctype: this.frm.doc.doctype,
			name: this.frm.doc.name,
			print_format: this.selected_format(),
		});
		if (this.lang_code) {
			params.append("_lang", this.lang_code);
		}
		let letterhead = this.get_letterhead();
		if (letterhead) {
			params.append("letterhead", letterhead);
		}
		const settings = this.get_print_settings_param();
		if (Object.keys(settings).length) {
			params.append("settings", JSON.stringify(settings));
		}
		if (this.get_print_style()) {
			params.append("style", this.get_print_style());
		}
		this._req?.abort();
		iframe.off("load").on("load", () => this.on_preview_load(iframe.get(0)));
		iframe.removeAttr("srcdoc");
		iframe.prop("src", `/printpreview?${params.toString()}`);
		iframe.css("height", "calc(100vh - var(--page-head-height))");
	}

	preview_html() {
		this.get_print_html((out) => {
			const iframe = this.print_wrapper.find(".preview-beta-wrapper iframe");
			iframe.off("load").on("load", () => {
				const doc = iframe.get(0).contentDocument;
				doc.querySelectorAll('[id="footer-html"]').forEach((footer) => {
					footer.classList.add("hidden-pdf");
					footer.classList.remove("visible-pdf");
				});
				this.render_barcodes(doc);
				this.on_preview_load(iframe.get(0));
			});
			iframe.prop("srcdoc", this.get_preview_document(out));
			iframe.css("height", "calc(100vh - var(--page-head-height))");
		});
	}

	get_preview_document(out) {
		const is_rtl = frappe.utils.is_rtl(this.lang_code);
		const print_css = frappe.assets.bundled_asset("print.bundle.css", is_rtl);
		return `<!DOCTYPE html>
			<html lang="${this.lang_code}" dir="${is_rtl ? "rtl" : "ltr"}">
			<head>
				<meta charset="utf-8">
				<link href="${frappe.urllib.get_base_url()}${print_css}" rel="stylesheet">
				<style>${out.style || ""}</style>
				<style>${out.page_style || ""}</style>
			</head>
			<body>
				<div class="print-format-gutter">
					<div class="print-format">${out.html || this.get_no_preview_html()}</div>
				</div>
			</body>
			</html>`;
	}

	render_barcodes(doc) {
		doc.querySelectorAll("svg[data-barcode-value]").forEach((el) => {
			const get_options = frappe.ui.form.ControlBarcode.prototype.get_options.bind({
				df: { options: el.dataset.options },
			});
			JsBarcode(el, el.dataset.barcodeValue, get_options(el.dataset.barcodeValue));
			el.setAttribute("width", "100%");
		});
	}

	setup_print_format_dom(out, $print_format) {
		this.print_wrapper.find(".print-format-skeleton").remove();
		let base_url = frappe.urllib.get_base_url();
		let print_css = frappe.assets.bundled_asset(
			"print.bundle.css",
			frappe.utils.is_rtl(this.lang_code)
		);
		this.$print_format_body
			.find("html")
			.attr("dir", frappe.utils.is_rtl(this.lang_code) ? "rtl" : "ltr");
		this.$print_format_body.find("html").attr("lang", this.lang_code);
		this.$print_format_body.find("head").html(
			`<link href="${base_url}${print_css}" rel="stylesheet">
			<style type="text/css">${out.style}</style>`
		);

		this.$print_format_body
			.find("body")
			.html(`<div class="print-format print-format-preview">${out.html}</div>`);
		this.render_barcodes(this.$print_format_body[0]);
		this.show_footer();

		this.$print_format_body.find(".print-format").css({
			display: "flex",
			flexDirection: "column",
		});

		this.$print_format_body.find(".page-break").css({
			display: "flex",
			"flex-direction": "column",
			flex: "1",
		});

		setTimeout(() => {
			$print_format.height(this.$print_format_body.find(".print-format").outerHeight());

			// Add keyboard shortcut to refresh the print preview inside the iframe,
			// since Frappe's default shortcuts don't work within iframes.

			const iframe = this.print_wrapper.find("iframe.print-format-container")[0];
			const iframeDoc = iframe.contentDocument || iframe.contentWindow.document;

			// Add a flag on the iframe document to avoid duplicate listeners
			if (!iframeDoc._refreshShortcutAttached) {
				iframeDoc.addEventListener("keydown", (e) => {
					if (e.shiftKey && e.key.toLowerCase() === "r") {
						e.preventDefault();
						this.refresh_print_format();
					}
				});

				// Set the flag so this block won't run again
				iframeDoc._refreshShortcutAttached = true;
			}
		}, 500);
	}

	hide() {
		if (this.frm.setup_done && this.frm.page.current_view_name === "print") {
			this.frm.page.set_view(
				this.frm.page.previous_view_name === "print"
					? "main"
					: this.frm.page.previous_view_name || "main"
			);
		}
	}

	go_to_form_view() {
		frappe.route_options = {
			frm: this,
		};
		frappe.set_route("Form", this.frm.doctype, this.frm.docname);
	}

	show_footer() {
		// footer is hidden by default as reqd by pdf generation
		// simple hack to show it in print preview

		this.$print_format_body.find("#footer-html").attr(
			"style",
			`
			display: block !important;
			order: 1;
			margin-top: auto;
			padding-top: var(--padding-xl)
		`
		);
	}

	printit() {
		let me = this;

		if (cint(me.print_settings.enable_print_server)) {
			if (localStorage.getItem("network_printer")) {
				me.print_by_server();
			} else {
				me.network_printer_setting_dialog(() => me.print_by_server());
			}
		} else if (me.get_mapped_printer().length === 1) {
			// printer is already mapped in localstorage (applies for both raw and pdf )
			if (me.is_raw_printing()) {
				me.get_raw_commands(function (out) {
					frappe.ui.form
						.qz_connect()
						.then(function () {
							let printer_map = me.get_mapped_printer()[0];
							let data = [out.raw_commands];
							let config = qz.configs.create(printer_map.printer);
							return qz.print(config, data);
						})
						.then(frappe.ui.form.qz_success)
						.catch((err) => {
							frappe.ui.form.qz_fail(err);
						});
				});
			} else {
				frappe.show_alert(
					{
						message: __('PDF printing via "Raw Print" is not supported.'),
						subtitle: __(
							"Please remove the printer mapping in Printer Settings and try again."
						),
						indicator: "info",
					},
					14
				);
				//Note: need to solve "Error: Cannot parse (FILE)<URL> as a PDF file" to enable qz pdf printing.
			}
		} else if (me.is_raw_printing()) {
			// printer not mapped in localstorage and the current print format is raw printing
			frappe.show_alert(
				{
					message: __("Printer mapping not set."),
					subtitle: __(
						"Please set a printer mapping for this print format in the Printer Settings"
					),
					indicator: "warning",
				},
				14
			);
			me.printer_setting_dialog();
		} else if (cint(me.print_settings.print_generated_pdf)) {
			me.print_pdf();
		} else {
			me.render_page("/printview?", true);
		}
	}

	print_by_server() {
		let me = this;
		if (localStorage.getItem("network_printer")) {
			frappe.call({
				method: "frappe.utils.print_format.print_by_server",
				args: {
					doctype: me.frm.doc.doctype,
					name: me.frm.doc.name,
					printer_setting: localStorage.getItem("network_printer"),
					print_format: me.selected_format(),
					no_letterhead: me.with_letterhead() ? 0 : 1,
					letterhead: me.get_letterhead(),
					style: me.get_print_style() || undefined,
					settings: JSON.stringify(me.get_print_settings_param()),
					_lang: me.lang_code,
				},
				callback: function () {},
			});
		}
	}
	network_printer_setting_dialog(callback) {
		frappe.call({
			method: "frappe.printing.doctype.network_printer_settings.network_printer_settings.get_network_printer_settings",
			type: "GET",
			callback: function (r) {
				if (r.message) {
					let d = new frappe.ui.Dialog({
						title: __("Select Network Printer"),
						fields: [
							{
								label: "Printer",
								fieldname: "printer",
								fieldtype: "Select",
								reqd: 1,
								options: r.message,
							},
						],
						primary_action: function (values) {
							localStorage.setItem("network_printer", values.printer);
							if (typeof callback == "function") {
								callback();
							}
							d.hide();
						},
						primary_action_label: __("Select"),
					});
					d.show();
				}
			},
		});
	}
	async is_wkhtmltopdf_valid() {
		const is_valid = await frappe.xcall("frappe.utils.pdf.is_wkhtmltopdf_valid");
		// function returns true or false
		if (is_valid) return;
		frappe.msgprint({
			title: __("Invalid wkhtmltopdf version"),
			message:
				__("PDF generation may not work as expected.") +
				"<hr/>" +
				__("Please contact your system manager to install correct version.") +
				"<br/>" +
				__("Correct version :") +
				" <b><a href ='https://wkhtmltopdf.org/downloads.html'>" +
				__("wkhtmltopdf 0.12.x (with patched qt).") +
				"</a></b>",
			indicator: "red",
		});
	}
	//// Neoffice — backport of upstream develop's Chrome PDF generator, cherry-picked 2026-05-26 (upstream
	//// version-15 has no pdf_generator): the wkhtmltopdf check runs only when wkhtmltopdf renders (c64ffb849d
	//// 2025-09-25 "feat: Chrome PDF generator", f8f1531f29 2026-02-25 "fix: remove is_wkhtmltopdf_valid check…").
	//// Neoffice — Chrome PDF backport (see render_pdf): the format's own generator, else Print Settings'
	//// use_chrome_for_standard_format (40b4e486bb 2026-01-10 "feat: allow use of chrome pdf generator for
	//// standard print format"); render_page forwards it to download_pdf.
	//// Neoffice — Chrome PDF backport (see render_pdf): tell download_pdf which generator to use.
	//// 16 has all of this upstream (get_pdf_generator, get_page_url, Print Settings' pdf_generator): the code
	//// from render_pdf to get_page_url is upstream's. use_chrome_for_standard_format is not read here any more.
	render_pdf() {
		let print_format = this.get_print_format();
		if (
			!this.renders_via_generator(print_format) &&
			this.get_pdf_generator(print_format?.pdf_generator) === "wkhtmltopdf"
		) {
			this.is_wkhtmltopdf_valid();
		}
		let w = window.open(this.get_pdf_url());
		if (!w) {
			frappe.msgprint(__("Please enable pop-ups"));
		}
	}

	get_pdf_url() {
		let print_format = this.get_print_format();
		if (!this.renders_via_generator(print_format)) {
			return this.get_page_url(
				"/api/method/frappe.utils.print_format.download_pdf?",
				false,
				print_format?.pdf_generator
			);
		}
		let params = new URLSearchParams({
			doctype: this.frm.doc.doctype,
			name: this.frm.doc.name,
			print_format: this.selected_format(),
			letterhead: this.get_letterhead(),
		});
		const settings = this.get_print_settings_param();
		if (Object.keys(settings).length) {
			params.append("settings", JSON.stringify(settings));
		}
		if (this.lang_code) {
			params.append("_lang", this.lang_code);
		}
		if (this.get_print_style()) {
			params.append("style", this.get_print_style());
		}
		return frappe.urllib.get_full_url(
			`/api/method/frappe.utils.print_format_generator.download_pdf?${params}`
		);
	}

	print_pdf() {
		let frame, url, timer;
		let frozen = true;
		const unfreeze = () => {
			if (frozen) {
				frozen = false;
				frappe.dom.unfreeze();
			}
		};
		const cleanup = () => {
			clearTimeout(timer);
			frame?.remove();
			if (url) URL.revokeObjectURL(url);
		};
		const fail = () => {
			unfreeze();
			cleanup();
			frappe.msgprint(__("Could not prepare the PDF for printing. Try Download PDF."));
		};
		frappe.dom.freeze(__("Preparing PDF..."));
		fetch(this.get_pdf_url())
			.then((response) => {
				if (!response.ok) throw new Error(response.statusText);
				return response.blob();
			})
			.then((blob) => {
				url = URL.createObjectURL(blob);
				frame = document.createElement("iframe");
				frame.className = "print-pdf-frame";
				timer = setTimeout(fail, 15000);
				frame.onload = () => {
					clearTimeout(timer);
					unfreeze();
					try {
						frame.contentWindow.focus();
						frame.contentWindow.print();
					} catch (e) {
						fail();
						return;
					}
					timer = setTimeout(cleanup, 60000);
				};
				frame.src = url;
				document.body.appendChild(frame);
			})
			.catch(fail);
	}

	get_pdf_generator(pdf_generator) {
		if (!pdf_generator) {
			pdf_generator = this.print_settings.pdf_generator || "wkhtmltopdf";
		}
		return pdf_generator;
	}
	render_page(method, printit = false, pdf_generator) {
		let w = window.open(this.get_page_url(method, printit, pdf_generator));
		if (!w) {
			frappe.msgprint(__("Please enable pop-ups"));
			return;
		}
	}

	get_page_url(method, printit = false, pdf_generator) {
		pdf_generator = this.get_pdf_generator(pdf_generator);
		return frappe.urllib.get_full_url(
			method +
				"doctype=" +
				encodeURIComponent(this.frm.doc.doctype) +
				"&name=" +
				encodeURIComponent(this.frm.doc.name) +
				(printit ? "&trigger_print=1" : "") +
				"&format=" +
				encodeURIComponent(this.selected_format()) +
				"&no_letterhead=" +
				(this.with_letterhead() ? "0" : "1") +
				"&letterhead=" +
				encodeURIComponent(this.get_letterhead()) +
				"&settings=" +
				encodeURIComponent(JSON.stringify(this.get_print_settings_param())) +
				(this.lang_code ? "&_lang=" + this.lang_code : "") +
				(this.get_print_style()
					? "&style=" + encodeURIComponent(this.get_print_style())
					: "") +
				"&pdf_generator=" +
				encodeURIComponent(pdf_generator)
		);
	}

	get_print_html(callback) {
		let print_format = this.get_print_format();
		if (print_format.raw_printing) {
			callback({
				html: this.get_no_preview_html(),
			});
			return;
		}
		if (this._req) {
			this._req.abort();
		}
		this._req = frappe.call({
			method: "frappe.www.printview.get_html_and_style",
			args: {
				doc: this.frm.doc,
				print_format: this.selected_format(),
				no_letterhead: !this.with_letterhead() ? 1 : 0,
				letterhead: this.get_letterhead(),
				style: this.get_print_style() || undefined,
				settings: this.get_print_settings_param(),
				_lang: this.lang_code,
			},
			callback: function (r) {
				if (!r.exc) {
					callback(r.message);
				}
			},
		});
	}

	get_letterhead() {
		return this.selected_letterhead() || __("No Letterhead");
	}

	get_no_preview_html() {
		return `<div class="text-muted text-center" style="font-size: 1.2em;">
			${__("No Preview Available")}
		</div>`;
	}

	get_raw_commands(callback) {
		// fetches rendered raw commands from the server for the current print format.
		frappe.call({
			method: "frappe.www.printview.get_rendered_raw_commands",
			args: {
				doc: this.frm.doc,
				print_format: this.selected_format(),
				_lang: this.lang_code,
			},
			callback: function (r) {
				if (!r.exc) {
					callback(r.message);
				}
			},
		});
	}

	get_mapped_printer() {
		// returns a list of "print format: printer" mapping filtered by the current print format
		let print_format_printer_map = this.get_print_format_printer_map();
		if (print_format_printer_map[this.frm.doctype]) {
			return print_format_printer_map[this.frm.doctype].filter(
				(printer_map) => printer_map.print_format == this.selected_format()
			);
		} else {
			return [];
		}
	}

	get_print_format_printer_map() {
		// returns the whole object "print_format_printer_map" stored in the localStorage.
		try {
			return JSON.parse(localStorage.print_format_printer_map);
		} catch (e) {
			return {};
		}
	}

	set_default_print_format() {
		if (
			frappe.meta
				.get_print_formats(this.frm.doctype)
				.includes(this.print_format_selector.val())
		)
			return;

		const remembered = frappe.model.user_settings[this.frm.doctype]?.print_format;
		const usable = frappe.meta.get_print_formats(this.frm.doctype).includes(remembered);
		const default_format = (usable ? remembered : this.frm.meta.default_print_format) || "";
		const restricted = frappe.meta.get_restricted_print_formats(this.frm.doctype);
		this.set_print_format_value(
			restricted.includes(default_format) || default_format === "Standard"
				? ""
				: default_format
		);
	}

	set_print_format_value(value) {
		if (this.print_format_field) {
			this.print_format_field.set_input(value);
		} else {
			this.print_format_selector.val(value);
		}
	}

	set_letterhead_value(value) {
		if (this.letterhead_field) {
			this.letterhead_field.set_input(value);
		} else {
			this.letterhead_selector.val(value);
		}
	}

	selected_format() {
		const format = this.print_format_field
			? this.print_format_field.get_value()
			: this.print_format_selector.val();
		return format || "Standard";
	}

	selected_letterhead() {
		return this.letterhead_field
			? this.letterhead_field.get_value()
			: this.letterhead_selector.val();
	}

	is_raw_printing(format) {
		return this.get_print_format(format).raw_printing === 1;
	}

	get_print_format(format) {
		let print_format = {};
		if (!format) {
			format = this.selected_format();
		}

		if (locals[":Print Format"] && locals[":Print Format"][format]) {
			print_format = locals[":Print Format"][format];
		}

		return print_format;
	}

	with_letterhead() {
		return cint(this.get_letterhead() !== __("No Letterhead"));
	}

	set_style(style) {
		frappe.dom.set_style(style || frappe.boot.print_css, "print-style");
	}

	printer_setting_dialog() {
		// dialog for the Printer Settings
		this.print_format_printer_map = this.get_print_format_printer_map();
		this.data = this.print_format_printer_map[this.frm.doctype] || [];
		this.printer_list = [];
		frappe.ui.form.qz_get_printer_list().then((data) => {
			this.printer_list = data;
			const dialog = new frappe.ui.Dialog({
				title: __("Printer Settings"),
				fields: [
					{
						fieldtype: "Section Break",
					},
					{
						fieldname: "printer_mapping",
						fieldtype: "Table",
						label: __("Printer Mapping"),
						in_place_edit: true,
						data: this.data,
						get_data: () => {
							return this.data;
						},
						fields: [
							{
								fieldtype: "Select",
								fieldname: "print_format",
								default: 0,
								options: frappe.meta.get_print_formats(this.frm.doctype),
								read_only: 0,
								in_list_view: 1,
								label: __("Print Format"),
							},
							{
								fieldtype: "Select",
								fieldname: "printer",
								default: 0,
								options: this.printer_list,
								read_only: 0,
								in_list_view: 1,
								label: __("Printer"),
							},
						],
					},
				],
				primary_action: (values) => {
					let printer_mapping = values["printer_mapping"];
					if (printer_mapping && printer_mapping.length) {
						let print_format_list = printer_mapping.map((a) => a.print_format);
						let has_duplicate = print_format_list.some(
							(item, idx) => print_format_list.indexOf(item) != idx
						);
						if (has_duplicate)
							frappe.throw(
								__(
									"Cannot have multiple printers mapped to a single print format."
								)
							);
					} else {
						printer_mapping = [];
					}
					dialog.print_format_printer_map = this.get_print_format_printer_map();
					dialog.print_format_printer_map[this.frm.doctype] = printer_mapping;
					localStorage.print_format_printer_map = JSON.stringify(
						dialog.print_format_printer_map
					);
					dialog.hide();
				},
				primary_action_label: __("Save"),
			});
			dialog.show();
			if (!(this.printer_list && this.printer_list.length)) {
				frappe.throw(__("No Printer is Available."));
			}
		});
	}
};
