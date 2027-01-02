# Neoffice fork markers — version-16

Every Neoffice change to this branch is marked in place with `//// Neoffice — <reason>`, so that
`grep -rn "////"` maps our whole divergence from upstream `version-16` before a merge. A change that cannot
carry a comment is listed here.

This branch is our `version-15` merged with everything upstream changed between its `version-15` and its `version-16`.

- Website pages (sign-in, password, account, messages, errors): the site header and footer upstream 16 removes
  are kept. Marked in each template.

## The port of version-15 onto version-16 (2026-12-21)

The sections after this one are the record of `version-15`: their history still holds, and their rows still describe our
divergence wherever the file lives on 16. What the port changed:

**Carried to where 16 moved the code** (marked there when the file takes a comment):

| Change of version-15 | Where it lives on 16 |
|---|---|
| The `Users` workspace: restricted to the `Core` domain, `sequence_id` 60 (JSON, no marker) | `frappe/users/workspace/users/users.json` |
| The print view's action banner: no browser « Print », the second download link, the QR-bill nudge | `frappe/templates/print_formats/print_action_banner.html` |
| The desk shell's `animate.min.css` | `frappe/www/desk.html` (was `www/app.html`) |
| Our artwork on the splash screen (16 asks for the `.svg`, we keep the `.png`) | `frappe/templates/includes/splash_screen.html` |

**Gone with what upstream 16 removed**, so our change went with it:

- the `Tools` and `Welcome Workspace` workspaces (ours only hid them);
- the four form tours of `core`, `custom` and `printing` (ours were re-exports);
- the `Customization` and `Website` module onboardings and the five website onboarding steps (ours: our help address
  and the tours switched off);
- the `/apps` page (`www/apps.html`, `www/apps.css`): 16 redirects `/apps` to `/desk`;
- the `User Profile` and `Leaderboard` pages, and their domain restriction;
- the Print Designer link of the print view.

**Upstream has it now**: the Chrome PDF generator (with its own `pdf_generator` fields on Print Format and Print
Settings: keep upstream's fields and options, our version-15 copies and `use_chrome_for_standard_format` are not
needed), the icon sprites fetched by `include_icons()`, the `websockets` dependency, the Frappe SVG logo (the same
artwork as ours).

Frappe 16 asks for Python 3.14 (`requires-python`). No upstream workflow runs on this branch, and our own
(`fork-markers.yml`, `tests.yml`) still run on `version-15` only.

A few divergences cannot carry a comment: whitespace at a place where no comment can be written
(a dropped final newline), binary files, and pure-data files with no comment syntax (`.json`).
They are recorded here instead, so the map stays complete.

Baseline for everything below, written on `version-15`: `git diff v15.124.0 version-15`. The fork was based on `v15.89.0`
until the merge of upstream `v15.123.1` (2026-10-20), then `v15.124.0` (2026-10-22); the rows below
were written against `v15.89.0` and re-checked at the first merge (lot M at the end lists what the
merge changed here). Since the merge,
`python3 neoffice-ci/scripts/fork_markers.py check --base v15.124.0 --head version-15
--upstream-base v15.124.0` answers 0 unmarked hunks.

## Before changing what a user sees: not here

Since 2026-11-25 the desk's interface of this fork (`frappe/public`: JS, SCSS, HTML, Vue) is upstream's text (Frappe 16 on this
branch), but for 7 files kept on purpose (`socketio_client.js`, `scanner/index.js`, `jquery-bootstrap.js`,
`views/kanban/kanban_board.bundle.js`, `web_form/web_form_list.js`, `file_uploader/FileUploader.vue`,
`scss/login.bundle.scss`; their reasons are below). What Neoffice changes in the desk lives in the `neoffice_theme` app, on
Frappe 15 and 16 alike: on Frappe 15 its `public/js/*_15.js` files put our text on Frappe's classes through
`neoffice.desk.patcher`, and `public/css/desk_fork_15.css` carries what our SCSS added; on Frappe 16 its models do the
same work. A change of the desk made here is lost on Frappe 16 without a word, and the theme's CI refuses it
(`scripts/interface_sources.py check`: a file of `frappe/public` marked `////` that its list does not know). One of the 7
files changes here, with its `////` marker, then the theme's `interface_sources.py carried <file>`. The server side (Python,
templates) still changes here, marked, as below.

## Lot F1 — frappe/public/js

### Final newline dropped — restored at the v15.123.1 merge

`FileUploader.vue`, `form/form.js` and `model/indicator.js` had lost the final newline upstream ends
them with (bd41f1e7a5, 2025-02-26 "Update neov2"). It was put back at the merge, with upstream's
import order in `FileUploader.vue`; nothing is left to record.

### Gone (2026-11-24): the global left sidebar of 2025-10

`frappe/public/js/frappe/ui/sidebar.js` is upstream's again; `ui/apps_switcher.js`, `ui/apps_switcher.html`,
`ui/sidebar.html` and the three images of the switcher (`public/images/mobile-app.svg`, `web.svg`,
`settings-gear.svg`) are gone, with the navbar's hamburger and most of `scss/desk/sidebar.scss`. The NeoCockpit had
replaced that sidebar since 2026-06-10; `workspace.js` reads the spaces of the boot itself. A merge that brings one of
these files back has nothing of ours in it.

### Gone to the theme (2026-11-25): the desk's SCSS

`scss/common/css_variables.scss`, `grid.scss`, `modal.scss`, `quill.scss`, `scss/desk/desktop.scss`, `global.scss`,
`index.scss`, `navbar.scss`, `page.scss` and `sidebar.scss` are upstream's again; `scss/desk/form_sidebar.scss` and
`list_sidebar.scss`, ours, are gone. What they added or changed is `neoffice_theme/public/css/desk_fork_15.css`, first of
the sheets `www/app.py` puts right after Frappe's bundles (`app_include_css_first`), and what they took out of upstream's
rules is written there as the value we left. `scss/login.bundle.scss` stays ours (the login page, outside the desk).

What the fork's interface still carries, on purpose: `socketio_client.js`, `scanner/index.js`, `jquery-bootstrap.js`,
`views/kanban/kanban_board.bundle.js`, `web_form/web_form_list.js`, `file_uploader/FileUploader.vue` (a component of the
bundle) and `scss/login.bundle.scss`.

### Gone to the theme (2026-11-25): the lists and reports

Upstream's again: `list/base_list.js`, `list_factory.js`, `list_filter.js`, `list_sidebar.js`, `list_sidebar.html`,
`list_view.js`, `views/reports/report_view.js`, `report_factory.js`, `report_utils.js`, `query_report.js`,
`ui/filters/filter.js`, `filter_list.js` and `ui/group_by/group_by.js`. What was ours in them is put on Frappe 15's
classes by `neoffice_theme/public/js/list_model_15.js`, which also says `frappe.neo_list_args_supported` as our
list_view.js did. `list/list_settings.js` was ours only for « DocType required » translated, thrown without a doctype:
upstream's, untranslated.

### Gone to the theme (2026-11-25): the desk

Upstream's again: `desk.bundle.js`, `frappe/desk.js`, `ui/page.js`, `ui/toolbar/toolbar.js`, `views/workspace/workspace.js`,
`dom.js`, `router.js`, `utils/utils.js`, `utils/datetime.js`, `model/model.js`, `model/user_settings.js`,
`model/indicator.js`, `translate.js`, `views/breadcrumbs.js`, `ui/toolbar/search_utils.js`, `ui/toolbar/fuzzy_match.js`,
`ui/toolbar/search.js`, `ui/notifications/notifications.js`, `views/factory.js`, `views/workspace/blocks/block.js`,
`blocks/paragraph.js`, `widgets/chart_widget.js`, `links_widget.js`, `quick_list_widget.js`,
`views/dashboard/dashboard_view.js`, `views/file/file_view.js`, `views/kanban/kanban_view.js`, `views/treeview.js`,
`utils/datatable.js`, `onboarding_tours/onboarding_tours.js`, `ui/chart.js`, `ui/page.html` and `ui/toolbar/navbar.html`. What
was ours in them is put on Frappe
15's objects by `neoffice_theme/public/js/desk_model_15.js`, as we wrote it, with Frappe 15's fingerprints.

Still ours here, on purpose: `socketio_client.js` (the backport of upstream develop 1940c3e301 and the reconnection after a
restart; its client is the bundle's own import, and its test is here), `scanner/index.js` (its reader is the bundle's own
import), `jquery-bootstrap.js` (the Bootstrap plugins registered on the one jQuery: a build matter),
`views/kanban/kanban_board.bundle.js` (a lazy bundle) and `web_form/web_form_list.js` (the portal, where the theme's desk
scripts are not loaded).

### Gone to the theme (2026-11-25): the form

Upstream's again: `form/form.js`, `layout.js`, `tab.js`, `save.js`, `link_selector.js`, `quick_entry.js`,
`success_action.js`, `form_viewers.js`, `toolbar.js`, `workflow.js`, `sidebar/form_sidebar.js`, `controls/date.js`,
`controls/datetime.js`, `controls/link.js`, `controls/text_editor.js`, `footer/base_timeline.js`,
`footer/version_timeline_content_builder.js`, `formatters.js`, `model/create_new.js` and `ui/field_group.js`. Each method
we had changed or added in them is put on Frappe 15's classes by `neoffice_theme/public/js/form_model_15.js`, as we wrote
it, with Frappe 15's fingerprint of each method it replaces; the two constructors we had changed (the link selector's,
the form viewers'), the form menu and the timeline are said there. The fork's test of the Preview / Print button moved
with its methods (`neoffice_theme/tests/js/the_preview_button_follows_print.test.js`).

### Gone to the theme (2026-11-25): the table of a form

`frappe/public/js/frappe/form/grid.js`, `grid_row.js` and `grid_row_form.js` are upstream's again. Each method we had
changed or added in them (the full-screen table, the in-table « + Add row », the pinned columns, the widths without the
11-column cap, the horizontal scroll, the bulk edit, the duplicated rows, the backport of upstream frappe#22862) is put on
Frappe 15's classes by `neoffice_theme/public/js/grid_model_15.js`, as we wrote it, with Frappe 15's fingerprint of
each method it replaces (a merge that rewrites one is said in the desk's console). `scss/common/grid.scss` stays here
until the theme carries the sheets. A merge that changes the three files has nothing of ours in them.

### Gone to the theme (2026-11-25): the e-mail composer and what the desk says about a request

`frappe/public/js/frappe/views/communication.js` and `frappe/public/js/frappe/request.js` are upstream's again. The
composer as Neoffice has it (CC / BCC on one row, the template beside the schedule, the signature looked up only by
who may read Email Account) is `neoffice_theme/public/js/communication_composer.js`, on Frappe 15 and 16; its drafts
moved from IndexedDB to localStorage, an old one read and carried over the first time it is asked for. `frappe.call`
(no « Connection Lost » from navigator.onLine) and `frappe.request.call` (one « Connection Lost » for a request that
reached no server, the refusal that asks whether the session lives, the `silent` reading refused in the console) are
`neoffice_theme/public/js/request_model.js`, put through the theme's patcher with Frappe 15's fingerprints; its test
(`neoffice_theme/tests/test_a_background_refusal_opens_no_window.py`) replaces the fork's. A merge that changes either
file has nothing of ours in it; a rewritten `frappe.call` or `frappe.request.call` is said in the desk's console.

## Lot F2 — frappe/public/js

### Gone to the theme (2026-11-24): the cockpit and the sheets of its pieces

The cockpit's bundle (`public/js/lib/neocockpit.global.js`), its sheet (`public/css/cockpit.css`), the pill of a list's filters
(`public/js/lib/cockpit_filter_pill.js`) and the sheets of a form's compact head, of the floating arrows, of the form dialog and
of the search (`scss/desk/compact_header.scss`, `floating_nav_arrows.scss`, `form_dialog.scss`, and what we had added to
`scss/common/awesomeplete.scss` and `scss/desk/frappe_datatable.scss`, upstream's again) have one copy, `neoffice_theme`'s
(`first_assets.py`). This fork loads them at the place they had, right after Frappe's own files: `www/app.py` reads
`app_include_css_first` and `app_include_js_first` (marked there). Nothing to record here any more; a merge that brings one of
these files back has nothing of ours in it.

### Vendored third-party library: added files, no upstream equivalent

`frappe/public/js/lib/dotlottie-player/` — `@dotlottie/player-component@2.7.12`, the web component
that renders the `.lottie` animations our fork added (the 404 illustration in `www/404.html`, the
desk freeze overlay in `public/js/frappe/dom.js`, the processing overlay in `neoffice_theme`).

Until 2026-09-04 the player was not vendored at all: `www/404.html` and `www/app.html` each carried
a `<script type="module">` pointing at the publisher's CDN, which meant a third-party request on
every desk page load and on a public error page, and an install that could not render offline or
behind a restrictive CSP. #205 moved the bytes to our own origin, unchanged.

What is vendored is the publisher's **code-split ESM build, mirrored whole**, so the browser fetches
exactly what it fetched before — ~124 KB eagerly, a renderer only when a player actually plays:

| file | role |
|---|---|
| `dotlottie-player.mjs` | entry point, referenced as `/assets/frappe/js/lib/dotlottie-player/dotlottie-player.mjs?v=2.7.12` |
| `chunk-ODPU3M3Z.mjs`, `chunk-TRZ6EGBZ.mjs`, `chunk-HDDX7F4A.mjs`, `chunk-ZWH2ESXT.mjs` | imported eagerly by the entry |
| `lottie_svg-MJGYILXD-NRTSROOT.mjs`, `lottie_canvas-CDSUBMCL-MZNYH5VV.mjs`, `lottie_html-X3TYKVQI-L6774NQS.mjs`, `lottie_light-KMJEUZFY-TNG7ODX7.mjs`, `lottie_light_canvas-B5UTTNXA-PRI6IBWW.mjs`, `lottie_light_html-SLCECTRT-SYWXEBDN.mjs`, `lottie_worker-Q23FJ6ZR-YP5OKMTN.mjs` | renderers, `import()`ed on demand — one per `renderer` value the component accepts |
| `dotlottie-audio-75C54RUV.mjs`, `dotlottie-state-machine-manager-2E7RUGJG-NTQ25VSR.mjs` | optional features, `import()`ed on demand |

Every file carries a `//// Neoffice` header, so `grep -rn "////"` finds them; the entry's header
holds the full reason and the re-vendor recipe. Two things differ from the published bytes: those
headers, and the trailing `//# sourceMappingURL` comments, dropped because the `.map` files are not
vendored and each would 404. The chunk filenames are content-hashed by the publisher, so only the
entry needs the `?v=` cache-bust — bump it in **both** templates at a re-vendor.

**Added files, no upstream equivalent** in v15.120 or develop: they cannot conflict at the merge,
they can only be lost by someone deleting the directory. If a merge ever drops them, the two
templates 404 on the player and every Lottie animation silently stops rendering.

### Final newline dropped — restored at the v15.123.1 merge

`views/reports/report_view.js` and `views/translation_manager.js` (whose only divergence it was) end
with a newline again; their markers about it are gone.

## Lot F3 — frappe (reste)

Covers `frappe/utils`, `frappe/www`, `frappe/core/doctype`, `frappe/templates`, `frappe/model`,
`frappe/desk`, `frappe/email`, `frappe/printing`, `frappe/integrations/doctype`, `frappe/commands`,
`frappe/gettext`, `frappe/types`, `frappe/public/css`, `frappe/handler.py`, `frappe/translate.py`,
`frappe/build.py`. The 50 source files of the lot carry their markers in place (118 of them); what
follows is what could not.

### DocType JSON — no comment syntax, so recorded here

These are the companions of the `.py` files marked in this lot (and their immediate neighbours in
the same doctype folders). A JSON file cannot carry a `//// Neoffice` line, so the divergence lives
here. **Every "field added" row below is a candidate for conversion to a Custom Field / Property
Setter** rather than a fork edit — that is the point of chantier #138: a Custom Field survives an
upstream merge, an edited shipped JSON does not.

| File | Divergence vs `v15.89.0` | Introduced by | Note |
|---|---|---|---|
| `frappe/core/doctype/user/user.json` | **field added**: `report_settings` (+ `field_order`) | bd41f1e7a5 (2025-02-26 "Update neov2", empty message), 0160892c88 (2025-12-14) | read/written by `save_user_report_settings` & co. at the end of `frappe/desk/reportview.py` (marked). Custom Field candidate. |
| `frappe/core/doctype/system_settings/system_settings.json` | **field added**: `report_settings` (+ `field_order`) | bd41f1e7a5, 0160892c88 | the site-wide default for the same feature (`save_global_report_settings`). Custom Field candidate. |
| `frappe/desk/doctype/workspace_link/workspace_link.json` | **field added**: `url`; `link_type` options `DocType\nPage\nReport` → `+ URL`; `link_to` gains `depends_on: eval:doc.link_type != "URL"` and a narrowed `mandatory_depends_on` | 59696f7bbd (2026-08-27 "feat(workspace): un lien de carte peut etre une URL, comme un raccourci") | Custom Field + Property Setter candidate. |
| `frappe/email/doctype/email_queue_recipient/email_queue_recipient.json` | `status` options `\nNot Sent\nSent` → `+ Error` | 4e23539603 (2024-09-23 "last updates", empty message) | mirrors the `DF.Literal` in `email_queue_recipient.py`, which IS marked. Set by the placeholder blocker in `email_queue.py`. Property Setter candidate. |
| `frappe/printing/doctype/print_format/print_format.json` | `pdf_generator` options `wkhtmltopdf` → `+ chrome` | c64ffb849d, cherry-picked from frappe develop `964dd6c034` | part of the Chrome PDF backport. Absent from upstream v15.120 → **disappears at a v16 merge**; keep our side at a v15 merge. |
| `frappe/printing/doctype/print_settings/print_settings.json` | **field added**: `use_chrome_for_standard_format` (+ `field_order`) | 40b4e486bb, cherry-picked from frappe develop `8649c18125` | same backport, same fate. |
| `frappe/integrations/doctype/s3_backup_settings/s3_backup_settings.json` | **file kept on 16**: upstream 16 removed the doctype (moved to its `offsite_backups` app) | 21.12.2026, port of version-15 into version-16 | `neoffice_theme` and `neoffice_wizard` import `take_backups_s3` / `take_backups_daily`; drop it once they no longer do. |
| `frappe/email/doctype/newsletter/newsletter.json` | **file kept on 16**: upstream 16 removed it | 21.12.2026, port of version-15 into version-16 | The newsletter, whole, as version-15 has it, but its campaign links `UTM Campaign`, the name Frappe 16 gives `Marketing Campaign`: Frappe 16 took it out of the framework (`32a87f53d6`) and `neoffice_theme` (studio, segments, credits, follow-up) is built on it. The rows of a site that comes from Frappe 15 are found again. |
| `frappe/email/doctype/newsletter_attachment/newsletter_attachment.json` | **file kept on 16**: upstream 16 removed it | 21.12.2026, port of version-15 into version-16 | The newsletter, whole, as version-15 has it: Frappe 16 took it out of the framework (`32a87f53d6`) and `neoffice_theme` (studio, segments, credits, follow-up) is built on it. The rows of a site that comes from Frappe 15 are found again. |
| `frappe/email/doctype/newsletter_email_group/newsletter_email_group.json` | **file kept on 16**: upstream 16 removed it | 21.12.2026, port of version-15 into version-16 | The newsletter, whole, as version-15 has it: Frappe 16 took it out of the framework (`32a87f53d6`) and `neoffice_theme` (studio, segments, credits, follow-up) is built on it. The rows of a site that comes from Frappe 15 are found again. |
| `frappe/website/doctype/blog_post/blog_post.json` | **file kept on 16**: upstream 16 removed it | 21.12.2026, port of version-15 into version-16 | The blog, whole, as version-15 has it: Frappe 16 took it out of the framework (`64db88228f`) and the blog of the site editor (`builder/blog_api.py`), of Suite and of the client sites is built on it. |
| `frappe/website/doctype/blog_category/blog_category.json` | **file kept on 16**: upstream 16 removed it | 21.12.2026, port of version-15 into version-16 | The blog, whole, as version-15 has it: Frappe 16 took it out of the framework (`64db88228f`) and the blog of the site editor (`builder/blog_api.py`), of Suite and of the client sites is built on it. |
| `frappe/website/doctype/blog_settings/blog_settings.json` | **file kept on 16**: upstream 16 removed it | 21.12.2026, port of version-15 into version-16 | The blog, whole, as version-15 has it: Frappe 16 took it out of the framework (`64db88228f`) and the blog of the site editor (`builder/blog_api.py`), of Suite and of the client sites is built on it. |
| `frappe/website/doctype/blogger/blogger.json` | **file kept on 16**: upstream 16 removed it | 21.12.2026, port of version-15 into version-16 | The blog, whole, as version-15 has it: Frappe 16 took it out of the framework (`64db88228f`) and the blog of the site editor (`builder/blog_api.py`), of Suite and of the client sites is built on it. |
| `frappe/website/doctype/blog_post/test_records.json` | **file kept on 16**: upstream 16 removed it | 21.12.2026, port of version-15 into version-16 | Test data of the blog, from version-15. |
| `frappe/website/doctype/blog_category/test_records.json` | **file kept on 16**: upstream 16 removed it | 21.12.2026, port of version-15 into version-16 | Test data of the blog, from version-15. |
| `frappe/website/doctype/blogger/test_records.json` | **file kept on 16**: upstream 16 removed it | 21.12.2026, port of version-15 into version-16 | Test data of the blog, from version-15. |
| `frappe/core/doctype/user/user.json` | the link to `Blogger` | 21.12.2026, port of version-15 into version-16 | The link to `Blogger` in the connections of a User, taken out upstream with the blog (`64db88228f`). |
| `frappe/custom/doctype/custom_field/custom_field.json` | `is_system_generated`: `in_list_view` → `1` | 4304bba972 (2026-03-18 "feat(columns): apply child table column config to DocType JSON") | pure display property → Property Setter candidate, not a fork edit. |
| `frappe/desk/doctype/workspace/workspace.json` | `title`, `parent_page`, `sequence_id`: `in_list_view` → `1` | 4304bba972 | idem. |
| `frappe/desk/doctype/todo/todo.json` | **none — reverted to upstream on 2026-09-04** (was: `status` options `Open\nClosed\nCancelled` → `test\nClosed\nCancelled\nOpen`) | 4e23539603 (2024-09-23 "last updates", empty message), reverted for #205 | The accident is undone — the list is upstream's again, `Open` first. The fleet *did* store `test` (one ToDo on Osiris), so the revert ships with `frappe/patches/v15_0/neoffice_todo_status_test_to_open.py`, which carries those rows to `Open`. Nothing left to reconcile at the merge. At the v15.123.1 merge the file itself went back to upstream's bytes (the revert had re-serialised it with four-space indents and a new `modified`). |

### Translation catalogue — a `.po` cannot carry a marker the guard accepts

| File | Divergence vs `v15.89.0` | Introduced by | Note |
|---|---|---|---|
| `frappe/locale/fr.po` | French entries we fixed or added: grid and form strings, the account-enumeration messages of the #353 backport, and `Forgot Password` → « Mot de passe oublié » (the login heading, #365); the words of a job's steps by its nature, each with its context (« Construction site », « Workshop repair », « Maintenance », « Intervention », « Time job ») | fa0221ec33, 84c371c586, 94a6b5b015, 2026-09-12; 3dcacebc7f, 2026-10-08; 2026-10-12 | Never regenerate it with `bench update-po-files` (it rewrites and loses entries). At the v15.123.1 merge the catalogue was merged entry by entry on upstream's text: our msgstr wins wherever we had changed it (1 448 entries) or added the same msgid with another text (53), upstream's everywhere else, and the 161 entries only we have sit at the end of the file. Do the same at the next merge. The catalogue already failed `msgfmt -c` before these edits, on `Use % for any non empty value.` (a `python-format` flag on a string that is not a format): harmless for frappe's own compiler. |
| `frappe/locale/fr.po`, `frappe/locale/de.po`, `frappe/locale/it.po` | The entries of the sign-in by code (27 in French, 32 in German, 33 in Italian, appended at the end of each file; the three before the last three are the written-out link of the mail and the « Copy the link » button of the link's page, the last three the « Open the app » button of the link's page for the mobile app): the mail (`templates/emails/passwordless_code.html`), the link's page (`www/login-link.html`), the two-step `/login` (`www/login.html`, `login.js`) and the engine's refusals (`frappe/passwordless.py`). Filled in place with `scripts/translate/fill_po_in_place.py`, never regenerated. | 2026-11-03 (neoffice-maintenance#2192) | Same rule as above at the next merge: keep our msgstr, upstream's elsewhere. |
| `frappe/locale/fr.po` | `Clear Link` (the tooltip of the cross of a Link field; upstream's msgstr is empty) → « Effacer le lien »; one entry appended at the end for the form dialog (« Record saved. The current document is not saved yet. », `form_dialog.js`). | 2026-11-09 (neoffice-maintenance#1102) | Same rule as above at the next merge: keep our msgstr. |
| `frappe/locale/fr.po` | Four entries appended at the end, each with its context, for strings of our own code: the quotation's last stage `Order` / « Sales document stage » → « Commande » (`form/form_hero.js`; the bare word is a sort order elsewhere), the column menu's `Freeze` / `Unfreeze` / « Column menu of a table » → « Figer » / « Ne plus figer » (`utils/datatable.js`), and the heatmap tooltip's `on {0}` / « Day of a heatmap » → « le {0} » (`ui/chart.js`). | 2026-11-09 (neoffice-maintenance#2421) | Same rule as above at the next merge: keep our msgstr. |
| `frappe/locale/fr.po` | `Change Password` (the User form button) → « Changer le mot de passe » instead of upstream's « Changez le Mot de Passe » (sentence case, infinitive). | 2026-11-11 (neoffice-maintenance#2501) | Same rule as above at the next merge: keep our msgstr. |
| `frappe/locale/fr.po` | Two entries appended at the end for what a screen reader hears while one types in a link field (`public/js/frappe/form/controls/link.js`, its marked wrapper of Awesomplete): `{0} results found` → « {0} résultats trouvés », `{0}, list item {1} of {2}` → « {0}, élément {1} sur {2} de la liste ». `No results found` and `Begin typing for results.` are translated already. | 2026-11-17 (neoffice-maintenance#2782) | Awesomplete's own texts, written in English by the library. |
| `frappe/locale/fr.po` | Three entries appended at the end for the « You have been signed out » window (`public/js/frappe/desk.js`, `handle_session_expired`): `Your session` → « Votre session » (its eyebrow; not the bare `Session`, which an app of the desk translates « Séance »), `You have been signed out` → « Vous avez été déconnecté », and its sentence. `Sign in again` stays empty here: the catalogue already says « Se reconnecter ». | 2026-11-17 (neoffice-maintenance#2776) | Same rule as above at the next merge: keep our msgstr. |
| `frappe/locale/fr.po`, `frappe/locale/de.po`, `frappe/locale/it.po` | Eight entries appended at the end of each file for the messages of our own guards: an address that does not lead to a public server (`utils/public_request.py`, #3809), a print that cites an address that is neither the site nor a public server (`utils/pdf_network_guard.py`, #3827), a file stored on a full disk (`core/doctype/file/storage_full.py`, #3828). Filled in place, never regenerated. | 2026-12-05 (neoffice-maintenance#3809, #3827, #3828) | Same rule as above at the next merge: keep our msgstr. |
| `frappe/locale/fr.po`, `frappe/locale/de.po`, `frappe/locale/it.po` | One entry appended at the end of each file for the page of a rate limit (`rate_limiter.py`, `too_many_requests_page`), and in Italian its title `Too Many Requests` (upstream's msgstr is empty) → « Troppe richieste ». Filled in place, never regenerated. | 2026-12-24 | Same rule as above at the next merge: keep our msgstr. |
| `frappe/locale/fr.po` | Fourteen entries appended at the end for the composer and the activity feed of `ui/` (`ComposerEditor.vue`, `RecipientSelect.vue`, `LogItem.vue`, `VersionItem.vue`…), whose words upstream writes in English outside `__()`. Filled in place, never regenerated. The verbs follow a person's name (`attached` → « a joint », `made {0} over {1}` → « a fait {0} en {1} »). The other words of these screens are in the catalogue already. | 2026-12-26 | Same rule as above at the next merge: keep our msgstr. `frappe/tests/test_the_ui_package_speaks_the_readers_language.py` refuses a word that comes back outside `__()`. |
| `frappe/locale/fr.po` | 233 entries of Frappe 16's own screens that upstream ships without French: the form templates, the Kanban assignees, the sidebar and its layers, the blog, the newsletter, the S3 backup, the storage of files, the trial card (2 filled in place, 231 appended at the end). Filled in place, never regenerated. The words of the agents (`flow/`, `frappe/flow`), Studio and the automations stay in English for now, and so do the words written the same in both languages (left empty: an identity would replace another app's translation). | 2026-12-30 | Same rule as above at the next merge: keep our msgstr, unless upstream has written its own by then. |
| `frappe/locale/fr.po` | 40 entries where `submit` is the act that makes a document final: « valider », « validé », « validation » in place of « soumettre », « soumis », « soumission »; « envoyer » where a visitor sends a web form. | 2027-01-01 | The button says « Valider » and the state « Validé » everywhere in Neoffice; the messages around them said another word. At a merge, keep ours when upstream changes the French of one of them. |
| `frappe/locale/fr.po` | 148 entries appended at the end for the words of `ui/` that upstream ships without French and that the CRM 16.11 shows: the e-mail accounts, the signature, the map, the sort and the columns of a list, the phone. Nine are not in `main.pot`: seven carry an escaped apostrophe or are newer than the template, two are read through a variable (`sortDirections.ts`). Three more (`Search country`, `Select country`, `Pick a color from the screen`) stay out: another app of the desk translates them. Filled in place, never regenerated. | 2027-01-02 | Same rule as above at the next merge: keep our msgstr, unless upstream has written its own by then. |

### Final newline dropped — restored at the v15.123.1 merge

The nine files below had lost their final newline; it was put back at the merge and the markers that
said so are gone. `communication/email.py`, `translate.py` (save for one marked line) and
`templates/print_format/print_format.css` are back to upstream's bytes; `www/login.html` still has
its marked b2b and « Forgot Password » blocks.

| File | Last line | Introduced by |
|---|---|---|
| `frappe/core/doctype/communication/email.py` | `)` | bd41f1e7a5 (2025-02-26 "Update neov2") |
| `frappe/desk/reportview.py` | `frappe.log_error(f"Failed to delete file …")` | bd41f1e7a5 |
| `frappe/integrations/doctype/s3_backup_settings/s3_backup_settings.py` | `print("Error uploading: %s" % (e))` | 68d7f3a760 (2025-07-03 "Update s3_backup_settings.py") |
| `frappe/templates/print_format/print_format.css` | `}` | bd41f1e7a5 |
| `frappe/templates/print_formats/pdf_header_footer.html` | `</html>` | bd41f1e7a5 |
| `frappe/templates/styles/standard.css` | `}` | bd41f1e7a5 |
| `frappe/translate.py` | `load_lang = get_translations_from_apps` | bd41f1e7a5 |
| `frappe/www/404.html` | `{% endblock %}` | bd41f1e7a5 |
| `frappe/www/login.html` | `{% block sidebar %}{% endblock %}` | 5d5ae8cec8 (2025-03-06 "Remove old login page") |


`frappe/templates/print_formats/chrome_pdf_header_footer.html` has no final newline either, but it is
a file we added (byte-identical to frappe develop at `4f365bfbf5`), so it is not a divergence.

### Defects found while marking lot F3 (marked in place, repeated here for the merge)

Status at the v15.123.1 merge: `image.py` and `types/filter.py` are upstream's again, `attach_print()`
was removed (#205), the crossed margins were fixed (2026-09-03), the `/mnt/neoffice` widening was
removed (e6f13ac8dc) and `redis.exceptions.ConnectionError` is no longer imported. Still open:
`utils/user.py` (`view_interface`) and the module-level `import frappe` of `utils/__init__.py`.

| Where | What |
|---|---|
| `frappe/utils/image.py`, `optimize_image()` | 🔴 Upstream added `exif = image.getexif()` (`d0eabcd4f6`, 2024-09-02, backport of #27341). Our merge `0b9b53c7ea` kept upstream's `exif=exif` argument in the `image.save()` call but **lost the assignment**. Every call raises `NameError`, the function's broad `except Exception` swallows it into a "Failed to optimize image" msgprint and returns the ORIGINAL bytes — image optimisation is silently off fleet-wide. Restoring the upstream line is the fix. |
| `frappe/utils/print_utils.py`, `attach_print()` | 🔴 Dead **and** broken: it came with the develop backport, but `frappe/__init__.py` still defines `attach_print` and that is the one every caller uses, so this copy runs from nowhere — and it calls `cint()` / `cstr()`, which this module never imports. |
| `frappe/utils/pdf.py`, `prepare_options()` | 🔴 The two margin defaults are **crossed**: the `if not options.get("margin-right")` branch sets `margin-left`, and the `margin-left` branch sets `margin-right`. Harmless only while both are unset. |
| `frappe/types/filter.py` | 🔴 Our copy is frappe develop's, which needs **Python 3.12+** (PEP 695). Upstream version-15 shipped its own 3.10-compatible backport in v15.103.3 — take upstream's file at the merge. |
| `frappe/utils/user.py`, `load_user()` | 🔴 Selects `view_interface`, which is **not** a field of the shipped User doctype — it must be a Custom Field from a Neoffice app. On any site without it, loading the boot info raises. |
| `frappe/utils/__init__.py` | 🔴 Module-level `import frappe` (upstream deliberately avoids it — circular import) and an unused `from redis.exceptions import ConnectionError` that **shadows the builtin** for this module and for every `from frappe.utils import *` consumer. |
| `frappe/utils/file_manager.py`, `is_safe_path()` | 🔴 A security guard widened with a hard-coded `/mnt/neoffice` prefix, by a commit with no message. |

## Binary files, and the vendored pdf.js viewer

A binary diff has no line a marker could sit on, so `fork_markers.py check` excuses a binary we add
or change only when this manifest names its path, or when a pattern of a `| Binary |` table matches
it (neoffice-maintenance#414). Measured from `v15.89.0`, these are all of them.

The pdf.js viewer is declared whole, as an artifact: the check skips the directory, its text files
included, because none of it is ours to mark.

| Artifact | Why |
|---|---|
| `frappe/public/pdfjs/*` | The pdf.js viewer, vendored whole for the embedded print preview (`e1a3fd4e35`, 2026-06-12): the generic viewer build with its CMaps, standard fonts, wasm decoders, ICC profile and images (185 of its files are binaries). Third-party files with no upstream equivalent: take the next pdf.js release whole, never edit them. |

| Binary | Why |
|---|---|
| `frappe/public/fonts/forum/*` | Forum, the title typeface of the Neoffice design system, self-hosted for the cockpit (`a7b5b73deb`, 2026-06-10). No upstream equivalent. |
| `frappe/public/images/frappe-logo.png` | Upstream's Frappe logo, replaced by the Neoffice one (`c2b7ad6ad8`, 2025-03-16). **Keep ours at the merge.** |
| `frappe/public/images/frappe-framework-logo.png` | Same artwork, same commit. **Keep ours at the merge.** |
| `frappe/public/images/icon-logiciel-erp-gestion-business-app.jpg` | The Neoffice app icon (`82445e57e0`, 2025-06-27). No upstream equivalent. |
| `frappe/public/lottie/loader.lottie` | The Neoffice loader animation, played by the dotlottie player above (`bfd6894b1d`, 2025-03-26; redrawn in `83a0b03f45`, 2026-06-09). No upstream equivalent. |

A wheel, `markitdown-0.0.1-py3-none-any.whl`, sat at the root of the repository from `11b57094e7`
(2025-11-14): committed by accident and referenced by nothing, while benches install markitdown
from PyPI. It was removed rather than declared.

## Auto-marked (fork-markers workflow)

- `babel_extractors.csv` — added the row `**.ts,frappe.gettext.extractors.javascript.extract` — TypeScript files were never extracted into the POT: the CSV mapped `**.py`, `**.js`, `**.html` and `**.vue` but no `**.ts`, so every `__()` call in a `.ts` file was invisible to `bench generate-pot-file` in every app (0955ff3001 "fix(i18n): TypeScript files were never extracted into the POT")
- `frappe/public/js/lib/neocockpit.global.js` — re-vendored bundle v=80 then v=81 (frappe-sidebar-react `cf2878682`, `c763e62af`) — minified build artefact overwritten wholesale by the cockpit release script; any inline marker would land inside a JS template literal spanning these bundled lines and would not survive the next rebuild anyway, see Lot F2 above (e39dac47d1 "feat(cockpit): re-vendor bundle v=80 (frappe-sidebar-react cf2878682)", 78c21bdc50 "feat(cockpit): re-vendor bundle v=81 (frappe-sidebar-react c763e62af)")

## Lot M — the merge of upstream v15.123.1 (2026-10-20): files with no comment syntax

These still differ from upstream after the merge and cannot carry a marker (JSON, a minified
stylesheet, a `.bundle.js` the check does not mark). Every row is an old divergence the merge kept;
none of it was introduced by the merge. "TO REVIEW" rows are candidates to go back to upstream's file.

| File | Divergence vs `v15.123.1` | Introduced by |
|---|---|---|
| `package.json`, `yarn.lock` | `frappe-datatable` comes from our fork `github:bvisible/datatable` instead of the npm release: upstream v1.22.0 (the version this frappe asks for since 15.126.1: resized column widths kept on refresh, tree rows kept grouped when sorted) plus our styling fix `c77eddabd7`, the Link value list fix `bf47fa3` and the sort fix `9202fab` (a query report sorts its rows: the list view is reloaded before a sort only when the table is its own); and, since `-neoffice.6`, a table that rests when nobody scrolls it, with value lists made on first use (`src/scroll-list.js`, neoffice-maintenance#3262); and, since `-neoffice.7`, a cell is drawn as a picture only when its value is the address of a file (a path under `/files/`, `/private/files/` or `/assets/`, or an `http(s)` address, ending like a picture), written with the characters that could leave the attribute percent-encoded (`src/cellmanager.js`, neoffice-maintenance#4129); `yarn.lock` pins the fork's commit (`6a6e1063`, version `1.22.0-neoffice.7`; its `dist/` is what frappe imports and is rebuilt at each change). **The fork's `version` is raised at every change** (`-neoffice.N`) and copied into `yarn.lock`: yarn caches a package by name and version, so a site that had any commit of the fork under one version kept it whatever commit the lock named | our datatable fork; last re-merged with upstream v1.22.0 on 2026-11-13 |
| `package.json`, `yarn.lock` | The realtime server runs `socket.io` 4.8 instead of 4.7: `socket.io` is `^4.8.1`, and the `resolutions` hold `socket.io-parser` at `~4.2.7` and `socket.io-adapter` at `~2.5.8`, so that `engine.io` 6.6.11, `socket.io-parser` 4.2.7 and `ws` 8.21 are installed (resource-exhaustion flaws of the realtime transport, Dependabot alerts of 2026-10-29). Drop the `resolutions` and the bump when upstream's lock is past these versions (neoffice-maintenance#1984). | the commit that adds this row (2026-10-29) |
| `frappe/public/js/frappe/views/kanban/kanban_board.bundle.js` | a branch that turns a new ToDo kanban column into an option of the ToDo status field (`neoffice_custom_fields.events.add_status_options`); marked in place | 4c842a98fc (2023-10-30 "First change v15"), 12249186f3 |
| `frappe/public/css/animate.min.css` | added file: animate.css 4.1.1, vendored as published (MIT) | bd41f1e7a5 (2025-02-26 "Update neov2") |
| `frappe/public/lottie/animation-404.json` | added file: the Lottie animation of our 404 page (`www/404.html`) | bd41f1e7a5 |
| `frappe/core/page/dashboard_view/dashboard_view.json`, `frappe/core/page/permission_manager/permission_manager.json`, `frappe/desk/page/backups/backups.json`, `frappe/desk/page/setup_wizard/setup_wizard.json`, `frappe/printing/page/print/print.json`, `frappe/printing/page/print_format_builder/print_format_builder.json`, `frappe/printing/page/print_format_builder_beta/print_format_builder_beta.json` | Pages re-exported from a developer-mode site: `restrict_to_domain` set to `Core`, trailing spaces dropped, `creation`/`modified` moved. TO REVIEW: the domain restriction is the only functional part | 7446c62c35 (2023-11-15 "updates for v15 / restrict domains", no rationale) |
| `frappe/users/workspace/users/users.json`, `frappe/website/workspace/website/website.json` | Workspaces trimmed (shortcuts and cards removed) and restricted to a domain (`Core`, `Website`), for our own workspace layout | 4e23539603 (2024-09-23 "last updates", no message), 7446c62c35 |

## Merge record — upstream version-16 v16.69.1, 2026-12-30

From `v16.68.0` (16.69.0 and 16.69.1). Baseline from here on: `git diff v16.69.1 version-16`.

- **Absorbed**: the API secret of a user kept as a hash (`check_api_secret`, `set_api_secret`; new secrets have 64 characters);
  the history of a form filtered by the fields its reader may read; the browser that makes PDFs and previews given no network
  of its own; external hosts of a wkhtmltopdf print named in `pdf_allowed_hosts`; a script's `FrappeClient` through the guarded
  session; IPv4 addresses carried by an IPv6 one, and site-local IPv6, refused to an outbound request; how a request signed in,
  in the monitor log; two sign-ins at the same time keeping one authenticator secret; an email's plain text made from its HTML;
  `search_link` no longer cached by the browser; the results of the global search in the order of its settings; an index on
  `tabVersion`; a board shown inside another page; icons mirrored once for right-to-left languages; a setting that turns Flow
  off, website users and guests in a Flow chat; a flow of an automation held to the permissions of its author; `pypdf` 7.4.2.
- **Conflicts kept by hand** (13 files): `auth.py` (upstream's monitor lines, our session clearing and our
  `neoffice_header_user`), `desk/form/load.py` (upstream's filter of the fields, after our filter by row
  `readable_versions`), `utils/global_search.py` (our search; the doctypes that are no entity now follow the order of Global
  Search Settings, as upstream orders them all), `utils/pdf.py` (our guard proxy in place of upstream's dead proxy, so an image, a
  font or a QR code of a public server needs no `pdf_allowed_hosts`), `utils/preview.py` (our DevTools address and retry, with
  upstream's browser context), `utils/safe_exec.py` (our address check, upstream's `SafeFrappeClient`), `email/email_body.py`
  (upstream's `html_to_plain_text`), and upstream's side for `desk/doctype/note/note.py`, `permissions.py`,
  `utils/pdf_generator/browser.py`, `utils/pdf_generator/pdf_merge.py`, `tests/test_safe_exec.py`, `pyproject.toml`.
- **Retired, upstream has it**: the import of one's own records (`permissions.py`) and the session kept when a note is marked
  as seen (`note.py`), with their tests; our filter of `get_versions`; `PublicOnlyFrappeClient` and the `public_only` argument of
  `FrappeClient` (neoffice-maintenance#3809); the guard proxy of the Chrome renders (neoffice-maintenance#3827: it stays for
  wkhtmltopdf); the clone of the pages before they are merged (`pdf_merge.py`) and our pin of `pypdf`; the role we gave in
  `test_nested_permission` (`tests/test_db_query.py`).
- **Still waiting for upstream's 16** (`tests/test_neoffice_corrections_of_version_15_that_16_waits_for.py`): the status in the
  User list with the select right alone (`model/__init__.py`), a bulk print in the language of each document
  (`utils/print_format.py`), the checks of a like (`templates/includes/likes/likes.py`).
- **Changed without a conflict**: `utils/public_request.py` refuses a site-local IPv6 address, which Python calls global (upstream's
  check has it since 16.69, ours did not); `utils/pdf_network_guard.py` lets a host of `pdf_allowed_hosts` through on any port, as
  upstream does; `core/doctype/version/version.py` reads upstream's `STANDARD_VERSIONED_FIELDS` instead of a copy.
- **A test of upstream's adapted**: `automation_engine/tests/test_templates.py` gives the shared task to the author of the flow as
  well. Our rule that a share lifts no `permission_query_conditions` hook in a list (`database/query.py`) hides a task that is only
  shared, and upstream's new test expected it.
- **Catalogue**: 54 entries of `fr.po` for the new strings upstream has not translated yet (53 at the end of the file).
- **Workflows**: `.github` stays ours; upstream's `postgres-tests.yml` and `helper/server_tests.sh` are not taken.
- **Migration**: `v17_0.hash_user_api_secrets` (cannot be undone: a program that read a user's secret back must keep its own copy
  or ask for a new one; a secret that cannot be decrypted is left and told to the System Managers),
  `v17_0.add_version_history_index`, `v17_0.set_flow_agent_chat_access`, `v17_0.rename_flow_session_guest_token`,
  `v17_0.remove_flow_server_tools`.

## Merge record — upstream version-16 v16.68.0, 2026-12-25

From `v16.67.1` (485 commits). Baseline from here on: `git diff v16.68.0 version-16`. What upstream made on both lines is in the
record of v15.132.1, below.

- **Absorbed, 16 only**: a naming rule counts for each resolved prefix in `tabSeries`, seeded from the names already given;
  a user found, mailed and shown by email and no longer by ID; tags in colour with their timeline; the combobox of link
  fields; the Chrome PDF corrections (prints made at the same time, a full log, an outside address); Flow without LiteLLM;
  child rows inserted in bulk; the xlsx preview; a user's contact kept when their address changes.
- **Conflicts kept by hand** (16 files): `auth.py`, `core/doctype/file/test_file.py`, `handler.py`,
  `integrations/doctype/oauth_client/test_oauth_client.py`, `www` and page helpers (both sides), `user.py` (upstream's
  `create_contact`, with our two marked lines), `model/document.py` (upstream's cache marks inside our flush after the
  commit: `_remove_from_document_cache`), `utils/pdf_generator/chrome_pdf_generator.py` (upstream's warning, our remote mode),
  `translate.py`, `geo/country_info.py`, `tests/test_translate.py` (upstream's side), `print_format.json`,
  `print_settings.json` (upstream's default generator for a new site, PlutoPrint: a site and a format that name theirs keep it),
  three workflows we do not run (still deleted).
- **Deviation kept**: an account never creates a Contact (`create_contact` returns when the address has none): a shop's or a
  company's list of contacts holds the people the company entered. Ten tests of upstream start from the contact of an account
  (`test_user.py`, `test_address.py`, `test_event.py`, `test_personal_data_download_request.py`): they lay it with `lay_contact`, and those that wait for one to
  be made say that there is none.
- **Test corrected**: `test_nested_permission` had its role from another test, which takes it back since 16.68: it gives it itself.
- **Catalogues**: 86 entries of `fr.po` for the new strings upstream has not translated yet, and the twelve of the record below
  in `de.po` and `it.po`.
- **Changed without a conflict** — upstream's number card now answers its `permission_query_conditions` as a query term, no
  longer as text. Our `child_join_condition` (`model/db_query.py`) followed text alone and left such a rule out: it renders
  both now, and `test_neoffice_child_join_conditions.py` plays each form.
- **Taken from 15, upstream's 16.68.0 does not have it yet** (each marked where it is, to drop with the release that brings
  it; tests in `tests/test_neoffice_corrections_of_version_15_that_16_waits_for.py`): the import of one's own records
  (`permissions.py`), the status in the User list with the select right alone (`model/__init__.py`), the session kept when a
  note is marked as seen (`note.py`), a bulk print in the language of each document (`utils/print_format.py`), the checks of a
  like (`templates/includes/likes/likes.py`, version-15's own file here). Everything else of v15.132.1 is in v16.68.0.
- **Migration**: `v17_0.convert_user_restrict_ip_to_cidr`, `v17_0.set_owner_of_contacts_linked_to_users`,
  `v16_0.seed_naming_rule_series`, `v17_0.add_reference_index_to_integration_request`. The conversion of `Restrict IP` that
  `version-15` runs under `v16_0` is the same function: only the `v17_0` one is listed here.

## Merge record — upstream version-15 v15.132.1, 2026-12-25

From `v15.130.1` (171 commits: 15.131.0 to 15.132.1). Baseline from here on: `git diff v15.132.1 version-15`.

- **Absorbed**: the visitor's address read from the right of `X-Forwarded-For`, through local and private proxies only
  (`get_client_ip`); `Restrict IP` as IPv4 and IPv6 networks; uploads limited to 300 a minute for each account; the HTTP method
  of a function called through a search, a tree or the mapper; the sessions of a disabled account refused and all cleared;
  the import file and the Google Sheets address checked before they are read; secrets masked in nested tracebacks; the
  escaping of a number card's condition and of a CSV header; `site_config.json` written atomically; the document's language
  in a bulk print; a PDF kept when an outside resource does not load; the helpers between a user's ID and their email.
- **Conflicts kept by hand** (10 files): `__init__.py`, `desk/reportview.py`, `tests/test_reportview.py` (both sides),
  `installer.py` (our atomic write of the site configuration, which also keeps the file's owner and mode), `translate.py`
  (upstream's restored print language, then our own functions), `auth.py`, `newsletter.py`, `geo/country_info.py`,
  `tests/test_translate.py` (upstream's side: ours were the same corrections, made first), the test below.
- **Retired, upstream has it**: our own reading of `X-Forwarded-For` in `auth.py` and its test
  `tests/test_neoffice_request_ip_is_the_proxys_entry.py`: upstream's `get_client_ip` has its own tests, and also refuses the
  header of a peer that is no proxy.
- **Changed without a conflict** — `utils/pdf.py`: upstream now lets wkhtmltopdf bypass every proxy towards the site's own
  hosts (`bypass-proxy-for`), any port included, which undoes our guard (neoffice-maintenance#3827). The option is taken out
  again, as on 16: the guard answers for the site at its own address and port, and for its other domains
  (`pdf_network_guard.other_domains`). A frame at a refused address is left out of the print, which is made: upstream's
  `handle_error` no longer stops on it.
- **Catalogues**: the 13 `locale/*.po` merged entry by entry (French: 1 343 of ours kept over upstream, 210 only ours, one kept
  that upstream removed). Twelve entries appended at the end of `fr.po`, `de.po` and `it.po` for the messages a client reads
  that upstream has not translated yet (`Restrict IP`, user permissions, a file one may not open).
- **Migration**: `frappe.patches.v16_0.convert_user_restrict_ip_to_cidr` rewrites the partial IPv4 addresses of `Restrict IP`
  as networks (`10.0.0` becomes `10.0.0.0/24`) and tells the System Managers of what it cannot read. No dependency changes.

## Merge record — upstream version-15 v15.130.1, 2026-12-11

From `v15.127.1` (274 commits: 15.128.0 to 15.130.1). Baseline from here on: `git diff v15.130.1 version-15`.

- **Absorbed**: the permission and escaping fixes of the series (the rights of a method, a submit, a cancel and a rename read
  on the stored document; every column of a field checked against its field-level rights; the saved record checked before
  a file's attachment changes; a private workspace page kept to its owner; Markdown fields sanitised in a print and on
  submit; formulas escaped in a Prepared Report CSV; report-view `_comments` removed from the fields), the mail chain (threading headers from the replied Communication, sender names that are never an address, `Auto-Submitted`, a UTF-8
  charset local to each part instead of the global registry), the deferred rewrite of `owner` / `modified_by` after a user
  rename (`rewrite_owner_fields`, a job of the long queue), `moment` 2.31. Python 3.11 is the floor (`requires-python`,
  `datetime.UTC`): osiris and the hub run 3.12.3.
- **Conflicts kept by hand** (8 files): `file.py` (our `before_save` and upstream's `validate_attachment_change`, both),
  `user.py` (upstream's pending-rename guard before our exact-address check), `desktop.py` (our role gate, then upstream's
  private-page check), `email_queue.py` (upstream's `set_thread_headers`, our `raise_send_error`), `email_body.py` (our
  `MESSAGE_ID_DOMAIN`, upstream's `get_utf8_charset`), `webhook.py` (our public-request imports, upstream's wider `safe_exec`
  import), `document.py` (our Shopping Cart reload, upstream's message that names the document), `test_reportview.py`.
- **Adapted, no conflict**: `tests/test_db_query.py` — upstream's new cleanup of the Blog Post permlevel tests (`remove_blog_post_patches`)
  runs as the test user and our strict `only_for` refuses it; it runs as Administrator here (marked, drop at v16).
- **Catalogues**: the 13 `locale/*.po` merged entry by entry with `scripts/translate/po_merge3.py` (French: 5 003 upstream
  entries, 1 344 of ours kept over upstream, 208 only ours; German keeps 41 entries of ours, the other eleven one each).
- **Not listed — `frappe.patches.v15_0.disable_default_website_signups`**: it ticks *Disable signups* on every site that never
  changed the field, and every instance of the fleet reads it unticked on purpose (a shop takes its customers' sign-ups
  with it unticked, `webshop.auth.api.signups_disabled()`); osiris reads 0 with no Version of the field. Listed, it would
  close every shop's registration at the next update. The module is deleted as well (upstream's `check_patch_files` wants every
  patch file listed, so an unlisted one turns `test_verify_patch_txt` red); the two contracts below keep file and entry out.
  Open decision: close sign-up on the instances that sell nothing online.
- **Migration**: one patch is new upstream and is neither listed nor kept (above); the rest is code and the catalogues.

## Backport of `frappe.storage` (2026-12-11): added for Suite v0.1.0, inert without its key

Suite v0.1.0 (`frappe/suite`, tag of 2026-12-02) imports `frappe.storage`, which exists only in Frappe `develop` (17.0.0-dev,
alpha): without the package every request of a site that loads the app fails. The package is copied here from `develop`
(`83da1db0d4f1`, 2026-12-11), additive and inert: with `storage_v2` off and no `File Blob` row nothing changes for a site.

- **Added files** (marked in the first lines): `frappe/storage/` (13 modules, `SPEC.md`, `tests/`), `frappe/core/doctype/file_blob/`.
  Two lines of our own in the copy, both marked: `frappe.storage.in_use()`, and its test at the top of `sweep_cache` and
  `collect_garbage` (upstream runs both on every site).
- **Marked changes of existing files**: `frappe/app.py` (the `/private/files/` and `/files/` blob routes, behind the
  `storage_v2` site key; upstream does not gate them), `frappe/hooks.py` (the two scheduler tasks), `frappe/utils/response.py`
  (`x_accel_response()` extracted, the blob branch of `download_private_file`), `frappe/core/doctype/file/file.py`
  (`_without_unreadable_attachments`).
- **Not ported**: the split of `File` into two controllers (`file_v1.py`, `file_v2.py`) and the `v17_0` patches. A `File` row keeps
  its version-15 behaviour; the hidden `blob` link of a row is set by the Suite Drive build, never by `File` itself.
- **Records that cannot carry a marker**: `frappe/core/doctype/file/file.json` (the hidden link field `blob` to `File Blob`, after
  `content_hash`; the only field of `File` that `develop` has and version-15 lacks) and `frappe/core/doctype/file_blob/file_blob.json`
  (verbatim from `develop`).
- **Removal**: when the fleet runs Frappe 17, which ships `frappe.storage` itself. The first merge of Frappe 17 meets
  these files twice (our copy, theirs): take theirs, keep the contracts below out of the way, and check that the `File Blob`
  records of a site still load.
- **Tests** (`frappe/storage/tests/`, `frappe/core/doctype/file_blob/test_file_blob.py`): the upstream files that apply, plus
  `test_neoffice_inert_without_flag.py`, which proves the guards (the scheduler tasks return at once; a private file downloads as in
  version-15; a signed blob URL is served only with the key on; deleting a `File` row linked to a blob keeps the blob and its
  bytes) and goes red when a guard is removed. What upstream has that version-15 cannot run, listed so that a green run is read
  for what it covers: dropped `test_file_integration.py` and `test_v1_compat.py` (the `File` v1/v2 controllers) and the class
  `TestFileManagerSaveFile` of `test_blob.py` (2 tests: the v2 branch of `save_file`); skipped 3 tests of `test_relocate.py` (the
  `v17_0` S3 key patch), 3 of `test_gc_backfill.py` (SQLite log database, `get_files_index`), 4 of `test_serve_upload.py` (the PDF
  renderer's interceptor). Two helpers adapted: `attach_blob` writes the `File` row as a relocation leaves it, and the Access Log
  helpers fall back to the main database (version-15 has no log database).
- **Risk left**: Suite code may expect behaviours of the `File` v2 controller. The v0.1.0 Drive layer reads and writes `File Blob`
  through `Drive Node.blob`; `File` rows appear only in its migration patches (note 495).

## Contracts

What an upstream merge must keep (`scripts/fork_contracts.py` of `bvisible/neoffice-ci`).

| Contract | Rule | Pattern | Why |
| --- | --- | --- | --- |
| `frappe/model/delete_doc.py` | present | `name = as_record_name\(doctype, name\)` | neoffice-maintenance#4302 (2026-12-25): a deletion touches one record, the one its right is asked on |
| `frappe/model/document.py` | present | `sanitized_value = sanitize_stored_json\(value\)` | neoffice-maintenance#4307 (2026-12-25), Frappe 16 only: since 16.68 the value of a field is read as HTML whatever it holds, so a JSON kept in a Data, Small Text, Text or Long Text field with a quoted attribute in it came back unreadable. Its strings are sanitized one by one and its angle brackets escaped, the form upstream gives a workspace's content. Remove when upstream's `_sanitize_content` does the same |
| `frappe/app.py` | present | `response = frappe\.rate_limiter\.respond\(\) or frappe\.rate_limiter\.too_many_requests_page\(\)` | 2026-12-24: `respond()` alone answers None to a method past its own `@rate_limit`, and the browser read « Internal Server Error ». Upstream answers a page since develop edf814e4e1, which does not say when to come back: at the merge that brings it, keep ours as long as theirs does not |
| `frappe/app.py` | present | `response = answer_exception\(e, request\)` | 2026-12-25: a request whose database connection dies is logged (its path, the whole chain of exceptions) and answered on a new connection. Upstream calls `handle_exception(e)`, which reads the dead connection, raises in its turn and leaves a bare « Internal Server Error » without a trace |
| `frappe/desk/form/load.py` | present | `readable_permlevels\(doc\.meta\)` | neoffice-maintenance#2296 (audit Q15): the history of a form shows a reader only the fields they may read. Upstream's own filter of `get_versions` since 16.69, which took the place of ours (`readable_version_fields`, still used by the Version form and the lists of Version) |
| `frappe/desk/form/load.py` | present | `narrow = getattr\(doc, "readable_versions", None\)` | neoffice-maintenance#3205: a document filters its own history by ROW for its reader (`readable_versions(versions)` of its controller; the booking settings show an account bound to one company the history of its own line only). Upstream has no equivalent: keep it at every merge |
| `frappe/model/db_query.py` | present | `args\.tables \+= child_join \+ self\.child_join_condition\(child\)` | neoffice-maintenance#3221: a child table joined into its parent's list (report view columns of a child table) follows the child's own `permission_query_conditions` hook, in the join's ON clause of the executed query only (never in the user part that `validate_generated_query` checks: a hook's subquery was refused as an illegal query); a booking's health answers stay out of a desk account's report view. Upstream joins child tables on the parent alone: keep it at every merge |
| `frappe/database/query.py` | present | `df\.permlevel not in levels` | 2026-12-25, Frappe 16 only: a field of a level the reader does not hold is refused in a function, a filter, the order or the group of the rows of a child table, as on Frappe 15. Upstream's develop checks it with the parent's whole permissions (frappe/frappe#46659), which also refuses every field to whoever may only select the parent: at the merge that brings it, play `test_neoffice_lines_follow_the_levels_of_their_document` on theirs, then drop ours and this row |
| `frappe/core/doctype/data_export/exporter.py` | present | `if \(permitted := self\.permitted_child_rows\(c, doc\.name\)\) is not None:` | neoffice-maintenance#3221: the child rows of a Data Export follow the child doctype's own `permission_query_conditions` hook (a booking's health answers left through the export to an account that may not read them). Upstream reads them by a raw query: keep it at every merge |
| `frappe/core/doctype/version/version.py` | present | `self\.data = readable_version_json\(self\.data, self\.ref_doctype\)` | #2296: the Version form and every read of a Version as a document keep only the fields the reader may read of the recorded document |
| `frappe/core/doctype/version/version.py` | present | `data = json\.loads\(readable_version_json\(self\.data, self\.ref_doctype\)` | #2296: the diffs of the Version form are drawn from the readable fields only |
| `frappe/model/db_query.py` | present | `select_version_data_readably\(self\)` | #2296: a list of Version selects its data as a plain column next to the recorded doctype, never inside an expression |
| `frappe/model/db_query.py` | present | `result = filter_version_rows\(self, result\)` | #2296: a list of Version gives each row's data with only the fields its reader may read |
| `frappe/desk/doctype/number_card/number_card.py` | absent | `nc\.module\.isnull\(\) . nc\.module == ""` | neoffice-maintenance#2863: without brackets the list of number cards gave every card without a module to every desk user, whose form then refused them; keep the brackets until upstream's own (frappe#39388, develop) arrives with v16 |
| `frappe/core/doctype/user/user.js` | present | `frm\.roles_editor && !frm\.is_new\(\)` | neoffice-maintenance#3087: the role editor is built for a saved account and stays on the form; upstream's validate copied its checks into a new account too, which got the roles of the account opened before it, unseen |
| `frappe/public/js/frappe/socketio_client.js` | present | `me\.restore_subscriptions\(\);` | neoffice-maintenance#3104: a re-connection of the realtime socket joins again every room the tab still follows, as upstream does (upstream develop 1940c3e301 and 6b25ca0fa4, backported with their tests and c3a77201a0); the call sits in our « connect » handler because the socket.connect() of #889 fires no « reconnect ». At the merge of a frappe that carries upstream's own listener, keep one of the two calls, never both, and never neither |
| `frappe/public/js/frappe/socketio_client.js` | absent | `this\.socket\.io\.on\("reconnect"` | neoffice-maintenance#3104: upstream develop restores the rooms on the manager's « reconnect » (6b25ca0fa4); we call restore_subscriptions() from our « connect » handler instead, which also covers the socket.connect() of #889. Both at once join every room twice: a merge that brings upstream's listener back keeps one of the two calls |
| `frappe/permissions.py` | present | `if _withheld_for\(doctype_meta\.name, user\):` | neoffice-maintenance#3421: the one test of `get_role_permissions` that gives no right on a document the request holds back from the account (`frappe.flags.what_was_given`, set by NORA's own readings only); upstream's own function has no such test, so a merge that rewrites the function drops it without a conflict and NORA answers again about documents an account was not given |
| `frappe/permissions.py` | present | `controller_permission = ask_the_rule_of\(` | neoffice-maintenance#3421: a permission hook runs through `ask_the_rule_of`, so that what a request holds back is what the person asks for, not what the rule of a document they were given checks (a letter names its supplier). Upstream calls the hook itself: put the call back at a merge, there and in every other place that runs a `permission_query_conditions` or `has_permission` hook |
| `frappe/model/db_query.py` | absent | `frappe\.call\(frappe\.get_attr\(method\), self\.user` | neoffice-maintenance#3421: the same for the hooks of a list, of a joined child table and of a linked document |
| `frappe/database/query.py` | absent | `frappe\.call\(frappe\.get_attr\(method\), self\.user` | neoffice-maintenance#3421: the same for the query engine of Frappe 16 |
| `frappe/patches.txt` | absent | `^frappe\.patches\.v15_0\.disable_default_website_signups\s*$` | 2026-12-11 (v15.130 merge): the upstream patch closes sign-up on every site that never changed the field; our shops take their customers' sign-ups with it unticked (webshop `signups_disabled()`). Keep it unlisted until sign-up is decided per instance. |
| `frappe/patches/v15_0/disable_default_website_signups.py` | absent | `^def execute\(\)` | 2026-12-11 (v15.130 merge): same decision, the file itself: kept out so that `test_verify_patch_txt` stays green with the entry unlisted. Restore file and entry together. |
| `frappe/desk/desktop.py` | present | `if not workspace\.is_permitted\(\):` | The role table of a workspace is checked before the page is built (the twelve Construction workspaces were openable by URL, 2026-08-27); upstream's `has_permission` only looks at private pages, so both stay. |
| `frappe/core/doctype/user/user.py` | present | `self\.validate_email_type\(new_name, exact=True\)` | neoffice-maintenance#2860: a renamed user is named by an address alone; upstream's own `validate_email_type(new_name)` only finds an address in the string. |
| `frappe/core/doctype/user/user.py` | present | `if key and should_run_2fa\(user\):` | 2026-12-25: the link of a forgotten password opens no session for a person who has a second factor; upstream has it in Frappe 16 (eba8e9f38a) and never carried it to 15. The order of `LoginManager.login` (the code before the expired password) goes with it: `test_neoffice_reset_link_and_two_factor.py` |
| `frappe/email/__init__.py` | present | `_neoffice_send_after_commit\(q` | neoffice-maintenance#2488, #2654: a mail leaves right after the caller's commit and its send error stays in the queue; upstream leaves a mail nobody asked to send at once to the queue flush. On 15 the same decision is the `raise_send_error` of `EmailQueue.process`, which 16 has no use for |
| `frappe/email/__init__.py` | present | `frappe\.get_hooks\("mail_sender_name"\)` | 2026-12-31: the name a recipient reads is asked of the theme (hook `mail_sender_name`): the company of the document, the name the caller gave, or the person who wrote the mail with their company. Without it a mail carries the technical name of the sending account, or the name of whoever is signed in |
| `frappe/storage/__init__.py` | present | `def in_use\(\) -> bool:` | 2026-12-11 (frappe.storage backport for Suite v0.1.0): a site that never used the package does nothing in its two scheduler tasks; upstream runs them everywhere |
| `frappe/app.py` | present | `elif request\.path\.startswith\("/files/"\) and frappe\.conf\.storage_v2:` | 2026-12-11: the blob routes are ours only with `storage_v2` on; with it off `/private/files/` is version-15's `download_private_file` |
| `frappe/hooks.py` | present | `"frappe\.storage\.gc\.collect_garbage",` | 2026-12-11: the garbage collection of unreferenced blobs, once a day; Suite's Drive leans on it |
| `frappe/config.py` | present | `site_cache\(ttl=60, maxsize=16\)\(_site_config_as_stamped\)` | 2026-12-24: the cached configuration of a site is keyed by the stamp of its two files, so a maintenance put or lifted by the bench command counts for every web process at once; upstream caches the reader itself and each process learns it up to 60 s later |
| `frappe/config.py` | present | `_forget_controllers_of_a_rewritten_site\(stamp\)` | 2026-12-24: a process that served a site while it was closed asks its controllers again once its configuration is written (maintenance lifted); upstream keeps them until the bench restarts |
| `frappe/model/document.py` | present | `isinstance\(getattr\(class_, df\.fieldname, None\), _ComputedTable\)` | 2026-12-24: the computed tables of a controller are wrapped field by field, for each site of the process; upstream marks the class once, and a site still on the previous schema left /desk at 500 for all the others |
| `frappe/utils/response.py` | present | `def x_accel_response\(path: str, filename: str, mime_type: str, as_attachment: bool\)` | 2026-12-11: `frappe.storage.serve` imports it |
| `frappe/core/doctype/file/file.py` | present | `def _without_unreadable_attachments\(` | 2026-12-11: `frappe.storage.serve.has_file_permission` imports it |
| `frappe/core/doctype/file/file.json` | present | `"fieldname": "blob"` | 2026-12-11: the link of a `File` to its `File Blob`, read by the serve routes |
| `frappe/core/doctype/file_blob/file_blob.json` | present | `"name": "File Blob"` | 2026-12-11: the record of a stored object; Suite's Drive refers to it |
| `frappe/permissions.py` | present | `def _doctypes_with_read\(user\):` | 2026-12-14: the doctypes a reader may read are read once per request (Number Card and Dashboard Chart ask once per card and chart, 15 readings of every DocPerm on an entry page of the desk); upstream reads them at each call, so a merge that rewrites `get_doctypes_with_read` brings the slowness back without a word |
