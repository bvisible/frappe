//// Neoffice — added file (no upstream equivalent). frappe-ui names the buttons of its editor in English ("Bold",
//// "Blockquote") and shows that name as the tooltip of the button, whatever the language of the reader. No import here, so
//// that the server test runs it as the browser does. To remove the day frappe-ui gives its names to the host's __().

/**
 * The items of a toolbar, named in the reader's words. A toolbar is built when its module loads, before the catalogue is in:
 * a name is therefore translated when it is read, not here.
 *
 * @param {import("frappe-ui/editor").MenuItem[]} items
 * @param {(word: string) => string} __ the translate function of the host
 * @returns {import("frappe-ui/editor").MenuItem[]}
 */
export function readersToolbar(items, __) {
	return items.map((item) => {
		if (!("label" in item)) return item; // a separator
		const named = {
			...item,
			get label() {
				return __(item.label);
			},
		};
		if (item.getLabel) named.getLabel = (editor) => __(item.getLabel(editor));
		if (item.items) named.items = readersToolbar(item.items, __);
		return named;
	});
}
