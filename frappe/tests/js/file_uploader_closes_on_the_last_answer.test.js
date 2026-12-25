// //// Neoffice — added file (no upstream equivalent)
// neoffice-maintenance#3593: the upload window closes once every file is attached, whatever the order of the answers. The
// next file leaves when the one before is SENT, not answered: a small last file can be answered first, and upstream, which
// asks that the last file of the list be the one answered now, then left the window open on files all attached.
//
// upload_file() is cut out of FileUploader.vue and runs here with a stand-in for XMLHttpRequest whose answers the test
// gives in the order it wants. This file lives outside public/ so that it is never served. .github/workflows/tests.yml
// plays it at every push; from the app's folder: node --test frappe/tests/js/file_uploader_closes_on_the_last_answer.test.js
// (FILE_UPLOADER=<file> plays it on another version of the component).

const { test: play } = require("node:test");
const assert = require("node:assert");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const FILE =
	process.env.FILE_UPLOADER ||
	path.join(__dirname, "..", "..", "public", "js", "frappe", "file_uploader", "FileUploader.vue");

// Frappe 16 sends the next file once the one before is answered (upload_file is async there): this order cannot happen.
const WAITS = /async function upload_file\(/.test(fs.readFileSync(FILE, "utf8"));
const test = (name, fn) => play(name, { skip: WAITS && "Frappe 16 waits for each answer" }, fn);

function functionText(source, name) {
	const start = source.indexOf(`function ${name}(`);
	assert.ok(start > -1, `${name} is not in the component any more`);
	const end = source.indexOf("\n}\n", start);
	return source.slice(start, end + 2);
}

// The window with these files chosen; `sent` holds the requests in the order they left.
function uploader(...names) {
	const sent = [];
	class XMLHttpRequest {
		static DONE = 4;
		constructor() {
			this.listeners = {};
			this.upload = { addEventListener: (event, fn) => (this.listeners[event] = fn) };
			sent.push(this);
		}
		addEventListener() {}
		open() {}
		setRequestHeader() {}
		send() {
			this.listeners.load(); // gone: the next file leaves, no answer yet
		}
		answer(status = 200) {
			Object.assign(this, { readyState: 4, status, statusText: "", responseText: '{"message": {"doctype": "File"}}' });
			this.onreadystatechange();
		}
	}
	const context = vm.createContext({
		XMLHttpRequest,
		FormData: class {
			append() {}
		},
		frappe: { csrf_token: "", request: { cleanup() {} } },
		__: (text) => text,
		props: {},
		files: { value: names.map((name) => ({ name, request_succeeded: false })) },
		close_dialog: { value: false },
		currently_uploading: { value: -1 },
		shown_refusals: new Set(),
		parse_error_response: () => ({ server_messages: [], actions: [] }),
	});
	vm.runInContext(functionText(fs.readFileSync(FILE, "utf8"), "upload_file"), context);
	return {
		sent,
		closed: () => context.close_dialog.value,
		upload: () => Promise.all(context.files.value.map((file, i) => context.upload_file(file, i))),
		upload_one: (file) => context.upload_file(file),
	};
}

test("answered in the order they left, the window closes on the last one", async () => {
	const w = uploader("one.pdf", "two.pdf");
	await w.upload();
	w.sent[0].answer();
	assert.strictEqual(w.closed(), false);
	w.sent[1].answer();
	assert.strictEqual(w.closed(), true);
});

test("the last file answered first, the window closes once the other one is attached too", async () => {
	const w = uploader("one.pdf", "two.pdf", "three.txt");
	await w.upload();
	w.sent[2].answer();
	w.sent[0].answer();
	assert.strictEqual(w.closed(), false, "a file is still on its way");
	w.sent[1].answer();
	assert.strictEqual(w.closed(), true);
});

test("a file refused keeps the window open, whatever the order", async () => {
	const w = uploader("one.pdf", "two.pdf");
	await w.upload();
	w.sent[1].answer();
	w.sent[0].answer(413);
	assert.strictEqual(w.closed(), false);
});

test("a file sent outside the list says nothing of the window: its caller closes it", async () => {
	const w = uploader();
	await w.upload_one({ file_url: "https://example.com/a.pdf" });
	w.sent[0].answer();
	assert.strictEqual(w.closed(), false);
});
