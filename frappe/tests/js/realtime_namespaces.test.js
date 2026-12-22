// //// Neoffice — added file (no upstream equivalent)
// The realtime server cleans up a namespace that nobody uses (`cleanupEmptyChildNamespaces`). socket.io counts the
// connected sockets only: a namespace in which somebody is still being signed in (our middleware asks the site who the
// person is) was closed as soon as another connection was refused, or the last connected page left. That person was
// then connected to a namespace the server no longer publishes to: the page said « connected » and received nothing
// until it was loaded again.
//
// The real realtime/index.js runs here, with a stand-in for redis and a small web server that plays the site.
// From the app's folder, which must be named « frappe » as in a bench (the server of Frappe 16 looks for each app's
// handlers by its folder's name): node --test frappe/tests/js/realtime_namespaces.test.js
// (REALTIME_DIR=<folder> plays it on another version of the server). frappe/tests/test_realtime_namespaces.py runs it in CI.

const test = require("node:test");
const assert = require("node:assert");
const http = require("node:http");
const path = require("node:path");

const REALTIME = process.env.REALTIME_DIR || path.join(__dirname, "..", "..", "..", "realtime");
const from_server = (name) => require.resolve(name, { paths: [REALTIME] });

const SITE = "zz.example";
const SIGN_IN_MS = 400;
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// The site: it takes SIGN_IN_MS to say who a person is when the sid starts with « slow ».
const site = http.createServer(async (req, res) => {
	const sid = /sid=([\w-]+)/.exec(req.headers.cookie || "")?.[1] || "";
	if (sid.startsWith("slow")) await wait(SIGN_IN_MS);
	res.setHeader("Content-Type", "application/json");
	res.end(
		JSON.stringify({
			message: { user: sid, user_type: "System User", installed_apps: ["frappe"] },
		})
	);
});

const conf = { webserver_host: "127.0.0.1" };
let publish;
const redis = {
	isOpen: true,
	on() {},
	connect: async () => {},
	get: async () => "secret",
	subscribe: (channel, fn) => (publish = (message) => fn(JSON.stringify(message))),
};

let io;
const clients = [];

async function free_port() {
	const probe = http.createServer();
	await new Promise((resolve) => probe.listen(0, "127.0.0.1", resolve));
	const { port } = probe.address();
	await new Promise((resolve) => probe.close(resolve));
	return port;
}

function stand_in(file, exports) {
	require.cache[file] = { id: file, filename: file, loaded: true, exports };
}

test.before(async () => {
	await new Promise((resolve) => site.listen(0, "127.0.0.1", resolve));
	conf.webserver_port = site.address().port;
	conf.socketio_port = await free_port();

	const node_utils = path.join(REALTIME, "..", "node_utils.js");
	stand_in(node_utils, { get_conf: () => conf, get_redis_subscriber: () => redis });

	const socketio = require(from_server("socket.io"));
	class Server extends socketio.Server {
		constructor(...args) {
			super(...args);
			io = this;
		}
	}
	stand_in(from_server("socket.io"), { ...socketio, Server });

	require(path.join(REALTIME, "index.js"));
	while (!publish) await wait(5);
	await wait(50);
});

test.after(() => {
	clients.forEach((client) => client.close());
	io.close();
	site.close();
	site.closeAllConnections();
});

function open_page(sid, namespace = SITE) {
	const { io: connect } = require(from_server("socket.io-client"));
	const headers = {
		Origin: `http://127.0.0.1:${conf.socketio_port}`,
		"X-Frappe-Site-Name": SITE,
	};
	if (sid) headers.Cookie = `sid=${sid}`;
	const page = connect(`http://127.0.0.1:${conf.socketio_port}/${namespace}`, {
		extraHeaders: headers,
		transports: ["websocket"],
		reconnection: false,
		forceNew: true,
	});
	clients.push(page);
	page.received = [];
	page.onAny((event) => page.received.push(event));
	page.outcome = new Promise((resolve) => {
		page.on("connect", () => resolve("connected"));
		page.on("connect_error", (error) => resolve(error.message));
	});
	return page;
}

async function hears(page, sid) {
	publish({ event: "hello", message: {}, room: `user:${sid}`, namespace: SITE });
	await wait(150);
	return page.received.includes("hello");
}

async function everybody_leaves() {
	clients.splice(0).forEach((client) => client.close());
	await wait(100);
}

test("a person being signed in while another connection is refused hears the server", async () => {
	const person = open_page("slow-refusal");
	await wait(SIGN_IN_MS / 4);
	const refused = open_page(null);
	assert.match(await refused.outcome, /Missing cookie/);
	assert.equal(await person.outcome, "connected");
	assert.ok(await hears(person, "slow-refusal"), "connected, but the message never came");
	await everybody_leaves();
});

test("a person being signed in while the last connected page closes hears the server", async () => {
	const first = open_page("first");
	assert.equal(await first.outcome, "connected");
	const second = open_page("slow-second");
	await wait(SIGN_IN_MS / 4);
	first.close();
	assert.equal(await second.outcome, "connected");
	assert.ok(await hears(second, "slow-second"), "connected, but the message never came");
	await everybody_leaves();
});

test("the pages that are open keep hearing the server when others are refused and leave", async () => {
	const person = open_page("slow-stays");
	await wait(SIGN_IN_MS / 4);
	await open_page(null).outcome;
	await person.outcome;
	const later = open_page("later");
	assert.equal(await later.outcome, "connected");
	person.close();
	await wait(100);
	assert.ok(await hears(later, "later"), "the page of another person went silent");
	await everybody_leaves();
});

test("a namespace nobody uses is still cleaned up", async () => {
	assert.match(await open_page("first", "not-a-site").outcome, /Invalid namespace/);
	const person = open_page("slow-alone");
	assert.equal(await person.outcome, "connected");
	assert.ok(io._nsps.has(`/${SITE}`));
	await everybody_leaves();
	assert.deepEqual([...io._nsps.keys()], ["/"]);
});
