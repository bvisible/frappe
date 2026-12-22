const { Server } = require("socket.io");
const http = require("node:http");

const fs = require("fs");
const path = require("path");
const { get_conf, get_redis_subscriber } = require("../node_utils");
const conf = get_conf();

const server = http.createServer();

let io = new Server(server, {
	cors: {
		// Should be fine since we are ensuring whether hostname and origin are same before adding setting listeners for s socket
		origin: true,
		credentials: true,
	},
	cleanupEmptyChildNamespaces: true,
});

// Multitenancy implementation.
// allow arbitrary sitename as namespaces
// namespaces get validated during authentication.
const realtime = io.of(/^\/.*$/);

// //// Neoffice — `cleanupEmptyChildNamespaces` (above) closes a namespace once no CONNECTED socket is left in it, and
// //// forgets the sockets our `authenticate` middleware is still asking the site about. When another connection was refused
// //// or the last page left at that moment, the person being signed in was connected to a namespace the server no longer
// //// publishes to: the page said « connected » and received nothing until it was loaded again. And when that page closed,
// //// the cleanup took away, by its name, the namespace of everybody else. Here a namespace is closed when no socket is
// //// left in it, connected or being signed in, and only once. Remove when socket.io counts the pending sockets itself
// //// (4.8.4 does not); test: frappe/tests/js/realtime_namespaces.test.js.
io.on("new_namespace", (namespace) => {
	const remove_and_close = namespace._remove;
	const remove = Object.getPrototypeOf(namespace)._remove;
	if (!remove || !namespace._preConnectSockets) {
		console.warn(
			"realtime: socket.io has changed, its own cleanup of empty namespaces is used"
		);
		return;
	}
	let closed = false;
	namespace._remove = (socket) => {
		remove.call(namespace, socket);
		// after the current turn: a socket that is just arriving is counted by then
		setImmediate(() => {
			if (closed || namespace.sockets.size || namespace._preConnectSockets.size) return;
			closed = true;
			remove_and_close.call(namespace, socket);
		});
	};
});

// load and register middlewares
const authenticate = require("./middlewares/authenticate");
realtime.use(authenticate);
// =======================

function on_connection(socket) {
	socket.installed_apps.forEach((app) => {
		let app_handler = get_app_handlers(app);
		try {
			app_handler && app_handler(socket);
		} catch (err) {
			console.warn(`failed to setup event handlers from ${app}`);
			console.warn(err);
		}
	});

	// ESBUild "open in editor" on error
	socket.on("open_in_editor", async (data) => {
		await subscriber.connect();
		subscriber.publish("open_in_editor", JSON.stringify(data));
	});
}

const _app_handlers = {};
function get_app_handlers(app) {
	if (app in _app_handlers) {
		return _app_handlers[app];
	}

	let file = `../../${app}/realtime/handlers.js`;
	let abs_path = path.resolve(__dirname, file);
	let handler = null;
	if (fs.existsSync(abs_path)) {
		try {
			handler = require(file);
			if (handler?.__esModule) handler = handler.default;
		} catch (err) {
			console.warn(`failed to load event handlers from ${abs_path}`);
			console.warn(err);
		}
	}
	_app_handlers[app] = handler;
	return handler;
}

realtime.on("connection", on_connection);
// =======================

// Consume events sent from python via redis pub-sub channel.
const subscriber = get_redis_subscriber();
subscriber.on("error", (err) => console.warn("realtime: redis error", err.message));

(async () => {
	await subscriber.connect();
	subscriber.subscribe("events", (message) => {
		message = JSON.parse(message);
		let namespace = "/" + message.namespace;
		if (message.room) {
			io.of(namespace).to(message.room).emit(message.event, message.message);
		} else {
			// publish to ALL sites only used for things like build event.
			realtime.emit(message.event, message.message);
		}
	});
})();
// =======================

let uds = conf.socketio_uds;
let port = conf.socketio_port;
server.listen(uds || port, () => {
	if (uds) {
		console.log(`Realtime service listening on UDS: ${uds}`);
	} else {
		console.log(`Realtime service listening on: ws://0.0.0.0:${port}`);
	}
});
