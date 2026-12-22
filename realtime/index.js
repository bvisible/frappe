const { Server } = require("socket.io");
const http = require("node:http");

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

// load and register handlers
const frappe_handlers = require("./handlers/frappe_handlers");
function on_connection(socket) {
	frappe_handlers(realtime, socket);

	// ESBUild "open in editor" on error
	socket.on("open_in_editor", async (data) => {
		await subscriber.connect();
		subscriber.publish("open_in_editor", JSON.stringify(data));
	});
}

realtime.on("connection", on_connection);
// =======================

// Consume events sent from python via redis pub-sub channel.
const subscriber = get_redis_subscriber();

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
