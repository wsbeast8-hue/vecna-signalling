
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;
const wss = new WebSocket.Server({ port: PORT });

const rooms = new Map();

function send(ws, data) {
    if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(data));
    }
}

function removeClient(ws) {
    if (!ws.room) return;

    const members = rooms.get(ws.room);

    if (!members) return;

    members.delete(ws);

    for (const peer of members) {
        send(peer, { type: "peer-left" });
    }

    if (members.size === 0) {
        rooms.delete(ws.room);
    }

    console.log("Client disconnected:", ws.room);
    ws.room = null;
}

wss.on("connection", (ws) => {

    console.log("New WebSocket connection");

    ws.on("message", (raw) => {

        let msg;

        try {
            msg = JSON.parse(raw.toString());
        } catch {
            send(ws, {
                type: "error",
                message: "Invalid JSON"
            });
            return;
        }

        // JOIN ROOM
        if (msg.type === "join") {

            if (ws.room) {
                send(ws, {
                    type: "error",
                    message: "Already joined a room"
                });
                return;
            }

            const room = String(msg.room || "");
            const role = String(msg.role || "");

            if (!/^[0-9]{6}$/.test(room)) {
                send(ws, {
                    type: "error",
                    message: "Invalid pairing code"
                });
                return;
            }

            if (!["host", "controller"].includes(role)) {
                send(ws, {
                    type: "error",
                    message: "Invalid device role"
                });
                return;
            }

            if (!rooms.has(room)) {
                rooms.set(room, new Map());
            }

            const members = rooms.get(room);

            if (members.size >= 2) {
                send(ws, {
                    type: "error",
                    message: "Room is full"
                });
                return;
            }

            if ([...members.values()].some(
                member => member.role === role
            )) {
                send(ws, {
                    type: "error",
                    message: "This role is already connected"
                });
                return;
            }

            ws.room = room;
            ws.role = role;

            members.set(ws, { role });

            console.log(
                "JOIN:",
                room,
                role,
                "Members:",
                members.size
            );

            send(ws, {
                type: "joined",
                role: role,
                room: room,
                members: members.size
            });

            if (members.size === 2) {

                const peers = [...members.keys()];

                peers.forEach(peer => {
                    send(peer, {
                        type: "peer-joined"
                    });
                });

                console.log("ROOM READY:", room);
            }

            return;
        }

        // FORWARD WEBRTC SIGNALING
        if (!ws.room) {
            send(ws, {
                type: "error",
                message: "Join a room first"
            });
            return;
        }

        const members = rooms.get(ws.room);

        if (!members) return;

        for (const peer of members.keys()) {
            if (peer !== ws) {
                send(peer, msg);
            }
        }
    });

    ws.on("close", () => removeClient(ws));

    ws.on("error", (error) => {
        console.error("Socket error:", error.message);
        removeClient(ws);
    });
});

console.log("VecnA signaling server running on port", PORT);
