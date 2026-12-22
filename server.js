const WebSocket = require("ws");
const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });
const rooms = new Map();

function send(ws, payload) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(payload));
}

wss.on("connection", (ws, req) => {
  console.log("New WebSocket connection:", req.headers["x-forwarded-for"] || "unknown");

  ws.on("message", raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); }
    catch { return send(ws, { type: "error", message: "Invalid JSON" }); }

    if (msg.type === "join") {
      const room = String(msg.room || "");
      const role = String(msg.role || "");
      if (!/^\d{6}$/.test(room)) return send(ws, { type: "error", message: "Invalid pairing code" });
      if (!["host", "controller"].includes(role)) return send(ws, { type: "error", message: "Invalid role" });
      if (ws.room) return send(ws, { type: "error", message: "Already joined a room" });

      let members = rooms.get(room);
      if (!members) { members = new Map(); rooms.set(room, members); }
      if (members.size >= 2) return send(ws, { type: "error", message: "Room is full" });
      if ([...members.values()].some(peer => peer.role === role)) {
        return send(ws, { type: "error", message: `A ${role} is already in this room` });
      }

      ws.room = room;
      ws.role = role;
      members.set(ws, { role });
      console.log(`JOIN: ${room} ${role} Members: ${members.size}`);
      send(ws, { type: "joined", room, role, members: members.size });

      if (members.size === 2) {
        console.log(`ROOM READY: ${room}`);
        for (const peer of members.keys()) send(peer, { type: "peer-joined" });
      }
      return;
    }

    if (!ws.room) return send(ws, { type: "error", message: "Join a room first" });
    const members = rooms.get(ws.room);
    if (!members) return;
    for (const peer of members.keys()) if (peer !== ws) send(peer, msg);
  });

  ws.on("close", () => {
    if (!ws.room) return;
    const members = rooms.get(ws.room);
    if (!members) return;
    members.delete(ws);
    console.log(`LEAVE: ${ws.room} ${ws.role} Members: ${members.size}`);
    for (const peer of members.keys()) send(peer, { type: "peer-left" });
    if (members.size === 0) rooms.delete(ws.room);
  });

  ws.on("error", err => console.error("WebSocket error:", err.message));
});

wss.on("listening", () => console.log("VecnA signaling server listening on", PORT));
