// Minimal WebSocket signaling relay. Deploy behind HTTPS/WSS (e.g. reverse proxy).
// Room codes are short-lived pairing secrets; add authentication/rate limits for production.
const WebSocket = require("ws");
const wss = new WebSocket.Server({ port: process.env.PORT || 8080 });
const rooms = new Map();

function send(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}
wss.on("connection", ws => {
  ws.on("message", raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (msg.type === "join") {
      const room = String(msg.room || "");
      if (!/^[0-9]{6}$/.test(room)) return send(ws, {type:"error", message:"Invalid pairing code"});
      ws.room = room; ws.role = msg.role;
      if (!rooms.has(room)) rooms.set(room, new Set());
      const members = rooms.get(room);
      if (members.size >= 2) return send(ws, {type:"error", message:"Room is full"});
      members.add(ws);
      for (const peer of members) if (peer !== ws) send(peer, {type:"peer-joined"});
      send(ws, {type:"joined", room});
      return;
    }
    if (!ws.room) return;
    const members = rooms.get(ws.room) || new Set();
    for (const peer of members) if (peer !== ws) send(peer, msg);
  });
  ws.on("close", () => {
    if (!ws.room) return;
    const members = rooms.get(ws.room);
    if (members) {
      members.delete(ws);
      for (const peer of members) send(peer, {type:"peer-left"});
      if (!members.size) rooms.delete(ws.room);
    }
  });
});
console.log("VecnA signaling server listening on", process.env.PORT || 8080);
