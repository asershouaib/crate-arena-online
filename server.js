const http = require("http");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const parties = new Map();
const clients = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Crate Arena multiplayer server is running.");
});

const wss = new WebSocketServer({ server });

function makeCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code = "";
  for (let i = 0; i < 6; i++) {
    code += chars[crypto.randomInt(chars.length)];
  }
  return code;
}

function send(ws, payload) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(payload));
  }
}

function partySummary(p) {
  return {
    id: p.id,
    name: p.hostName,
    diff: p.diff,
    count: p.guest ? 2 : 1,
    started: p.started
  };
}

function listParties() {
  return [...parties.values()].map(partySummary);
}

function broadcastList() {
  const payload = { t: "list", parties: listParties() };
  for (const ws of wss.clients) {
    send(ws, payload);
  }
}

function cleanupClient(ws) {
  const meta = clients.get(ws);
  if (!meta) return;
  clients.delete(ws);

  const party = parties.get(meta.partyId);
  if (!party) return;

  if (party.host === ws) {
    if (party.guest) {
      send(party.guest, { t: "peer_left", closed: !party.started });
      const gMeta = clients.get(party.guest);
      if (gMeta) gMeta.partyId = null;
    }
    parties.delete(party.id);
    broadcastList();
  } else if (party.guest === ws) {
    party.guest = null;
    party.started = false;
    send(party.host, { t: "peer_left", closed: false });
    broadcastList();
  }
}

function relayToPeer(ws, rawText) {
  const meta = clients.get(ws);
  if (!meta || !meta.partyId) return;
  const party = parties.get(meta.partyId);
  if (!party) return;
  const peer = party.host === ws ? party.guest : party.host;
  if (peer && peer.readyState === 1) {
    peer.send(rawText);
  }
}

wss.on("connection", (ws) => {
  clients.set(ws, { partyId: null });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!msg || typeof msg.t !== "string") return;

    const meta = clients.get(ws) || { partyId: null };

    if (msg.t === "list") {
      send(ws, { t: "list", parties: listParties() });
      return;
    }

    if (msg.t === "create") {
      cleanupClient(ws);
      let code = makeCode();
      while (parties.has(code)) code = makeCode();

      const hostName = String(msg.name || "Player").trim().slice(0, 14) || "Player";
      const diff = ["easy", "medium", "hard"].includes(msg.diff) ? msg.diff : "medium";
      const party = {
        id: code,
        code,
        hostName,
        diff,
        host: ws,
        guest: null,
        started: false
      };
      parties.set(code, party);
      clients.set(ws, { partyId: code });
      send(ws, { t: "created", code });
      broadcastList();
      return;
    }

    if (msg.t === "join") {
      cleanupClient(ws);
      const id = String(msg.id || "").trim().toUpperCase();
      const code = String(msg.code || "").trim().toUpperCase();
      const party = parties.get(id);

      if (!party) {
        send(ws, { t: "error", msg: "Party no longer exists." });
        send(ws, { t: "list", parties: listParties() });
        return;
      }
      if (party.code !== code) {
        send(ws, { t: "error", msg: "Wrong party code." });
        return;
      }
      if (party.guest) {
        send(ws, { t: "error", msg: "Party is already full (2/2)." });
        return;
      }

      const guestName = String(msg.name || "Player 2").trim().slice(0, 14) || "Player 2";
      party.guest = ws;
      clients.set(ws, { partyId: party.id });
      send(ws, { t: "joined", host: party.hostName, diff: party.diff });
      send(party.host, { t: "peer_joined", name: guestName });
      broadcastList();
      return;
    }

    if (msg.t === "start") {
      const party = meta.partyId ? parties.get(meta.partyId) : null;
      if (!party || party.host !== ws) return;
      if (!party.guest) {
        send(ws, { t: "error", msg: "Wait for a second player to join first." });
        return;
      }
      party.started = true;
      send(party.host, { t: "start", diff: party.diff });
      send(party.guest, { t: "start", diff: party.diff });
      broadcastList();
      return;
    }

    if (msg.t === "leave") {
      cleanupClient(ws);
      send(ws, { t: "list", parties: listParties() });
      return;
    }

    relayToPeer(ws, raw.toString());
  });

  ws.on("close", () => cleanupClient(ws));
  ws.on("error", () => cleanupClient(ws));
});

server.listen(PORT, () => {
  console.log(`Crate Arena server listening on port ${PORT}`);
});
