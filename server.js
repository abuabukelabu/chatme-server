
const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");
const { randomUUID } = require("crypto");

const PORT = process.env.PORT || 3000;
const clients = new Map();
const pending = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "application/json" });
  res.end(JSON.stringify({
    app: "ChatMe Server",
    status: "online"
  }));
});

const wss = new WebSocketServer({ server });

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, "http://localhost");
  const userId = url.searchParams.get("userId");

  if (!userId) {
    ws.close(1008, "userId diperlukan");
    return;
  }

  const old = clients.get(userId);
  if (old && old !== ws) old.close();

  clients.set(userId, ws);

  send(ws, {
    type: "CONNECTED",
    userId,
    message: "Berhasil terhubung ke ChatMe"
  });

  const queued = pending.get(userId) || [];
  queued.forEach(message => send(ws, message));
  pending.delete(userId);

  ws.on("message", raw => {
    try {
      const data = JSON.parse(raw.toString());

      if (data.type === "PING") {
        send(ws, { type: "PONG" });
        return;
      }

      if (data.type === "MESSAGE") {
        if (!data.to || !data.text) return;

        const message = {
          type: "MESSAGE",
          id: randomUUID(),
          from: userId,
          to: data.to,
          text: data.text,
          timestamp: Date.now()
        };

        const recipient = clients.get(data.to);

        if (recipient && recipient.readyState === WebSocket.OPEN) {
          send(recipient, message);
          send(ws, {
            type: "MESSAGE_ACK",
            id: message.id,
            status: "delivered"
          });
        } else {
          const queue = pending.get(data.to) || [];
          queue.push(message);
          pending.set(data.to, queue);

          send(ws, {
            type: "MESSAGE_ACK",
            id: message.id,
            status: "queued"
          });
        }
      }
    } catch (error) {
      send(ws, {
        type: "ERROR",
        message: "Format pesan tidak valid"
      });
    }
  });

  ws.on("close", () => {
    if (clients.get(userId) === ws) {
      clients.delete(userId);
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("ChatMe berjalan pada port " + PORT);
});
