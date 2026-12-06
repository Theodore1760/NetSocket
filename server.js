

const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/plain"
  });
  res.end("NetSocket WebSocket Server Online");
});

const wss = new WebSocket.Server({
  server,
  maxPayload: 1024 * 1024
});

wss.on("connection", (ws, request) => {
  console.log("Client connected:", request.socket.remoteAddress);

  ws.send("Welcome to NetSocket");

  ws.on("message", (data, isBinary) => {
    console.log(
      "Received:",
      isBinary ? "[Binary message]" : data.toString()
    );

    if (ws.readyState === WebSocket.OPEN) {
      ws.send(data, { binary: isBinary });
    }
  });

  ws.on("close", () => {
    console.log("Client disconnected");
  });

  ws.on("error", error => {
    console.error("WebSocket error:", error.message);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`NetSocket running on port ${PORT}`);
});
