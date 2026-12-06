
const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/plain"
  });

  res.end("Welcome to NetSocket");
});

const wss = new WebSocket.Server({
  server,
  maxPayload: 16384
});

wss.on("connection", (ws) => {
  console.log("New connection!");

  // Welcome message
  ws.send("Welcome to NetSocket");

  // Receive and echo messages
  ws.on("message", (message, isBinary) => {
    console.log("Received:", message.toString());

    if (ws.readyState === WebSocket.OPEN) {
      ws.send(message, { binary: isBinary });
    }

    console.log("Echo sent!");
  });

  ws.on("close", () => {
    console.log("Client disconnected");
  });

  ws.on("error", (error) => {
    console.error("WebSocket error:", error.message);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("NetSocket server running on port " + PORT);
});
