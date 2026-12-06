
const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "application/json"
  });

  res.end(JSON.stringify({
    name: "NetSocket",
    status: "online",
    mode: "echo"
  }));
});

const wss = new WebSocket.Server({
  server,
  path: "/"
});

wss.on("connection", (socket) => {
  console.log("Client connected");

  // Send welcome message
  socket.send("Welcome to NetSocket!");

  // Echo messages back
  socket.on("message", (message, isBinary) => {
    if (socket.readyState === WebSocket.OPEN) {
      socket.send(message, { binary: isBinary });
    }
  });

  socket.on("close", () => {
    console.log("Client disconnected");
  });

  socket.on("error", (error) => {
    console.error("WebSocket error:", error);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("NetSocket running on port " + PORT);
});

server.on("error", (error) => {
  console.error("Server error:", error);
});
