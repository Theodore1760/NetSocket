
const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/plain"
  });

  res.end("NetSocket Echo Server Online");
});

const wss = new WebSocket.Server({
  server,
  path: "/"
});

wss.on("connection", (socket) => {
  console.log("Client connected");

  // Welcome message
  socket.send("Welcome to NetSocket!");

  // Echo every received message
  socket.on("message", (data, isBinary) => {
    socket.send(data, { binary: isBinary });
  });

  socket.on("close", () => {
    console.log("Client disconnected");
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("NetSocket is running on port " + PORT);
});
