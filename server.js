
const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;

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

  // Welcome message
  socket.send("Welcome to NetSocket!");

  // Echo received messages
  socket.on("message", (message, isBinary) => {

    if (isBinary) {
      socket.send(message, { binary: true });
    } else {
      socket.send(message.toString("utf8"));
    }

  });

  console.log("NetSocket client connected");

  socket.on("close", () => {
    console.log("Client disconnected");
  });

});

server.listen(PORT, "0.0.0.0", () => {
  console.log("NetSocket running on port " + PORT);
});
