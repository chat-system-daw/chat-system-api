const express = require("express");
const mongoose = require("mongoose");
const cors = require("cors");
const http = require("http");
const path = require("path");
const jwt = require("jsonwebtoken");

const { Server } = require("socket.io");

const socketHandler = require("./socketHandler");
const startConsumer = require("./kafka/consumer");
const { connectProducer } = require("./kafka/producer");

const User = require("./models/User");
const Message = require("./models/Message");
const bcrypt = require("bcryptjs");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" }
});

const setupAdapter = require("./socketAdapter");

const JWT_SECRET = "chat_secret_key_123";
const frontendPath = path.resolve(__dirname, "../frontend");

console.log("FRONTEND PATH =", frontendPath);

/* =========================
   GLOBAL ERROR HANDLING (IMPORTANT)
========================= */
process.on("uncaughtException", (err) => {
  console.log("❌ Uncaught Exception:", err.message);
});

process.on("unhandledRejection", (err) => {
  console.log("❌ Unhandled Rejection:", err);
});

/* =========================
   MIDDLEWARE
========================= */
app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

/* =========================
   FRONTEND
========================= */
app.use("/static", express.static(frontendPath));

app.get("/", (req, res) =>
  res.sendFile(path.join(frontendPath, "index.html"))
);

app.get("/login", (req, res) =>
  res.sendFile(path.join(frontendPath, "login.html"))
);

app.get("/register", (req, res) =>
  res.sendFile(path.join(frontendPath, "register.html"))
);

/* =========================
   DATABASE
========================= */
mongoose
  .connect("mongodb://127.0.0.1:27017/chat-system")
  .then(() => console.log("✅ MongoDB Connected"))
  .catch(err => console.log("❌ MongoDB Error:", err.message));

/* =========================
   AUTH API
========================= */
app.post("/register", async (req, res) => {
  const { username, password } = req.body;

  const exists = await User.findOne({ username });
  if (exists) return res.json({ error: "User exists" });

  const hashed = await bcrypt.hash(password, 10);
  await User.create({ username, password: hashed });

  res.json({ success: true });
});

app.post("/login", async (req, res) => {
  const username = req.body.username?.trim();
  const password = req.body.password;

  const user = await User.findOne({ username });

  if (!user) return res.status(404).json({ error: "User not found" });

  const match = await bcrypt.compare(password, user.password);
  if (!match) return res.status(401).json({ error: "Wrong password" });

  const token = jwt.sign({ username }, JWT_SECRET);

  res.json({ token, username });
});

/* =========================
   AUTH MIDDLEWARE
========================= */
function authGuard(req, res, next) {
  const token = req.headers.authorization;

  if (!token) return res.status(401).json({ error: "No token" });

  try {
    req.user = jwt.verify(token.replace("Bearer ", ""), JWT_SECRET);
    next();
  } catch {
    return res.status(401).json({ error: "Invalid token" });
  }
}

/* =========================
   MESSAGE API
========================= */
app.get("/messages/:u1/:u2", authGuard, async (req, res) => {
  const user = req.user.username;
  const { u1, u2 } = req.params;

  if (user !== u1 && user !== u2) {
    return res.status(403).json({ error: "Forbidden" });
  }

  const messages = await Message.find({
    $or: [
      { from: u1, to: u2 },
      { from: u2, to: u1 }
    ]
  }).sort({ createdAt: 1 });

  res.json(messages);
});

/* =========================
   SOCKET HANDLER (REDIS + SOCKET)
========================= */
const onlineUsers = socketHandler(io);

/* IMPORTANT: Redis adapter AFTER socket init */
setupAdapter(io);

/* =========================
   KAFKA START (SAFE MODE)
========================= */
(async () => {
  try {
    await connectProducer();
    await startConsumer(io, onlineUsers);
    console.log("✅ Kafka Ready");
  } catch (err) {
    console.log("⚠️ Kafka disabled:", err.message);
  }
})();

/* =========================
   START SERVER (PM2 SAFE)
========================= */
const PORT = process.env.PORT || 5000;

server.listen(PORT, () => {
  console.log("🚀 Server running on " + PORT);
});