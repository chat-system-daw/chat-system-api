const jwt = require("jsonwebtoken");
const { pub, sub, redis } = require("./redis");
const { sendMessage } = require("./kafka/producer");
const Message = require("./models/Message");
const { pushRetry } = require("./queue/messageRetry");

const JWT_SECRET = "chat_secret_key_123";
const ONLINE_KEY = "online_users";

/* =========================
   REDIS HELPERS
========================= */
async function userOnline(username) {
  await redis.sadd(ONLINE_KEY, username);
}

async function userOffline(username) {
  await redis.srem(ONLINE_KEY, username);
}

async function getOnlineUsers() {
  return await redis.smembers(ONLINE_KEY);
}

function socketHandler(io) {

  /* =========================
     REDIS SUB (FIXED)
  ========================= */
  sub.subscribe("chat");

  sub.on("message", async (channel, message) => {
    if (channel !== "chat") return;

    const msg = JSON.parse(message);

    const sockets = await io.fetchSockets();

    for (const socket of sockets) {
      if (socket.user?.username === msg.to) {
        io.to(socket.id).emit("receiveMessage", msg);
      }
    }
  });

  /* =========================
     SOCKET AUTH
  ========================= */
  io.use((socket, next) => {
    const token = socket.handshake.auth?.token;

    if (!token) return next(new Error("No token"));

    try {
      socket.user = jwt.verify(token, JWT_SECRET);
      next();
    } catch {
      next(new Error("Invalid token"));
    }
  });

  /* =========================
     CONNECTION
  ========================= */
  io.on("connection", (socket) => {

    const username = socket.user.username;
     console.log("🟢 Connected:", username);

    socket.on("typing:start", async ({ to }) => {

  const sockets = await io.fetchSockets();

  for (const s of sockets) {
    if (s.user?.username === to) {
      io.to(s.id).emit("typing:show", {
        from: username
      });
    }
  }

});

socket.on("typing:stop", async ({ to }) => {

  const sockets = await io.fetchSockets();

  for (const s of sockets) {
    if (s.user?.username === to) {
      io.to(s.id).emit("typing:hide", {
        from: username
      });
    }
  }

});





    /* WRAP async properly */
    (async () => {
      await userOnline(username);
      await emitUsers(io);
    })();

    /* =========================
       OFFLINE SYNC
    ========================= */
    (async () => {

      const missed = await Message.find({
        to: username,
        delivered: false
        
      });

      await Message.updateMany(
  { to: username, delivered: false },
  { $set: { delivered: true } }
);

      for (const msg of missed) {
        socket.emit("receiveMessage", msg);

        msg.delivered = true;
        msg.deliveredAt = new Date();

        await msg.save();
      }

    })();

    /* =========================
       SEND MESSAGE
    ========================= */
    socket.on("message:send", async (data) => {

     const msg = {
  from: username,
  to: data.to,
  message: data.message,
  createdAt: new Date(),
  delivered: false,
  seen: false,
  tempId: Date.now().toString()
};

try {
  await sendMessage("chat-messages", msg);
} catch (err) {
  await pushRetry(msg);
}
});


    /* =========================
       MESSAGE SEEN
    ========================= */
    socket.on("message:seen", async ({ from }) => {

      await Message.updateMany(
        { from, to: username, seen: false },
        {
          $set: {
            seen: true,
            seenAt: new Date()
          }
        }
      );

      io.emit("message:seen:update");
    });

   socket.on("message:read", async ({ messageId }) => {

  await Message.updateOne(
    { _id: messageId },
    {
      $set: {
        seen: true,
        seenAt: new Date()
      }
    }
  );

  io.emit("message:seen:update", { messageId });

});

    /* =========================
       RECONNECT SYNC
    ========================= */
    socket.on("reconnect-sync", async () => {

      const missed = await Message.find({
        to: username,
        seen: false
      });

      socket.emit("sync-messages", missed);
    });

    /* =========================
       DISCONNECT
    ========================= */
    socket.on("disconnect", async () => {

      console.log("🔴 Offline:", username);

      await userOffline(username);
      await emitUsers(io);
    });

  });

  /* =========================
     USERS EMITTER (FIXED)
  ========================= */
  async function emitUsers(io) {
    const users = await getOnlineUsers();
    io.emit("users", users);
  }

}

module.exports = socketHandler;