const { Kafka } = require("kafkajs");
const Message = require("../models/Message");

const kafka = new Kafka({
  clientId: "messenger-app",
  brokers: ["localhost:9092"]
});

const consumer = kafka.consumer({
  groupId: "chat-group"
});

async function startConsumer(io, onlineUsers) {

  await consumer.connect();
  console.log("✅ Kafka Consumer Connected");

  await consumer.subscribe({
    topic: "chat-messages",
    fromBeginning: false
  });

  await consumer.run({
    eachMessage: async ({ message }) => {

      const msg = JSON.parse(message.value.toString());

      // 💾 SAVE TO MONGODB
      const saved = await Message.create({
        from: msg.from,
        to: msg.to,
        message: msg.message,
        delivered: false,
        seen: false,
        createdAt: new Date()
      });

      console.log("💾 Saved:", saved._id);

      // 📡 REALTIME PUSH VIA SOCKET
      const sockets = await io.fetchSockets();

for (const socket of sockets) {

  if (socket.user?.username === msg.to) {

    io.to(socket.id).emit(
      "receiveMessage",
      msg
    );

  }

}
    }
  });

}

module.exports = startConsumer;