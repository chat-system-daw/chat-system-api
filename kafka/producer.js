const {
  Kafka,
  Partitioners
} = require("kafkajs");

const kafka = new Kafka({
  clientId: "messenger-app",
  brokers: ["localhost:9092"]
});

const producer = kafka.producer({
  createPartitioner:
    Partitioners.LegacyPartitioner
});

async function connectProducer() {
  await producer.connect();
  console.log("✅ Kafka Producer Connected");
}

async function sendMessage(topic, msg) {
  return await producer.send({
    topic,
    messages: [
      {
        value: JSON.stringify(msg)
      }
    ]
  });
}

module.exports = {
  connectProducer,
  sendMessage
};