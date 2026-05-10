const Redis = require("ioredis");
const redis = new Redis();

const RETRY_KEY = "message_retry_queue";

async function pushRetry(msg) {
  await redis.lpush(RETRY_KEY, JSON.stringify(msg));
}

async function processRetry(sendMessageFn) {
  const msg = await redis.rpop(RETRY_KEY);

  if (!msg) return;

  const data = JSON.parse(msg);

  try {
    await sendMessageFn("chat-messages", data);
  } catch (err) {
    await pushRetry(data);
  }
}

module.exports = { pushRetry, processRetry };