const Redis = require("ioredis");

const pub = new Redis(6379);
const sub = new Redis(6379);

pub.on("connect", () => {
  console.log("✅ Redis Publisher Connected");
});

sub.on("connect", () => {
  console.log("✅ Redis Subscriber Connected");
});

module.exports = { pub, sub };