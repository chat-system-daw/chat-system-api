const { processRetry } = require("./messageRetry");
const { sendMessage } = require("../kafka/producer");

setInterval(async () => {
  await processRetry(sendMessage);
}, 3000);