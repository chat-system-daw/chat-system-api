const mongoose = require("mongoose");

const MessageSchema = new mongoose.Schema({

  from: String,
  to: String,
  message: String,

  delivered: {
    type: Boolean,
    default: false
  },

  seen: {
    type: Boolean,
    default: false
  },

  deliveredAt: Date,
  seenAt: Date,

  createdAt: {
    type: Date,
    default: Date.now
  }

});

module.exports =
  mongoose.model("Message", MessageSchema, "messages");