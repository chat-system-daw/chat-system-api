const router = require("express").Router();
const Message = require("../models/Message");

/* GET CHAT HISTORY */
router.get("/:u1/:u2", async (req, res) => {

  const { u1, u2 } = req.params;

  const messages = await Message.find({
    $or: [
      { from: u1, to: u2 },
      { from: u2, to: u1 }
    ]
  }).sort({ createdAt: 1 });

  res.json(messages);

});

module.exports = router;