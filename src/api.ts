import express from "express";
import { randomUUID } from "node:crypto";
import { kafka, TOPIC } from "./kafka";

const app = express();
app.use(express.json());

const producer = kafka.producer();

app.post("/orders", async (req, res) => {
  const order = {
    orderId: randomUUID(),
    userId: req.body.userId,
    amount: req.body.amount,
  };

  try {
    await producer.send({
      topic: TOPIC,
      messages: [{ key: String(order.userId), value: JSON.stringify(order) }],
    });
    res.status(202).json(order);
  } catch (err) {
    console.error(err);
    res.status(503).json({ message: "Could not publish order" });
  }
});

async function start() {
  await producer.connect();
  app.listen(3000, () => console.log("API on :3000"));
}

start().catch(console.error);