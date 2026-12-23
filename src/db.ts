import { MongoClient } from "mongodb";

const client = new MongoClient("mongodb://localhost:27018");
const events = client
  .db("kafka_demo")
  .collection<{ _id: string; processedAt: Date }>("processed_events");

export async function isProcessed(group: string, orderId: string) {
  const found = await events.findOne({ _id: `${group}:${orderId}` });
  return found !== null;
}

export async function markProcessed(group: string, orderId: string) {
  await events.updateOne(
    { _id: `${group}:${orderId}` },
    { $setOnInsert: { processedAt: new Date() } },
    { upsert: true },
  );
}