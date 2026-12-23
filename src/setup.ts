import { kafka, TOPIC, DLQ_TOPIC } from "./kafka";

async function main() {
  const admin = kafka.admin();
  await admin.connect();
  await admin.createTopics({
    topics: [
      { topic: TOPIC, numPartitions: 3 },
      { topic: DLQ_TOPIC, numPartitions: 1 },
    ],
  });
  await admin.disconnect();
}

main().catch(console.error);