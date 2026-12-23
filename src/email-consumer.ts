import { kafka, TOPIC, DLQ_TOPIC } from "./kafka";
import { isProcessed, markProcessed } from "./db";

const consumer = kafka.consumer({
  kafkaJS: { groupId: "email-service", fromBeginning: true },
});
const dlq = kafka.producer();

// async function sendEmail(order: { orderId: string; userId: string }) {
//   console.log(`Email sent for order ${order.orderId}`);
// }

async function sendEmail(order: { orderId: string; userId: string }) {
  if (order.userId === "fail") {
    throw new Error("Email provider down");
  }
  console.log(`Email sent for order ${order.orderId}`);
}

async function start() {
  await dlq.connect();
  await consumer.connect();
  await consumer.subscribe({ topics: [TOPIC] });

  await consumer.run({
    eachMessage: async ({ message }) => {
    const raw = message.value?.toString() ?? "";
    const order = JSON.parse(raw);

    if (await isProcessed("email-service", order.orderId)) {
        console.log(`Duplicate skipped: ${order.orderId}`);
        return;
    }

    for (let attempt = 1; attempt <= 3; attempt++) {
        try {
        await sendEmail(order);
        await markProcessed("email-service", order.orderId);
        return;
        } catch (err) {
        console.error(`Attempt ${attempt} failed:`, (err as Error).message);
        if (attempt < 3) {
            await new Promise((r) => setTimeout(r, attempt * 1000));
        }
        }
    }

    await dlq.send({
        topic: DLQ_TOPIC,
        messages: [{ key: message.key, value: raw }],
    });
    await markProcessed("email-service", order.orderId);
    },
  });
}

start().catch(console.error);