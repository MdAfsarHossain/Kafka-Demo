import { kafka, TOPIC } from "./kafka";

const consumer = kafka.consumer({
  kafkaJS: { groupId: "inventory-service", fromBeginning: true },
});

async function start() {
  await consumer.connect();
  await consumer.subscribe({ topics: [TOPIC] });

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      const order = JSON.parse(message.value!.toString());
      console.log(`Stock updated for order ${order.orderId}`, {
        partition,
        offset: message.offset,
      });
    },
  });
}

start().catch(console.error);