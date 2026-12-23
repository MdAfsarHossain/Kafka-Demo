import { KafkaJS } from "@confluentinc/kafka-javascript";

export const kafka = new KafkaJS.Kafka({
  kafkaJS: { brokers: ["localhost:9092"] },
});

export const TOPIC = "order.created";
export const DLQ_TOPIC = "order.created.dlq";