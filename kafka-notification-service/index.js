
import { Kafka } from "kafkajs";

const kafka = new Kafka({
    clientId: process.env.CONSUMER_NAME || "notification-consumer",
    brokers: [process.env.KAFKA_BROKER || "kafka:9092"]
});

const consumer = kafka.consumer({
    groupId: process.env.GROUP_ID || "notification-group"
});

await consumer.connect();

console.log(
    `${process.env.CONSUMER_NAME} connected to Kafka`
);

await consumer.subscribe({
    topic: "library-events",
    fromBeginning: true
});

await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
        const event = JSON.parse(message.value.toString());

        console.log("\n========== NOTIFICATION SERVICE ==========");
        console.log("Consumer:", process.env.CONSUMER_NAME);
        console.log("Group:", process.env.GROUP_ID);
        console.log("Topic:", topic);
        console.log("Partition:", partition);
        console.log("Offset:", message.offset);
        console.log("Event:", event);

        if (event.eventType === "BOOK_CREATED") {
            console.log(`Notification: New book added - ${event.title}`);
        }

        if (event.eventType === "USER_CREATED") {
            console.log(`Notification: New user registered - ${event.name}`);
        }

        console.log("==========================================\n");
    }
});
