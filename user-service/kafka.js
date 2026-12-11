
import { Kafka } from "kafkajs";

const kafka = new Kafka({
    clientId: "user-service",
    brokers: [process.env.KAFKA_BROKER || "localhost:9092"]
});

const producer = kafka.producer();

export const connectProducer = async () => {
    await producer.connect();
    console.log("User Service connected to Kafka");
};

export const publishUserEvent = async (event) => {
    await producer.send({
        topic: "library-events",
        messages: [
            {
                key: String(event.userId),
                value: JSON.stringify(event)
            }
        ]
    });
};
