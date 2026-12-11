
import { Kafka } from "kafkajs";

const kafka = new Kafka({
    clientId: "book-service",
    brokers: [process.env.KAFKA_BROKER || "localhost:9092"]
});

const producer = kafka.producer();

export const connectProducer = async () => {
    await producer.connect();
    console.log("Book Service connected to Kafka");
};

export const publishBookEvent = async (event) => {
    await producer.send({
        topic: "library-events",
        messages: [
            {
                key: String(event.bookId),
                value: JSON.stringify(event)
            }
        ]
    });
};
