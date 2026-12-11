
import express from "express";
import { connectProducer, publishBookEvent } from "./kafka.js";

const app = express();

app.use(express.json());

const PORT = process.env.PORT || 3001;

await connectProducer();

app.post("/books", async (req, res) => {
    try {
        const { bookId, title, author } = req.body;

        const event = {
            eventType: "BOOK_CREATED",
            bookId,
            title,
            author,
            createdAt: new Date().toISOString()
        };

        await publishBookEvent(event);

        res.status(201).json({
            message: "Book event published successfully",
            data: event
        });

    } catch (error) {
        console.error("Book Service Error:", error);
        res.status(500).json({ message: "Failed to publish book event" });
    }
});

app.listen(PORT, "0.0.0.0", () => {
    console.log(`Book Service running on port ${PORT}`);
});
