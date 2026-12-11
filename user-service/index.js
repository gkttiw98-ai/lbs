
import express from "express";
import { connectProducer, publishUserEvent } from "./kafka.js";

const app = express();

app.use(express.json());

const PORT = process.env.PORT || 3002;

await connectProducer();

app.post("/users", async (req, res) => {
    try {
        const { userId, name, email } = req.body;

        const event = {
            eventType: "USER_CREATED",
            userId,
            name,
            email,
            createdAt: new Date().toISOString()
        };

        await publishUserEvent(event);

        res.status(201).json({
            message: "User event published successfully",
            data: event
        });

    } catch (error) {
        console.error("User Service Error:", error);
        res.status(500).json({ message: "Failed to publish user event" });
    }
});

app.listen(PORT, "0.0.0.0", () => {
    console.log(`User Service running on port ${PORT}`);
});
