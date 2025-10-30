// producer.js
import { Kafka } from "kafkajs";
import chalk from "chalk";

const kafka = new Kafka({
    clientId: "my-producer",
    brokers: ["localhost:9092"], // karena Node.js jalan di host, bukan di container
});

const producer = kafka.producer();

const run = async () => {
    await producer.connect();
    console.log(chalk.green.bold("🚀 Producer connected!"));

    const message = {
        user: "bimo",
        message: "Hello from Kafka Producer!",
        timestamp: new Date().toISOString(),
    };

    await producer.send({
        topic: "dev.dac.send.notification",
        messages: [{ value: JSON.stringify(message) }],
    });

    console.log(chalk.cyan("✅ Message sent successfully!"));
    await producer.disconnect();
};

run().catch((err) => {
    console.error(chalk.red("❌ Error sending message:"), err);
    process.exit(1);
});
