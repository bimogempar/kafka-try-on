// consumer.js
import { Kafka } from "kafkajs";
import chalk from "chalk";

const kafka = new Kafka({
    clientId: "my-consumer",
    brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "test-group" });

const run = async () => {
    await consumer.connect();
    await consumer.subscribe({ topic: "dev.dac.send.notification", fromBeginning: true });

    console.log(chalk.yellow.bold("👂 Listening for messages...\n"));

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            const raw = message.value.toString();
            let data;

            try {
                data = JSON.parse(raw);
            } catch {
                data = raw;
            }

            console.log(chalk.blue(`📦 Topic: ${topic}`));
            console.log(chalk.gray(`🧩 Partition: ${partition}`));
            console.log(chalk.green(`🕒 Offset: ${message.offset}`));
            console.log(chalk.magenta("💬 Message:"));
            console.log(chalk.white(JSON.stringify(data, null, 2)));
            console.log(chalk.gray("--------------------------------------------------\n"));
        },
    });
};

run().catch((err) => {
    console.error(chalk.red.bold("❌ Error in consumer:"), err);
    process.exit(1);
});
