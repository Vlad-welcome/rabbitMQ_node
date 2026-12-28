import { Connection } from "rabbitmq-client";

const RABBIT_URL = process.env.RABBIT_URL ?? "amqp://guest:guest@localhost:5672";
const rabbit = new Connection(RABBIT_URL);

rabbit.on("error", (err) => {
  console.error("RabbitMQ connection error", err);
});

rabbit.on("connection", () => {
  console.log("Connection successfully (re)established");
});

export default rabbit;
