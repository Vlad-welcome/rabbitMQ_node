import rabbit from "./connection.js";
import { randomUUID } from "node:crypto";

const QUEUE = "orders.incoming";

const pub = rabbit.createPublisher({
  confirm: true,
  maxAttempts: 2,
  exchanges: [{ exchange: "orders", type: "topic" }],
});

async function publishOrder(order) {
  const messageId = randomUUID();

  await pub.send(
    {
      routingKey: QUEUE,
      messageId,
      contentType: "application/json",
      durable: true,
      priority: 0,
    },
    {
      orderId: order.id,
      amount: order.amount,
      createdAt: order.createdAt,
    },
  );

  console.log(`published messageId=${messageId} orderId=${order.id}`);
}

try {
  for (let i = 1; i <= 300; i++) {
    await publishOrder({
      id: randomUUID(),
      amount: 100 * i,
      createdAt: new Date().toISOString(),
    });
  }
} catch (err) {
  console.error("Publish failed", err);
} finally {
  await pub.close();
  await rabbit.close();
  process.exit(0);
}
