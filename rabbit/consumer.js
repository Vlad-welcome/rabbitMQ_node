import rabbit from "./connection.js";
import { ConsumerStatus } from "rabbitmq-client";
import { sequelize, IncomingMessage, Order, initDb } from "../sqlite/db.js";

const QUEUE = "orders.incoming";
const RETRY_EXCHANGE = "orders.retry.exchange";
const RETRY_QUEUE = "orders.retry";
const RETRY_RK = "orders.retry";
const DLX = "orders.dlx";
const DLQ = "orders.failed";
const DLQ_RK = "orders.failed";
const RETRY_TTL_MS = 5000;

await initDb();

// Publisher нужен consumer'у для явной публикации в retry
const pub = rabbit.createPublisher({ confirm: true, maxAttempts: 2 });

// 1. Retry: exchange + очередь с TTL, возвращающая сообщения в основную
await rabbit.exchangeDeclare({ exchange: RETRY_EXCHANGE, type: "direct", durable: true });
await rabbit.queueDeclare({
  queue: RETRY_QUEUE,
  durable: true,
  arguments: {
    "x-message-ttl": RETRY_TTL_MS,
    "x-dead-letter-exchange": "", // default exchange
    "x-dead-letter-routing-key": QUEUE, // → обратно в orders.incoming
  },
});
await rabbit.queueBind({ queue: RETRY_QUEUE, exchange: RETRY_EXCHANGE, routingKey: RETRY_RK });

// 2. Финальный DLQ
await rabbit.exchangeDeclare({ exchange: DLX, type: "direct", durable: true });
await rabbit.queueDeclare({ queue: DLQ, durable: true });
await rabbit.queueBind({ queue: DLQ, exchange: DLX, routingKey: DLQ_RK });

// 3. Consumer основной очереди
const sub = rabbit.createConsumer(
  {
    queue: QUEUE,
    queueOptions: {
      durable: true,
      arguments: {
        "x-max-priority": 10,
        "x-dead-letter-exchange": DLX, // DROP → DLQ
        "x-dead-letter-routing-key": DLQ_RK,
      },
    },
    exchanges: [{ exchange: "orders", type: "topic" }],
    queueBindings: [{ exchange: "orders", routingKey: "orders.*" }],
    qos: { prefetchCount: 5 },
  },
  async (msg) => {
    const messageId = msg.messageId;
    const attempts = msg.headers?.["x-attempt"] ?? 0;

    if (!messageId) {
      console.error("[handler] message without messageId → DLQ");
      return ConsumerStatus.DROP;
    }

    try {
      const payload = Buffer.isBuffer(msg.body) ? JSON.parse(msg.body.toString("utf8")) : msg.body;

      await sequelize.transaction(async (transaction) => {
        const existing = await IncomingMessage.findByPk(messageId, { transaction });
        if (existing) {
          console.log(`[skip] duplicate messageId=${messageId}`);
          return;
        }
        await IncomingMessage.create(
          { messageId, queue: QUEUE, payload, processedAt: new Date() },
          { transaction },
        );
        await Order.upsert(
          { orderId: payload.orderId, amount: payload.amount, status: "created" },
          { transaction },
        );
      });

      console.log(`[ok] messageId=${messageId} orderId=${payload.orderId} attempts=${attempts}`);
      return ConsumerStatus.ACK;
    } catch (err) {
      if (attempts >= 0) {
        console.warn(`[retry ${attempts + 1}] messageId=${messageId} err=${err.message}`);
        try {
          await pub.send(
            {
              exchange: RETRY_EXCHANGE,
              routingKey: RETRY_RK,
              messageId,
              contentType: "application/json",
              headers: { "x-attempt": attempts + 1 },
              durable: true,
              priority: 5,
            },
            msg.body, // объект → library сериализует в JSON
          );
          return ConsumerStatus.ACK; // оригинал подтверждён: копия уже в retry
        } catch (pubErr) {
          console.error(`[retry] publish failed, → DLQ: ${pubErr.message}`);
          return ConsumerStatus.DROP;
        }
      }

      console.error(`[max retries] messageId=${messageId} → DLQ`);
      return ConsumerStatus.DROP; // → orders.dlx → orders.failed
    }
  },
);

sub.on("error", (err) => console.error("[Consumer] error", err));

// Graceful shutdown
let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`[${signal}] shutting down...`);
  try {
    await sub.close();
    await pub.close();
    await rabbit.close();
    await sequelize.close();
  } catch (err) {
    console.error("Shutdown error", err);
  } finally {
    process.exit(0);
  }
}
process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
