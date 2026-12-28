// db.js
import { Sequelize } from "sequelize";
import defineIncomingMessage from "./models/IncomingMessage.js";
import defineOrder from "./models/Order.js";

export const sequelize = new Sequelize({
  dialect: "sqlite",
  storage: "./data/messages.sqlite",
  logging: false,
});

export const IncomingMessage = defineIncomingMessage(sequelize);
export const Order = defineOrder(sequelize);

// Синхронизация схемы (для продакшена используйте миграции)
export async function initDb() {
  try {
    await sequelize.authenticate();
    console.log("Подключение к БД установлено");

    await sequelize.sync({ logging: false });
    console.log("Таблицы созданы");
  } catch (error) {
    console.error("Ошибка инициализации БД:", error);
    throw error;
  }
}
