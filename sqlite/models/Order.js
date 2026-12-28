// models/Order.js
import { DataTypes } from "sequelize";

export default function defineOrder(sequelize) {
  return sequelize.define(
    "Order",
    {
      orderId: {
        type: DataTypes.STRING,
        primaryKey: true,
      },
      amount: {
        type: DataTypes.DECIMAL(10, 2),
        allowNull: false,
      },
      status: {
        type: DataTypes.STRING,
        defaultValue: "created",
      },
    },
    {
      tableName: "orders",
      timestamps: true,
    },
  );
}
