import { DataTypes } from "sequelize";

export default function defineIncomingMessage(sequelize) {
  return sequelize.define(
    "IncomingMessage",
    {
      messageId: {
        type: DataTypes.STRING,
        primaryKey: true,
        allowNull: false,
      },
      queue: {
        type: DataTypes.STRING,
        allowNull: false,
      },
      payload: {
        type: DataTypes.JSON,
        allowNull: false,
      },
      processedAt: {
        type: DataTypes.DATE,
        allowNull: true,
      },
    },
    {
      tableName: "incoming_messages",
      timestamps: true,
    },
  );
}
