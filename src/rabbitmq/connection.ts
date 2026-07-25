import amqplib, { type Channel, type ChannelModel } from "amqplib";
import { config } from "../config";
import { assertTopology } from "./topology";

export interface RabbitContext {
  connection: ChannelModel;
  channel: Channel;
}

export async function connectRabbit(): Promise<RabbitContext> {
  const connection = await amqplib.connect(config.rabbitmqUrl);
  const channel = await connection.createChannel();
  await assertTopology(channel);
  return { connection, channel };
}

export async function closeRabbit(ctx: RabbitContext): Promise<void> {
  await ctx.channel.close();
  await ctx.connection.close();
}
