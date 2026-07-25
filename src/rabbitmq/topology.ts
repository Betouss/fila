import type { Channel } from "amqplib";
import { config } from "../config";

export const EXCHANGE = "orders.direct";

export const QUEUE_PROCESSING = "orders.processing";
export const QUEUE_RETRY = "orders.retry";
export const QUEUE_DEAD_LETTER = "orders.dead-letter";

export const RK_PROCESS = "order.process";
export const RK_RETRY = "order.retry";
export const RK_DEAD_LETTER = "order.dead-letter";

/**
 * Topologia (padrão retry-with-delay via TTL + DLX, sem plugins extras):
 *
 *  orders.direct --(order.process)--> orders.processing
 *      ^                                     | nack (sem requeue)
 *      | TTL expira                          v  DLX da fila
 *  orders.retry <--(order.retry)-- orders.direct
 *
 *  orders.direct --(order.dead-letter)--> orders.dead-letter
 *
 * orders.processing: se uma mensagem for nack'ada sem requeue, sua própria
 * configuração de DLX a republica em orders.direct com a routing key
 * "order.retry" -> cai em orders.retry.
 *
 * orders.retry: não tem consumidor. Toda mensagem fica lá até o TTL expirar;
 * a expiração do TTL também é tratada pelo RabbitMQ como "dead-letter", então
 * a DLX dessa fila republica a mensagem de volta em orders.direct com a
 * routing key "order.process" -> mensagem reaparece em orders.processing
 * depois do delay.
 *
 * orders.dead-letter: fila final para falhas permanentes ou retries
 * esgotados. O worker publica aqui explicitamente (não via nack).
 */
export async function assertTopology(channel: Channel): Promise<void> {
  await channel.assertExchange(EXCHANGE, "direct", { durable: true });

  await channel.assertQueue(QUEUE_PROCESSING, {
    durable: true,
    arguments: {
      "x-dead-letter-exchange": EXCHANGE,
      "x-dead-letter-routing-key": RK_RETRY,
    },
  });
  await channel.bindQueue(QUEUE_PROCESSING, EXCHANGE, RK_PROCESS);

  await channel.assertQueue(QUEUE_RETRY, {
    durable: true,
    arguments: {
      "x-message-ttl": config.retryDelayMs,
      "x-dead-letter-exchange": EXCHANGE,
      "x-dead-letter-routing-key": RK_PROCESS,
    },
  });
  await channel.bindQueue(QUEUE_RETRY, EXCHANGE, RK_RETRY);

  await channel.assertQueue(QUEUE_DEAD_LETTER, { durable: true });
  await channel.bindQueue(QUEUE_DEAD_LETTER, EXCHANGE, RK_DEAD_LETTER);
}
