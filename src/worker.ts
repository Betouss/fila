import { connectRabbit } from "./rabbitmq/connection";
import { EXCHANGE, QUEUE_PROCESSING, RK_DEAD_LETTER } from "./rabbitmq/topology";
import { config } from "./config";
import {
  getOrder,
  markProcessing,
  markCompleted,
  markRetrying,
  markDeadLetter,
  insertEvent,
} from "./db/orders";

const TRANSIENT_REASONS = [
  "Timeout no gateway de pagamento",
  "Serviço de estoque temporariamente indisponível",
  "Falha temporária de rede ao confirmar o pedido",
];

const PERMANENT_REASONS = [
  "Cartão de crédito recusado",
  "Endereço de entrega inválido",
  "Pedido duplicado detectado",
];

type Outcome = "SUCCESS" | "TRANSIENT" | "PERMANENT";

function simulateOutcome(): Outcome {
  const roll = Math.random();
  if (roll < 0.7) return "SUCCESS";
  if (roll < 0.9) return "TRANSIENT";
  return "PERMANENT";
}

function pickReason(reasons: string[]): string {
  return reasons[Math.floor(Math.random() * reasons.length)];
}

async function main() {
  const { channel } = await connectRabbit();
  channel.prefetch(1);

  console.log(`Worker escutando "${QUEUE_PROCESSING}" (MAX_RETRIES=${config.maxRetries})...`);

  channel.consume(
    QUEUE_PROCESSING,
    async (msg) => {
      if (!msg) return;

      const { orderId } = JSON.parse(msg.content.toString()) as { orderId: string };
      const order = await getOrder(orderId);

      if (!order) {
        console.warn(`  pedido ${orderId} não encontrado no banco, descartando mensagem`);
        channel.ack(msg);
        return;
      }

      if (order.retry_count >= config.maxRetries) {
        const reason = "Número máximo de tentativas de retry excedido";
        await markDeadLetter(order.id, reason);
        await insertEvent(order.id, "DEAD_LETTERED", { reason, retryCount: order.retry_count });
        channel.publish(EXCHANGE, RK_DEAD_LETTER, msg.content, { persistent: true });
        channel.ack(msg);
        console.log(`  pedido ${order.id} -> DEAD_LETTER (retries esgotados)`);
        return;
      }

      await markProcessing(order.id);
      await insertEvent(order.id, "PROCESSING_STARTED", { attempt: order.retry_count + 1 });

      const outcome = simulateOutcome();

      if (outcome === "SUCCESS") {
        await markCompleted(order.id);
        await insertEvent(order.id, "SUCCESS");
        channel.ack(msg);
        console.log(`  pedido ${order.id} -> COMPLETED`);
        return;
      }

      if (outcome === "TRANSIENT") {
        const reason = pickReason(TRANSIENT_REASONS);
        await markRetrying(order.id, reason);
        await insertEvent(order.id, "FAILED_TRANSIENT", {
          reason,
          attempt: order.retry_count + 1,
        });
        channel.nack(msg, false, false); // sem requeue -> DLX leva para orders.retry
        console.log(`  pedido ${order.id} -> RETRYING (${reason})`);
        return;
      }

      const reason = pickReason(PERMANENT_REASONS);
      await markDeadLetter(order.id, reason);
      await insertEvent(order.id, "FAILED_PERMANENT", { reason });
      channel.publish(EXCHANGE, RK_DEAD_LETTER, msg.content, { persistent: true });
      channel.ack(msg);
      console.log(`  pedido ${order.id} -> DEAD_LETTER (${reason})`);
    },
    { noAck: false }
  );
}

main().catch((err) => {
  console.error("Erro no worker:", err);
  process.exit(1);
});
