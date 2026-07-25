import { connectRabbit, closeRabbit } from "./rabbitmq/connection";
import { EXCHANGE, RK_PROCESS } from "./rabbitmq/topology";
import { getOrder, listByStatus, markReprocessed, insertEvent, type OrderStatus } from "./db/orders";
import { pool } from "./db/client";

const STATUSES: OrderStatus[] = ["PENDING", "PROCESSING", "COMPLETED", "RETRYING", "DEAD_LETTER"];

async function cmdStatus() {
  console.log("Resumo de pedidos por status:\n");
  for (const status of STATUSES) {
    const orders = await listByStatus(status);
    console.log(`  ${status.padEnd(12)} ${orders.length}`);
  }
}

async function cmdDlqList() {
  const orders = await listByStatus("DEAD_LETTER");
  if (orders.length === 0) {
    console.log("Nenhum pedido na DLQ.");
    return;
  }
  console.log(`${orders.length} pedido(s) na DLQ:\n`);
  for (const order of orders) {
    console.log(
      `  ${order.id}  cliente=${order.customer_name}  retries=${order.retry_count}  motivo="${order.last_error}"`
    );
  }
}

async function cmdDlqReprocess(orderId: string | undefined) {
  if (!orderId) {
    console.error("Uso: npm run admin -- dlq:reprocess <order_id>");
    process.exit(1);
  }

  const order = await getOrder(orderId);
  if (!order) {
    console.error(`Pedido ${orderId} não encontrado.`);
    process.exit(1);
  }
  if (order.status !== "DEAD_LETTER") {
    console.error(`Pedido ${orderId} não está em DEAD_LETTER (status atual: ${order.status}).`);
    process.exit(1);
  }

  const { channel, connection } = await connectRabbit();

  await markReprocessed(order.id);
  await insertEvent(order.id, "REPROCESSED", { previousRetryCount: order.retry_count });

  channel.publish(EXCHANGE, RK_PROCESS, Buffer.from(JSON.stringify({ orderId: order.id })), {
    persistent: true,
    contentType: "application/json",
  });

  await closeRabbit({ channel, connection });
  console.log(`Pedido ${order.id} reenviado para orders.processing (status -> PENDING).`);
}

async function main() {
  const [command, arg] = process.argv.slice(2);

  switch (command) {
    case "status":
      await cmdStatus();
      break;
    case "dlq:list":
      await cmdDlqList();
      break;
    case "dlq:reprocess":
      await cmdDlqReprocess(arg);
      break;
    default:
      console.log("Comandos disponíveis: status | dlq:list | dlq:reprocess <order_id>");
  }

  await pool.end();
}

main().catch((err) => {
  console.error("Erro no admin:", err);
  process.exit(1);
});
