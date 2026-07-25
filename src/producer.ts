import { faker } from "@faker-js/faker";
import { connectRabbit, closeRabbit } from "./rabbitmq/connection";
import { EXCHANGE, RK_PROCESS } from "./rabbitmq/topology";
import { createOrder, insertEvent, type OrderItem } from "./db/orders";
import { pool } from "./db/client";

function parseCount(): number {
  const args = process.argv.slice(2);
  const eqArg = args.find((a) => a.startsWith("--count="));
  if (eqArg) return Number(eqArg.split("=")[1]);

  const flagIndex = args.indexOf("--count");
  if (flagIndex !== -1 && args[flagIndex + 1]) return Number(args[flagIndex + 1]);

  return 10;
}

function mockItems(): OrderItem[] {
  const itemCount = faker.number.int({ min: 1, max: 4 });
  return Array.from({ length: itemCount }, () => ({
    productName: faker.commerce.productName(),
    quantity: faker.number.int({ min: 1, max: 5 }),
    unitPrice: Number(faker.commerce.price({ min: 5, max: 300 })),
  }));
}

function totalOf(items: OrderItem[]): number {
  return Number(
    items.reduce((sum, item) => sum + item.quantity * item.unitPrice, 0).toFixed(2)
  );
}

async function main() {
  const count = parseCount();
  const { channel, connection } = await connectRabbit();

  console.log(`Gerando ${count} pedido(s) mockado(s)...`);

  for (let i = 0; i < count; i++) {
    const items = mockItems();
    const order = await createOrder({
      customerName: faker.person.fullName(),
      items,
      totalAmount: totalOf(items),
    });

    await insertEvent(order.id, "CREATED", { customerName: order.customer_name });

    channel.publish(EXCHANGE, RK_PROCESS, Buffer.from(JSON.stringify({ orderId: order.id })), {
      persistent: true,
      contentType: "application/json",
    });

    console.log(`  pedido ${order.id} criado (PENDING) e publicado`);
  }

  await closeRabbit({ channel, connection });
  await pool.end();
}

main().catch((err) => {
  console.error("Erro no producer:", err);
  process.exit(1);
});
