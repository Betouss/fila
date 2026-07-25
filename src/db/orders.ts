import { pool } from "./client";

export type OrderStatus = "PENDING" | "PROCESSING" | "COMPLETED" | "RETRYING" | "DEAD_LETTER";

export interface OrderItem {
  productName: string;
  quantity: number;
  unitPrice: number;
}

export interface Order {
  id: string;
  customer_name: string;
  items: OrderItem[];
  total_amount: string;
  status: OrderStatus;
  retry_count: number;
  reprocess_count: number;
  last_error: string | null;
  created_at: Date;
  updated_at: Date;
}

export async function createOrder(input: {
  customerName: string;
  items: OrderItem[];
  totalAmount: number;
}): Promise<Order> {
  const { rows } = await pool.query<Order>(
    `INSERT INTO orders (customer_name, items, total_amount)
     VALUES ($1, $2, $3)
     RETURNING *`,
    [input.customerName, JSON.stringify(input.items), input.totalAmount]
  );
  return rows[0];
}

export async function getOrder(id: string): Promise<Order | undefined> {
  const { rows } = await pool.query<Order>(`SELECT * FROM orders WHERE id = $1`, [id]);
  return rows[0];
}

export async function listByStatus(status: OrderStatus): Promise<Order[]> {
  const { rows } = await pool.query<Order>(
    `SELECT * FROM orders WHERE status = $1 ORDER BY updated_at DESC`,
    [status]
  );
  return rows;
}

export async function markProcessing(id: string): Promise<void> {
  await pool.query(
    `UPDATE orders SET status = 'PROCESSING', updated_at = now() WHERE id = $1`,
    [id]
  );
}

export async function markCompleted(id: string): Promise<void> {
  await pool.query(
    `UPDATE orders SET status = 'COMPLETED', updated_at = now() WHERE id = $1`,
    [id]
  );
}

export async function markRetrying(id: string, lastError: string): Promise<void> {
  await pool.query(
    `UPDATE orders
     SET status = 'RETRYING', retry_count = retry_count + 1, last_error = $2, updated_at = now()
     WHERE id = $1`,
    [id, lastError]
  );
}

export async function markDeadLetter(id: string, lastError: string): Promise<void> {
  await pool.query(
    `UPDATE orders
     SET status = 'DEAD_LETTER', last_error = $2, updated_at = now()
     WHERE id = $1`,
    [id, lastError]
  );
}

export async function markReprocessed(id: string): Promise<void> {
  await pool.query(
    `UPDATE orders
     SET status = 'PENDING', reprocess_count = reprocess_count + 1, last_error = NULL, updated_at = now()
     WHERE id = $1`,
    [id]
  );
}

export async function insertEvent(
  orderId: string,
  eventType: string,
  payload: Record<string, unknown> = {}
): Promise<void> {
  await pool.query(
    `INSERT INTO order_events (order_id, event_type, payload) VALUES ($1, $2, $3)`,
    [orderId, eventType, JSON.stringify(payload)]
  );
}
