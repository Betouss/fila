import "dotenv/config";

export const config = {
  databaseUrl: process.env.DATABASE_URL ?? "postgres://fila:fila@localhost:5432/fila",
  rabbitmqUrl: process.env.RABBITMQ_URL ?? "amqp://guest:guest@localhost:5672",
  maxRetries: Number(process.env.MAX_RETRIES ?? 3),
  retryDelayMs: Number(process.env.RETRY_DELAY_MS ?? 10_000),
};
