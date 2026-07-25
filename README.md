# fila — estudo de RabbitMQ com processamento de pedidos

Projeto de estudo para praticar RabbitMQ com um cenário realista: processamento
de pedidos de e-commerce (mockados), com casos de sucesso, erro transitório
(retry com delay), erro permanente (dead-letter) e reprocessamento manual.

Sem ORM, sem wrapper de fila — `pg` e `amqplib` direto, para expor os conceitos.

## Sobre o projeto

O objetivo não é só "fazer um hello world de fila" — é simular, num ambiente
local e mockado, a topologia de um sistema real orientado a filas, com todos
os cenários que ela precisa cobrir na prática:

- **Sucesso**: pedido processado de primeira
- **Erro transitório**: falha temporária, mensagem entra em retry com delay
  automaticamente (via TTL + dead-letter exchange, sem plugin extra)
- **Erro permanente / retries esgotados**: mensagem vai para uma fila
  dedicada (DLQ), com o motivo registrado
- **Reprocessamento manual**: uma ferramenta de operação para reenviar
  pedidos "mortos" de volta ao fluxo, depois de corrigido o problema
- **Atualização de status**: cada pedido tem um ciclo de vida rastreável no
  banco (`PENDING → PROCESSING → COMPLETED/RETRYING/DEAD_LETTER`), com uma
  trilha de auditoria completa em `order_events`

O projeto é dividido em três processos independentes — `producer`, `worker`
e `admin` — cada um representando um papel distinto que, em produção, seria
um serviço/deployment separado (ver "Arquitetura de processos" abaixo).

### Arquitetura de processos

| Processo | Papel | Precisa ficar sempre rodando? |
|---|---|---|
| `producer` | Gera e publica pedidos | Não — normalmente seria só uma parte de outro serviço já existente (ex: uma API respondendo a um `POST /pedidos`) |
| `worker` | Consome, processa e atualiza status | **Sim** — fica escutando a fila continuamente; pode ter múltiplas réplicas rodando ao mesmo tempo pra escalar (`competing consumers`) |
| `admin` | Inspeção e reprocessamento manual | Não — ferramenta sob demanda, como um `kubectl` |

## Subindo a infraestrutura

```bash
docker compose up -d
cp .env.example .env
npm install
```

- Postgres cria o schema automaticamente (`db/init.sql`) na primeira subida.
- RabbitMQ Management UI: http://localhost:15672 (usuário/senha: `guest`/`guest`).

## Rodando os cenários

```bash
# gera pedidos mockados e publica em orders.processing
npm run producer -- --count 20

# consome, simula sucesso (70%) / erro transitório (20%) / erro permanente (10%)
npm run worker

# em outro terminal: inspeciona o estado
npm run admin -- status
npm run admin -- dlq:list
npm run admin -- dlq:reprocess <order_id>
```

Deixe o `worker` rodando enquanto observa a fila `orders.retry` na UI do
RabbitMQ: mensagens que falharam de forma transitória ficam "presas" lá pelo
tempo configurado em `RETRY_DELAY_MS` (10s por padrão) antes de reaparecerem
em `orders.processing`.

## Topologia RabbitMQ

```
orders.direct --(order.process)--> orders.processing
    ^                                     | nack sem requeue
    | TTL expira                          v  (DLX da fila)
orders.retry <--(order.retry)-- orders.direct

orders.direct --(order.dead-letter)--> orders.dead-letter
```

- **orders.processing**: fila de trabalho principal. Tem `x-dead-letter-exchange`
  configurado — uma mensagem `nack`ada sem requeue é automaticamente republicada
  em `orders.retry`.
- **orders.retry**: fila sem consumidor, só com `x-message-ttl`. Quando o TTL
  expira, o RabbitMQ trata isso como um dead-letter e usa a DLX da própria fila
  para republicar a mensagem de volta em `orders.processing` — é o truque
  clássico de "retry com atraso" sem precisar de plugins.
- **orders.dead-letter**: destino final para falhas permanentes ou retries
  esgotados. Diferente da fila de retry, aqui o worker publica explicitamente
  (não via nack), porque é uma decisão de aplicação, não um mecanismo automático.

## Conceitos praticados

- **Exchanges e routing keys** (`direct exchange`, bindings)
- **Dead-letter exchange (DLX)** para desviar mensagens automaticamente
- **TTL de fila** como mecanismo de delay/retry sem plugin de scheduling
- **ack / nack** e a diferença entre `requeue: true` e `requeue: false`
- **prefetch** (fair dispatch — o worker processa uma mensagem por vez)
- **Reprocessamento manual** — fluxo de operação/admin fora do caminho automático
- **Idempotência da topologia** — `assertExchange`/`assertQueue` podem rodar
  toda vez que um serviço sobe, sem duplicar nada

## Schema do banco

Ver `db/init.sql`. Duas tabelas:

- `orders`: estado atual do pedido (`status`, `retry_count`, `reprocess_count`,
  `last_error`)
- `order_events`: trilha de auditoria (event-sourcing-lite) — todo evento que
  acontece com um pedido (`CREATED`, `PROCESSING_STARTED`, `SUCCESS`,
  `FAILED_TRANSIENT`, `FAILED_PERMANENT`, `DEAD_LETTERED`, `REPROCESSED`) fica
  registrado aqui, o que ajuda a depurar o caminho de qualquer pedido:

```sql
SELECT event_type, payload, created_at
FROM order_events
WHERE order_id = '<id>'
ORDER BY created_at;
```

## Possíveis melhorias e cenários reais

Este projeto cobre o essencial de RabbitMQ, mas é deliberadamente simples.
Abaixo, uma lista do que faltaria para se aproximar de um sistema de produção
— cada item com o cenário real que o motivaria.

### Confiabilidade e entrega

- **Idempotência / deduplicação.** RabbitMQ garante *at-least-once delivery*,
  não *exactly-once*. Cenário real: o worker processa um pedido, cai antes de
  confirmar (`ack`), e o RabbitMQ reentrega a mesma mensagem — sem proteção,
  o pedido seria processado (e cobrado) duas vezes. Solução: um cache (Redis)
  guardando IDs de mensagem já processados (`SETNX`), consultado antes de
  processar.
- **Publisher confirms.** Hoje o `producer` publica e segue — não confirma
  que o broker de fato recebeu a mensagem. Cenário real: instabilidade de
  rede faz o publish falhar silenciosamente; o pedido é criado no banco mas
  nunca chega na fila, ficando `PENDING` pra sempre. Solução: usar
  `confirmChannel` do `amqplib` e só considerar o pedido "publicado" após a
  confirmação do broker.
- **Reconexão automática.** Se o RabbitMQ ou o Postgres reiniciar (manutenção,
  crash, deploy), os processos atuais simplesmente caem e não voltam sozinhos.
  Cenário real: um restart de manutenção às 3h da manhã deixa o worker morto
  até alguém notar de manhã. Solução: lógica de retry de conexão com backoff
  exponencial em `rabbitmq/connection.ts` e `db/client.ts`.
- **Graceful shutdown.** Hoje, se o processo do `worker` for encerrado no meio
  de uma mensagem, ela fica presa em `unacked`. Cenário real: um deploy novo
  mata o container do worker sem esperar a mensagem atual terminar. Solução:
  capturar `SIGTERM`, parar de aceitar mensagens novas e esperar a atual
  finalizar antes de sair.

### Observabilidade

- **Monitoramento de profundidade de fila.** Cenário real: um bug de deploy
  faz o worker começar a falhar silenciosamente, e a fila `orders.processing`
  cresce sem que ninguém perceba, até clientes começarem a reclamar. Solução:
  expor métricas via Prometheus (o RabbitMQ já tem um exporter nativo) e
  alertar quando `orders.dead-letter` ultrapassar um limite.
- **Tracing distribuído.** Cenário real: um pedido específico demorou 40
  minutos e ninguém sabe em qual etapa travou. Solução: propagar um trace ID
  do `producer` até o `worker` (OpenTelemetry), correlacionando os logs.
- **Logging estruturado.** Trocar os `console.log` atuais por logs em JSON,
  facilitando busca em ferramentas como Grafana Loki ou ELK.

### Segurança

- **Autenticação real.** Hoje usamos `guest/guest`, que só funciona por
  padrão em conexões locais. Cenário real: alguém expõe essa configuração
  num ambiente compartilhado, e agora qualquer pessoa na rede pode publicar
  ou consumir mensagens. Solução: usuários dedicados com permissões restritas
  por vhost/exchange.
- **TLS na conexão.** Cenário real: tráfego AMQP em texto puro numa rede
  compartilhada ou cloud pública, interceptável. Solução: habilitar TLS entre
  clientes e broker.

### Escalabilidade

- **Múltiplas réplicas de worker.** `docker compose up -d --scale worker=3`
  localmente, ou um Horizontal Pod Autoscaler no Kubernetes baseado na
  profundidade da fila. É o padrão "competing consumers" que discutimos.
- **Quorum queues / clustering.** Cenário real: o único nó do RabbitMQ cai, e
  todas as mensagens em trânsito somem junto. Solução: cluster de 3+ nós com
  quorum queues (replicação via consenso Raft), tolerando a queda de um nó
  sem perda de dados.
- **Filas por prioridade/categoria.** Cenário real: pedidos "urgentes" ficam
  enfileirados atrás de milhares de pedidos comuns, e demoram o mesmo tempo
  pra serem atendidos. Solução: exchange `topic` roteando por categoria, ou
  filas com `x-max-priority`.

### Evolução do domínio e dos dados

- **Backoff exponencial em vez de TTL fixo.** Hoje todo retry espera os
  mesmos 10s. Cenário real: um serviço externo (gateway de pagamento) cai por
  5 minutos, e o sistema insiste em retentar a cada 10s sem necessidade,
  desperdiçando recursos. Solução: TTL crescente por tentativa (10s, 30s,
  90s...), calculado dinamicamente ao publicar na fila de retry.
- **Alertas de DLQ.** Cenário real: pedidos se acumulam silenciosamente na
  DLQ e só alguém percebe quando o cliente liga reclamando. Solução: um
  processo separado monitorando o tamanho da DLQ e disparando alerta
  (Slack/e-mail) quando cresce.
- **Versionamento de mensagens.** Cenário real: você adiciona um campo
  obrigatório no formato da mensagem, mas durante o rollout do deploy ainda
  existem workers com a versão antiga rodando — eles quebram ao processar
  mensagens no formato novo. Solução: incluir uma versão no payload e workers
  tolerantes a campos desconhecidos.
- **Migrations versionadas.** Hoje o schema nasce inteiro no `db/init.sql`.
  Cenário real: você precisa adicionar uma coluna sem recriar o banco em
  produção. Solução: uma ferramenta de migration (`node-pg-migrate`, Flyway)
  em vez de um script único de inicialização.
- **Testes automatizados.** Testes de integração cobrindo o fluxo completo
  (producer → worker → retry → DLQ → reprocessamento), rodando contra
  containers efêmeros (ex: Testcontainers), pra pegar regressões antes de ir
  pra produção.

### Alternativas arquiteturais

- **Kafka como event log.** Se o "histórico imutável do pedido" virar um
  requisito real de negócio (auditoria formal, replay de eventos, analytics),
  RabbitMQ deixa de ser a ferramenta ideal só para isso — é aí que Kafka
  entraria como complementar, não substituto (fila de trabalho continua
  sendo RabbitMQ; event log vira Kafka).
- **Cache de idempotência (Redis).** Como descrito acima — não substitui o
  Postgres como fonte de verdade, mas resolve deduplicação de forma muito
  mais barata do que faria uma tabela relacional.
