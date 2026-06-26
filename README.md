# HotDrop — CQRS + Event Sourcing

A NestJS + PostgreSQL backend for **HotDrop**, a marketplace of limited-batch chef
**"drops"** (a fixed number of portions of a dish for a delivery window), built as
**microservices where the order is an EVENT-SOURCED aggregate**: the order's source of truth
is its **stream of events** in **EventStoreDB** (not a row), reads are served from
**denormalized read models** projected into **MongoDB**, command and query are split with
**`@nestjs/cqrs`**, and the cross-service order saga is driven by a **process manager**
reacting to the order's events.

This repository is one implementation in a portfolio series that builds the **same domain
across several distributed architectures**, so the architectural differences stand out
against an unchanging domain. It is the **CQRS + Event Sourcing** edition and it **conforms
to the REST contract frozen by the Orchestration Saga** sibling — same endpoints and DTO
shapes, exposed by the gateway. The teaching point vs the saga siblings: there the order is a
row coordinated by a central conductor or by event reactions; **here the order itself is a
replayable event stream, the reads are CQRS-projected, and a process manager drives the saga
off that stream**.

> 👉 **Compare with the siblings** (one domain, N architectures):
> **[Orchestration Saga](https://github.com/vadim-stepanov/hotdrop-orchestration)** — a
> central Order Orchestrator (it freezes the REST contract) ·
> **[Choreography Saga](https://github.com/vadim-stepanov/hotdrop-choreography)** — no
> conductor, services react to events.
> _The GraphQL Federation edition follows._

> Runs locally only; it is never deployed. The domain is a vehicle for demonstrating
> distributed backend architecture, not a real business. External boundaries (payment,
> couriers, auth, notifications) are working **emulators**, not integrations.

---

## The domain

Independent kitchens publish **drops** — a limited batch of a dish for a delivery window.
Two ideas drive the model:

- **Scarcity is real.** A drop has a fixed number of portions; they **sell out**. Grabbing
  the last portions is genuine contention, resolved by an **atomic reservation** — the
  saga's first failable step.
- **An order is a distributed transaction.** Fulfilling it spans the kitchen (portions),
  payment, and a gig courier — services that each own their data. There is no two-phase
  commit; consistency is reached by a **saga** with explicit compensations.

### The order saga, on an event-sourced aggregate

Placing an order **appends `OrderPlaced` to the order's event stream**. A **process manager**
subscribes to that stream and issues the next step as a command over Kafka; each participant
does its local work and replies with a **result event**, which the order-service applies to
the aggregate by appending another event — which the process manager reacts to, and so on.
Solid arrows are synchronous **gRPC**; the rest is the event store and **Kafka**:

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant O as order-service
    participant S as EventStoreDB
    participant PM as process manager
    participant W as kitchen · payment · dispatch
    C->>G: POST /orders
    G->>O: PlaceOrder (gRPC)
    O->>S: append OrderPlaced
    Note over O: project PLACED → MongoDB inline (read-your-writes)
    S-->>PM: OrderPlaced (subscription)
    PM->>W: ReservePortions (Kafka command)
    W-->>O: PortionsReserved (Kafka result)
    O->>S: append PortionsReserved
    S-->>PM: PortionsReserved
    Note over PM,W: …authorize → accept → assign courier → deliver → capture
    Note over O: a projector replays the stream → MongoDB read model + OrderStatusChanged → WebSocket
```

**Lifecycle:** `PLACED → PORTIONS_RESERVED → PAYMENT_AUTHORIZED → ACCEPTED → COURIER_ASSIGNED
→ DELIVERED → COMPLETED`. The unhappy endings are **REJECTED** (sold out at reservation —
nothing acquired yet) and **CANCELLED** (a compensated mid-saga failure, or a customer
cancellation before the kitchen accepts).

**Compensations run off the same stream.** A failure event (`PaymentDeclined`, a chef
rejection, `NoCourierAvailable`, or a customer's `OrderCancellationRequested`) moves the
aggregate to `CANCELLED`; the process manager then dispatches the reversals for whatever was
acquired — **void** the payment hold + **release** the portions (+ unassign a courier if one
was set), each keyed by `orderId` and idempotent at the owning service. A void (not a refund)
is the correct reverse of a hold that was never captured.

Portion **contention** ("two people grab the last portions") is resolved inside the kitchen's
own database: an atomic conditional decrement (`available >= qty`) serialized by the row
lock, backed by `CHECK` invariants, so a portion is never oversold.

---

## What "CQRS + Event Sourcing" means here

The **order** has no mutable status row. Its source of truth is an **append-only event
stream** in EventStoreDB; the aggregate's current state is derived by **folding** the stream.
Writes and reads are fully separated (**`@nestjs/cqrs`** command and query buses): commands
append events, queries hit denormalized **MongoDB** read models projected from those events.
The cross-service saga is an **orchestrated** flow, but its conductor — the **process
manager** — keeps no state of its own: **the order's event stream *is* the saga state.**

```mermaid
flowchart TD
    Client([Client]) -->|REST /api/v1| GW[API gateway / BFF]
    Client -. WebSocket .- GW
    GW -->|gRPC| ORD["order-service<br/>aggregate + process manager + projector"]
    GW -->|gRPC| KIT[kitchen-service]
    GW -->|gRPC| RAT[ratings-service]
    ORD --- ESDB[(EventStoreDB write store)]
    ORD --- MONGO[(MongoDB read models)]
    KAFKA{{"Kafka — commands + result events"}}
    ORD <-. commands/results .-> KAFKA
    KIT <-. commands/results .-> KAFKA
    PAY[payment-service] <-. commands/results .-> KAFKA
    DIS[dispatch-service] <-. commands/results .-> KAFKA
    NOT[notifications-service] <-. events .-> KAFKA
    KIT --- KDB[(kitchen)]
    PAY --- PDB[(payment)]
    DIS --- DDB[(dispatch)]
    RAT --- RDB[(ratings)]
```

Solid arrows are synchronous **gRPC**; dashed arrows are asynchronous **Kafka**. What this
demonstrates:

- **Service per bounded context, database-per-service.** `gateway` (public edge, no DB),
  `order` (event-sourced aggregate + process manager + projector), `kitchen` (drops + portion
  inventory), `payment` (emulated), `dispatch` (emulated couriers), `ratings` (+ support),
  `notifications` (pure event reactor, no DB). **order-service has no PostgreSQL at all** — it
  is polyglot: **EventStoreDB** for writes, **MongoDB** for reads. The CRUD contexts each own
  a **PostgreSQL** database; references are by id, no cross-service joins.

- **The order is event-sourced; the reads are CQRS projections.** Commands append domain
  events (`OrderPlaced`, `PortionsReserved`, `PaymentAuthorized`, …) to the order's stream;
  the aggregate is rebuilt by replay. A catch-up subscription **projects** those events into a
  denormalized MongoDB document (status + history) that serves every read and the WebSocket
  tracking. The full order history is replayable and auditable — the reason event sourcing
  exists.

- **The process manager is driven by the stream, with no saga table.** It subscribes to the
  order's events and, for each one, decides the next command. Because the stream already
  records exactly how far the saga has progressed (and carries the participants'
  `reservationId` / `paymentId` / `assignmentId`), there is **no separate saga-state table** —
  the contrast with the orchestration sibling, whose conductor persisted one. Commands carry a
  deterministic id, so a re-decided or replayed command is deduped by the participant's inbox.

- **The event store replaces the outbox — in the order context only.** Appending to the stream
  is the single durable commit; catch-up subscriptions (with persisted checkpoints) deliver
  events reliably to the projector and the process manager, so order-service needs **no
  transactional outbox**. The CRUD participants *do* have a real dual-write (their PostgreSQL
  state **plus** a Kafka publish), so they keep the **transactional outbox + inbox**.

- **Read-your-writes under an eventually-consistent read model.** The synchronous contract
  requires that an order be readable immediately after `POST /orders`. The creating event is
  therefore **projected inline** on the write path (one idempotent projection routine, also
  driven by the subscription), so the immediate `GET` succeeds at `PLACED`; later status
  transitions remain eventually consistent — exactly as in the saga siblings.

- **gRPC is the synchronous edge leg.** The gateway composes reads (browse drops, order
  status) and issues place/cancel/rate over typed gRPC to order / kitchen / ratings. payment
  and dispatch are never read by the edge — they only take part in the saga over Kafka.

- **A shared contracts package.** The saga **commands** and **result events**, the Kafka
  topology, cross-service enums, and the `.proto` live in `packages/contracts` (pure TS). The
  order aggregate's own event shapes stay inside order-service — the only context that touches
  the event store.

---

## Key decisions & trade-offs (the honest part)

- **EventStoreDB for writes, MongoDB for reads, PostgreSQL for the CRUD contexts.** A purpose-
  built event store is the source of truth for the one aggregate with a genuinely interesting
  history (the order/saga spine); the read side is a denormalized projection tuned for queries.
  Polyglot persistence is a real industry pattern — and a real maintenance cost. The CRUD
  contexts are **not** event-sourced: portion contention is atomic and local, so event-sourcing
  them would be over-engineering.

- **The order's event stream is the saga state — no conductor table.** The orchestration
  sibling persisted a saga-state row; here the same information already lives in the stream, so
  the process manager only stores its subscription checkpoint. One source of truth, replayable.

- **The event store subsumes the outbox where there is no dual-write.** Reliable delivery in
  the order context comes from the stream + subscription checkpoints, not a transactional
  outbox; the outbox stays exactly where a dual-write actually exists — the CRUD participants.

- **Eventual consistency vs. a synchronous contract.** Projections are asynchronous, but
  `POST` + immediate `GET` must satisfy the frozen REST contract. Resolved by projecting the
  creating event inline (read-your-writes) while leaving the rest of the timeline eventually
  consistent.

- **Tracing is correlated through the event store.** A process manager reacting to a
  subscription runs outside the originating request's context, so the saga would otherwise
  fragment into disconnected traces. The W3C trace context is captured into **event metadata**
  on append and continued by the subscribers, so one placed order is **one** Jaeger trace
  spanning every service.

- **No Redis.** The only real contention (portion reservation) is an atomic update local to the
  kitchen; idempotency comes from the aggregate's optimistic concurrency and the participants'
  inboxes. Restraint over a speculative dependency.

- **Operational complexity is the honest price.** An event store, a read store, a broker, four
  relational databases, and seven processes run an order flow a single transaction could serve
  in a monolith. Event sourcing + CQRS earns its keep when replayability, audit, and an
  independent read model genuinely matter — here it is, to a large degree, **demonstrated for
  its own sake**, and saying so is part of the point.

The notable decisions are recorded as they were made in the project's decision log.

---

## Project structure

A **Turborepo + pnpm-workspaces** monorepo — `apps/*` are deployable services, `packages/*`
is shared code:

```
apps/
├── gateway/               # public REST edge / BFF — contract, auth, gRPC composition, WebSocket tracking
├── order-service/         # event-sourced Order aggregate + CQRS handlers + process-manager saga + projector · EventStoreDB (write) + MongoDB (read)
├── kitchen-service/       # kitchens/drops/dishes + portion inventory (contention); drop reads (gRPC) · DB: kitchen
├── payment-service/       # emulated authorize/capture/void (idempotent by order) · DB: payment
├── dispatch-service/      # emulated gig-courier assignment + delivery · DB: dispatch
├── ratings-service/       # ratings on completed orders + support tickets · DB: ratings
└── notifications-service/ # pure domain-event reactor (logs) — no database
packages/
├── contracts/             # saga commands + result events + Kafka topology + cross-service enums + .proto — pure TS
├── messaging/             # transactional outbox relay + inbox guard over injectable ports (the CRUD participants)
├── telemetry/             # OpenTelemetry bootstrap (NodeSDK + auto-instrumentations + OTLP → Jaeger)
├── eslint-config/         # shared flat ESLint config
└── typescript-config/     # shared tsconfig presets
e2e/                       # distributed black-box e2e against the running stack (incl. WebSocket tracking)
scripts/kafka-init.mjs     # provisions the Kafka topics from @hotdrop/contracts
```

The CRUD services own their Prisma schema and migrations under `apps/<service>/prisma/`, with
cross-service references by id (no foreign keys across databases). order-service has no Prisma.

---

## Tech stack

TypeScript · NestJS 11 · **`@nestjs/cqrs`** (command/query buses) · **EventStoreDB** (order
event store) · **MongoDB** (read models) · Prisma 7 + **PostgreSQL** (CRUD contexts) ·
**Turborepo + pnpm workspaces** · **Kafka (KRaft)** (`@nestjs/microservices`) · **gRPC** ·
**transactional outbox/inbox** · **OpenTelemetry + Jaeger** · **WebSockets** (socket.io) ·
Docker Compose · Vitest · ESLint (flat) + Prettier.

---

## Getting started

Requires Node 24 (see `.nvmrc`), pnpm 11, and Docker.

```bash
cp .env.example .env        # local config (offset ports — see the table below)
docker compose up -d        # PostgreSQL (CRUD) + EventStoreDB + MongoDB + Kafka (KRaft) + Jaeger
pnpm install
pnpm build                  # build the shared packages (contracts/messaging/telemetry)
pnpm db:migrate             # apply each CRUD service's migrations to its own database
pnpm kafka:init             # create the Kafka topics (consumers need them up front)
pnpm db:seed                # load demo kitchens + live drops
pnpm dev                    # run every service in watch — gateway on http://localhost:4200
```

> On Apple Silicon the EventStoreDB image runs under emulation (amd64); it works, just a
> little slower to start.

| Surface | URL | Notes |
|---|---|---|
| **Gateway API** | http://localhost:4200/api/v1 | send header `X-User-Id: <any id>` |
| **Swagger UI** | http://localhost:4200/docs | OpenAPI spec at `/docs-json` (conforms to `docs/openapi.json`) |
| **Jaeger** (tracing) | http://localhost:16688 | service `hotdrop-gateway` / `hotdrop-order` → open a trace to see the whole saga |
| **EventStoreDB** | http://localhost:2114 | order event streams (`order-<id>`) |
| **MongoDB** | `localhost:27018` | `hotdrop_read` — order read models + projector checkpoints |
| **Kafka** | `localhost:9094` | KRaft single-node; topics created by `pnpm kafka:init` |
| **PostgreSQL** | `localhost:5452` | `hotdrop` / `dev`, one database per CRUD service |
| Health probes | `http://localhost:<4200–4206>/api/health` | gateway 4200, order 4201, kitchen 4202, payment 4203, dispatch 4204, ratings 4205, notifications 4206 |

> The Docker ports are offset so this repo can run alongside its sibling implementations
> without a clash.

### Trying it out

Authenticated routes accept an emulated identity via the `X-User-Id` header, resolved at the
gateway. The seed loads two live drops you can order:

| Drop id | Kitchen | Portions | Price / portion |
|---|---|---|---|
| `drop-tonkotsu` | Ramen Lab | 20 | 1500¢ |
| `drop-al-pastor` | Taco Cartel | 12 | 1500¢ (tacos + horchata) |

```bash
curl localhost:4200/api/v1/drops                                   # browse live drops (public)

curl -X POST localhost:4200/api/v1/orders \
  -H 'Content-Type: application/json' -H 'X-User-Id: alice' \
  -d '{"deliveryAddress":"1 Main St","lines":[{"dropId":"drop-tonkotsu","qty":2}]}'

curl localhost:4200/api/v1/orders/<orderId> -H 'X-User-Id: alice'  # track to COMPLETED
```

Then open **Jaeger** and view that order as a single trace across all services. For live
updates, connect a socket.io client to `http://localhost:4200`, emit `track` with
`{ orderId }`, and listen for `status` events.

A ready-made **Bruno collection** in [`/bruno`](bruno) walks the whole vertical flow
(browse → place → track → rate → support) against the gateway; it is **stateful** (one
order), so the easiest way is Bruno's **Run** (collection runner). Re-send *Track order* until
`COMPLETED` before rating. `pnpm db:seed` resets the demo data for a clean slate.

To watch a **compensation**, set `PAYMENT_FAILURE_RATE=1` (or `COURIER_DECLINE_RATE=1`, or
`KITCHEN_REJECT_RATE=1`) in `.env`, restart, and place an order: the order ends `CANCELLED`
and the reserved portions are released back into inventory.

---

## API contract

The Orchestration Saga sibling **freezes** the canonical REST contract for the cluster; this
edition **conforms** to it, exposed by the **gateway**. The machine-readable artifact is
committed at [`docs/openapi.json`](docs/openapi.json); an e2e test builds the gateway's live
`/docs-json` and verifies it matches **exactly** (same paths, operations, and DTO schemas —
zero drift). Conventions: global prefix `/api` with URI versioning (`/api/v1/...`);
`/api/health` is version-neutral; money is integer cents; timestamps are ISO 8601; one error
shape `{ statusCode, error, message, path, timestamp }`.

| Area | Endpoints |
|---|---|
| Drops | `GET /drops` · `GET /drops/:dropId` · `GET /drops/:dropId/ratings` |
| Orders | `POST /orders` · `GET /orders` · `GET /orders/:orderId` · `POST /orders/:orderId/cancel` |
| Ratings | `POST /orders/:orderId/ratings` |
| Support | `POST /support` |

Reads are eventually consistent (CQRS projections); `POST /orders` plus an immediate `GET`
holds via inline projection of the creating event. Real-time order tracking is over
**WebSockets** (outside the REST contract).

---

## Emulated boundaries

Peripheral mechanisms that are not the subject of the demo are **working proxies that emulate
behavior**, not dead stubs — swapping a fake for a real implementation is local to the owning
service:

- **Auth** (at the gateway) — accepts an `X-User-Id` header as the customer identity and
  forwards it downstream. No passwords, OTP, or sessions.
- **Payment** (`payment-service`) — authorize / capture / void with simulated latency and a
  configurable decline rate (`PAYMENT_FAILURE_RATE`), idempotent by order.
- **Kitchen accept** (`kitchen-service`) — accepts by default; a configurable rejection rate
  (`KITCHEN_REJECT_RATE`) exercises the chef-reject compensation after payment.
- **Dispatch** (`dispatch-service`) — offers the order to candidate couriers with a
  configurable decline rate (`COURIER_DECLINE_RATE`); exhausting candidates yields
  `NoCourierAvailable`. Delivery auto-completes after a short delay.
- **Notifications** (`notifications-service`) — logs the "delivery" instead of sending.

---

## Testing

```bash
pnpm test        # unit + contract conformance
pnpm test:e2e    # distributed end-to-end against a running stack
```

- **Unit, framework-free** — the outbox relay and inbox guard (`packages/messaging`),
  exercised with in-memory fakes.
- **Contract conformance** (gateway e2e) — builds the gateway's `/docs-json` and asserts
  **exact** equality with the frozen `openapi.json` (routes, schema names, per-schema
  property sets).
- **Distributed end-to-end** (`e2e/`, black-box against the running stack) — the happy path
  through the gateway → all services to `COMPLETED` and a rating; the deterministic sold-out
  **REJECTED**; the auth (`401`) and validation (`400`) guards; and **WebSocket** tracking
  (status changes stream up to `COMPLETED`).

---

## Author

Vadim Stepanov — fullstack engineer.

- GitHub: [@vadim-stepanov](https://github.com/vadim-stepanov)
- LinkedIn: [linkedin.com/in/vadim-stepanov-98936150/](https://www.linkedin.com/in/vadim-stepanov-98936150/)
- Email: vadim.stepanov.mailbox@gmail.com

## License

MIT.
