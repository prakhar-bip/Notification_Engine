# High-Throughput Notification Engine

A production-grade notification system built with **Java 17**, **Spring Boot 3**, **Apache Kafka**, **MySQL**, and **Redis**. Designed to reliably deliver **50,000+ notifications per hour** across Email, SMS, and Push channels — the kind of system that powers real-world fintech apps like Razorpay, Juspay, and Groww.

---

## Table of Contents

- [What Does This Project Do?](#what-does-this-project-do)
- [Tech Stack — Why Each Tool?](#tech-stack--why-each-tool)
- [How It Works — Architecture](#how-it-works--architecture)
- [Core Concepts Explained](#core-concepts-explained)
- [Project Structure](#project-structure)
- [Quick Start (Local Docker)](#quick-start)
- [Free-Tier Cloud Deployment](#free-tier-cloud-deployment)
- [API Reference](#api-reference)
- [Monitoring](#monitoring)
- [Resume-Ready Bullets](#resume-ready-bullets)

---

## What Does This Project Do?

Imagine you're building an app like a banking or e-commerce platform. When a user signs up, completes a payment, or requests an OTP, your system needs to send them a notification — fast, reliably, and without duplicates.

This engine handles all of that:

- A user triggers an action (e.g., payment success)
- Your app calls this engine's REST API
- The engine queues the notification, processes it, and delivers it via the right channel (Email / SMS / Push)
- If delivery fails, it retries automatically with increasing delays
- Every step is tracked and logged so you can always know the state of any notification

---

## Tech Stack — Why Each Tool?

| Tool | What It Is | Why We Use It Here |
|------|-----------|-------------------|
| **Java 17 + Spring Boot 3.2** | Core backend language & framework | Powers REST ingestion, JPA persistence, scheduling, Actuator, and embedded control-center UI |
| **Apache Kafka (Spring Kafka)** | Distributed event streaming platform | Decouples API ingestion from delivery via priority-tiered topics (`high-priority`, `low-priority`, `dlq`) |
| **MySQL 8 / Spring Data JPA (Hibernate)** | Relational database & ORM | Stores notifications, templates, opt-out suppressions, and full state-transition audit logs |
| **Redis 7 (Spring Data Redis)** | In-memory key-value & ZSET store | Powers atomic `SETNX` idempotency locks, ZSET sliding-window rate limiting, suppression negative caching, and status caching |
| **Micrometer + Prometheus** | Observability & metrics registry | Exposes custom throughput, failure, retry, rate-limit, and DLQ metrics at `/actuator/prometheus` |
| **Docker & Render Blueprint** | Containerization & cloud PaaS config | Multi-stage Alpine image tuned for 512 MB free-tier containers (`render.yaml`, `cloud` & `demo` profiles) |
| **HTML5 / CSS3 / Vanilla JS** | Zero-build Admin Dashboard SPA | Serves live metrics, opt-out manager, state-machine audit viewer, DLQ reprocessor, and 1-click proof tester |

---

## How It Works — Architecture

Here is the full flow from API call to notification delivery:

```
┌──────────────┐     ┌─────────────────────────────────────────────────────────────┐
│  REST API    │     │                    KAFKA CLUSTER                            │
│              │     │  ┌──────────────────────┐  ┌──────────────────────┐         │
│ POST /send   │────▶│  │ HIGH-PRIORITY TOPIC  │  │  LOW-PRIORITY TOPIC  │         │
│ POST /batch  │     │  │ (6 partitions)       │  │  (3 partitions)      │         │
└──────┬───────┘     │  └──────────┬───────────┘  └──────────┬───────────┘         │
       │             │             │                         │                     │
       │             │  ┌──────────▼───────────┐  ┌──────────▼───────────┐         │
       │             │  │ 6 Consumer Threads   │  │ 3 Consumer Threads   │         │
       │             │  └──────────┬───────────┘  └──────────┬───────────┘         │
       │             │             │                         │                     │
       │             │             └────────┬────────────────┘                     │
       │             │                      │                                      │
       │             │  ┌───────────────────▼──────────────────┐                   │
       │             │  │         PROCESSING PIPELINE          │                   │
       │             │  │  1. Idempotency Check (Redis)        │                   │
       │             │  │  2. Status: QUEUED → DISPATCHED      │                   │
       │             │  │  3. Channel Dispatch (Email/SMS/Push) │                  │
       │             │  │  4. Status: DISPATCHED → DELIVERED   │                   │
       │             │  └──────────┬──────────┬────────────────┘                   │
       │             │             │          │                                     │
       │             │          Success     Failure                                │
       │             │             │          │                                     │
       │             │             │   ┌──────▼──────────────┐                     │
       │             │             │   │ Exponential Backoff │                     │
       │             │             │   │ retry < max? ──Yes──│──▶ Re-queue         │
       │             │             │   │       │             │                     │
       │             │             │   │      No             │                     │
       │             │             │   │       │             │                     │
       │             │             │   │  ┌────▼────────┐    │                     │
       │             │             │   │  │  DLQ TOPIC  │    │                     │
       │             │             │   │  └─────────────┘    │                     │
       │             │             │   └─────────────────────┘                     │
       │             └─────────────────────────────────────────────────────────────┘
       │
  ┌────▼─────┐    ┌──────────┐
  │  MySQL   │    │  Redis   │
  │          │    │          │
  │ • Notifs │    │ • Idemp  │
  │ • Audit  │    │   keys   │
  │ • Tmpls  │    │ • Status │
  └──────────┘    │   cache  │
                  └──────────┘
```

### Step-by-step walkthrough

1. **Your app calls the REST API** — e.g., `POST /api/v1/notifications` with the user's details and what kind of notification to send.
2. **The API saves the notification to MySQL** and publishes a message (event) to a Kafka topic based on priority.
3. **Kafka consumers pick up the message** — high-priority notifications get more consumer threads (6 vs 3) so they're processed faster.
4. **Before processing**, Redis is checked to ensure this exact notification hasn't already been processed (idempotency check — prevents duplicates).
5. **The notification is dispatched** via the appropriate channel (Email, SMS, or Push).
6. **On success**, the status is updated to `DELIVERED` in MySQL and cached in Redis.
7. **On failure**, the retry system kicks in with exponential backoff. After max retries, it goes to the Dead Letter Queue (DLQ) for manual review.

---

## Core Concepts Explained

### 1. Why Kafka? (And What Is It?)

Kafka is a message queue — think of it as a post office between your API and your processing workers.

Without Kafka, if 10,000 users trigger notifications at the same time, your service would be overwhelmed. With Kafka, notifications are placed into a queue and workers consume them at a controlled pace.

This project uses **two separate topics** (queues):
- `HIGH-PRIORITY` — OTPs, payment alerts → 6 worker threads
- `LOW-PRIORITY` — promotions, newsletters → 3 worker threads

This ensures urgent notifications never get stuck behind bulk marketing messages.

**Partitions** split a topic across multiple workers. More partitions = more parallel processing = higher throughput.

---

### 2. Idempotency — Preventing Duplicate Notifications

**Idempotency** means: "no matter how many times you trigger the same action, the result happens only once."

Why does this matter? Kafka can sometimes redeliver a message (e.g., after a crash). Without protection, a user could receive the same OTP twice.

How this project solves it:
1. Every notification request includes a unique `idempotencyKey` (you generate this — e.g., `"otp-user-42-1711234567"`)
2. Before processing, we do a `SETNX` (Set if Not eXists) in Redis — this atomically claims the key
3. If claimed successfully → process the notification
4. If the key already exists → skip (it was already processed)
5. On failure → release the key so a retry can re-claim it

```
Request with idempotencyKey: "otp-user-42-001"
        │
        ▼
Redis: SETNX "otp-user-42-001" →
        ├── Got it (key was free)  → process notification
        └── Already exists        → skip, return existing result
```

---

### 3. Exponential Backoff + Dead Letter Queue (DLQ)

When a notification fails (e.g., email provider is down), we don't retry immediately — that would hammer an already-struggling service. Instead, we wait progressively longer between retries:

```
Attempt 1: wait  1 second,  try again
Attempt 2: wait  2 seconds, try again
Attempt 3: wait  4 seconds, try again
Attempt 4: wait  8 seconds, try again
Attempt 5: wait 16 seconds, try again
           ↓
        Still failing → send to DLQ (Dead Letter Queue)
```

The **Dead Letter Queue** is a special Kafka topic that holds notifications that have exhausted all retries. An engineer can review these, fix the underlying issue, and manually reprocess them.

You can tune retry behavior in `application.yml`:

```yaml
notification:
  retry:
    max-attempts: 5
    initial-interval-ms: 1000
    multiplier: 2.0
    max-interval-ms: 60000
```

---

### 4. Delivery Status State Machine

Every notification moves through a defined set of states. Think of it like a package tracking system:

```
QUEUED ──→ DISPATCHED ──→ DELIVERED
  │              │
  └──────────────└──→ FAILED ──→ QUEUED (retry / DLQ reprocess)
```

| Status | Meaning |
|--------|---------|
| `QUEUED` | Notification received, waiting to be processed |
| `DISPATCHED` | Sent to the channel provider (e.g., email gateway) |
| `DELIVERED` | Confirmed delivery |
| `FAILED` | All retry attempts exhausted |

Every state transition is:
- **Validated** — you can't jump from `QUEUED` directly to `DELIVERED`
- **Persisted** in MySQL
- **Audit-logged** — you get a full history of every transition
- **Cached** in Redis — so status lookups are fast (< 50ms)

---

### 5. Template Engine

Instead of hardcoding messages, templates let you define reusable content with dynamic placeholders:

```
Template: "Hello {{userName}}, your OTP for {{appName}} is {{otp}}."
Params:   { "userName": "Rahul", "appName": "FinanceApp", "otp": "482913" }
Result:   "Hello Rahul, your OTP for FinanceApp is 482913."
```

Pre-seeded templates included:

| Template Code | Channel | Purpose |
|---------------|---------|---------|
| `WELCOME_EMAIL` | EMAIL | User onboarding |
| `OTP_SMS` | SMS | One-time passwords |
| `ORDER_CONFIRMATION_EMAIL` | EMAIL | Order receipts |
| `PAYMENT_SUCCESS_PUSH` | PUSH | Payment confirmations |
| `PASSWORD_RESET_EMAIL` | EMAIL | Password reset flow |
| `LOW_BALANCE_SMS` | SMS | Balance alerts |
| `PROMO_PUSH` | PUSH | Promotional notifications |

---

### 6. This Project vs. A Basic Notification System

| Feature | Basic Project | This Project |
|---------|--------------|--------------|
| Kafka usage | Single topic, single consumer | Priority-tiered topics with separate thread pools |
| Deduplication | None | Redis-backed idempotency keys |
| Retry | Basic retry or none | Exponential backoff + Dead Letter Queue |
| Status tracking | Boolean flag | Full state machine with audit trail |
| Read latency | Direct DB query | Redis cache layer (< 50ms) |
| Content | Hardcoded strings | Template engine with `{{placeholder}}` syntax |
| Channels | Single channel | Multi-channel fanout (Email / SMS / Push) |
| Metrics | None | Prometheus + Micrometer |

---

## Project Structure

```
Notification_Engine/
├── docker-compose.yml              # Starts Kafka, Zookeeper, MySQL, Redis, App
├── Dockerfile                      # Multi-stage Alpine build tuned for 512MB containers
├── render.yaml                     # Render free-tier deployment blueprint
├── .env.cloud.example              # Env template for Aiven Kafka/MySQL + Upstash Redis
├── DEPLOYMENT_FREE_TIER.md         # Step-by-step $0 cloud deployment guide
├── pom.xml                         # Maven dependencies & Java 17/25 build config
├── load-test.sh                    # Load test & idempotency verification script
└── src/
    ├── main/
    │   ├── java/com/notificationengine/
    │   │   ├── NotificationEngineApplication.java
    │   │   ├── config/
    │   │   │   ├── KafkaConfig.java             # Kafka producer/consumer/SSL & topic setup
    │   │   │   ├── RedisConfig.java             # Jackson JavaTime Redis serializer config
    │   │   │   └── TemplateSeeder.java          # Idempotent template & demo data seeder
    │   │   ├── controller/
    │   │   │   ├── NotificationController.java  # Ingestion, stats, recent, templates APIs
    │   │   │   ├── SuppressionController.java   # Opt-out management APIs
    │   │   │   └── AdminController.java         # Health, audit trail & DLQ reprocess APIs
    │   │   ├── queue/
    │   │   │   ├── NotificationEventBus.java    # Queue abstraction
    │   │   │   ├── KafkaEventBus.java           # Apache Kafka transport
    │   │   │   └── InMemoryEventBus.java        # Priority-tiered standalone mode transport
    │   │   ├── service/
    │   │   │   ├── NotificationService.java     # Validation, template render, persist, publish
    │   │   │   ├── NotificationProcessor.java   # Core async delivery pipeline
    │   │   │   ├── DeliveryStatusService.java   # State machine + Redis cache + audit log
    │   │   │   ├── IdempotencyService.java      # Redis SETNX lock + fallback deduplication
    │   │   │   ├── SuppressionService.java      # Opt-out cache-aside + negative caching
    │   │   │   ├── RateLimiterService.java      # Redis ZSET sliding-window rate limiter
    │   │   │   ├── TemplateEngine.java          # Resolves {{placeholder}} syntax
    │   │   │   └── channel/                     # Strategy Pattern channel dispatchers
    │   │   ├── kafka/                           # Kafka producer & priority consumers
    │   │   ├── retry/                           # Exponential backoff scheduler & DLQ routing
    │   │   ├── model/                           # JPA entities, enums, DTOs
    │   │   ├── repository/                      # Spring Data JPA repositories
    │   │   └── exception/                       # Global exception handler
    │   └── resources/
    │       ├── application.yml                  # Base / Docker configuration
    │       ├── application-cloud.yml            # Free-tier external Kafka/MySQL/Redis profile
    │       ├── application-demo.yml             # Standalone single-container demo profile
    │       ├── schema.sql                       # MySQL schema & seed templates
    │       └── static/                          # Admin Control Center SPA (HTML/CSS/JS)
    └── test/
        └── java/com/notificationengine/         # Unit & Spring Boot integration tests
```

---

## Quick Start

### Prerequisites

Make sure you have the following installed:

- **Docker Desktop** — [download here](https://www.docker.com/products/docker-desktop) — runs Kafka, MySQL, and Redis in containers
- **Java 17+** — only needed if you want to run or modify the code locally without Docker
- **Maven 3.8+** — only needed for local development

> **New to Docker?** Docker lets you run services (like databases) in isolated containers without installing them directly on your machine. `docker-compose` orchestrates multiple containers together.

---

### Step 1 — Clone the repository

```bash
git clone https://github.com/prakhar-bip/Notification_Engine.git
cd Notification_Engine
```

---

### Step 2 — Start all services

This single command builds the Java app and starts everything (Kafka, MySQL, Redis, and the app itself):

```bash
docker-compose up --build -d
```

- `--build` — builds the Java app Docker image
- `-d` — runs everything in the background (detached mode)

Verify all containers are running:

```bash
docker-compose ps
```

You should see all services with status `Up`.

---

### Step 3 — Wait ~30 seconds, then check health

Kafka and MySQL take a moment to initialize. Once ready:

```bash
curl http://localhost:8080/api/v1/admin/health
```

You should get a `200 OK` response.

---

### Step 4 — Send your first notification

```bash
curl -X POST http://localhost:8080/api/v1/notifications \
  -H "Content-Type: application/json" \
  -d '{
    "idempotencyKey": "welcome-user-42-001",
    "userId": "user-42",
    "channel": "EMAIL",
    "priority": "HIGH",
    "templateCode": "WELCOME_EMAIL",
    "templateParams": {
      "userName": "Rahul",
      "appName": "FinanceApp"
    },
    "recipient": "rahul@example.com"
  }'
```

**What each field means:**

| Field | Description |
|-------|-------------|
| `idempotencyKey` | A unique ID you generate to prevent duplicate sends |
| `userId` | The user this notification belongs to |
| `channel` | Delivery method: `EMAIL`, `SMS`, or `PUSH` |
| `priority` | `HIGH` (urgent, like OTPs) or `LOW` (promotions) |
| `templateCode` | Which pre-defined template to use |
| `templateParams` | Values to fill in the template placeholders |
| `recipient` | Email address, phone number, or device token |

---

### Step 5 — Check delivery status

```bash
# By notification ID
curl http://localhost:8080/api/v1/notifications/1

# By the idempotency key you used
curl http://localhost:8080/api/v1/notifications/key/welcome-user-42-001

# Full audit trail — every status change with timestamps
curl http://localhost:8080/api/v1/admin/audit/1
```

---

### Step 6 — Run a load test

```bash
chmod +x load-test.sh
./load-test.sh 500   # Fires 500 notifications and measures throughput
```

---

## API Reference

### Send a Single Notification

```
POST /api/v1/notifications
```

**With a template:**
```json
{
  "idempotencyKey": "unique-key-123",
  "userId": "user-42",
  "channel": "EMAIL",
  "priority": "HIGH",
  "templateCode": "WELCOME_EMAIL",
  "templateParams": { "userName": "Rahul", "appName": "MyApp" },
  "recipient": "rahul@example.com",
  "metadata": { "source": "signup-flow" }
}
```

**With a raw message body (no template):**
```json
{
  "idempotencyKey": "raw-notif-001",
  "userId": "user-42",
  "channel": "SMS",
  "priority": "HIGH",
  "body": "Your OTP is 482913",
  "recipient": "+919876543210"
}
```

---

### Send a Batch

```
POST /api/v1/notifications/batch
```

```json
{
  "notifications": [
    { "idempotencyKey": "key-1", "userId": "user-1", "channel": "EMAIL", "..." },
    { "idempotencyKey": "key-2", "userId": "user-2", "channel": "SMS",   "..." }
  ]
}
```

---

### Get Notification Status

```
GET /api/v1/notifications/{id}
GET /api/v1/notifications/key/{idempotencyKey}
```

---

### List Notifications for a User

```
GET /api/v1/notifications/user/{userId}?page=0&size=20
```

---

### Recent Notifications, Templates & System Stats

```
GET /api/v1/notifications/recent?limit=15
GET /api/v1/notifications/templates
GET /api/v1/notifications/stats
```

---

### User Opt-Out Suppressions

```
GET    /api/v1/suppressions
POST   /api/v1/suppressions
DELETE /api/v1/suppressions?userId=user-42&channel=EMAIL
```

---

### Full Audit Trail & Manual DLQ Reprocessing

```
GET  /api/v1/admin/audit/{notificationId}
POST /api/v1/admin/notifications/{notificationId}/reprocess?recipient=fixed@example.com
GET  /api/v1/admin/health
```

Returns every status transition with timestamps and allows manual reprocessing of `FAILED` notifications from the DLQ.

---

### Prometheus Metrics

```
GET /actuator/prometheus
```

---

## Free-Tier Cloud Deployment

This project is pre-configured for **$0/month free-tier cloud deployment** (no credit card required) via `render.yaml`, `Dockerfile`, and Spring profiles:

- **1-Click Demo Mode (`SPRING_PROFILES_ACTIVE=demo`)**: Runs inside a single 512 MB Render container using embedded H2 (MySQL mode), priority-tiered async executor pools, and in-memory fallback caching — stays live permanently with zero expiring database trials.
- **Full Distributed Cloud Mode (`SPRING_PROFILES_ACTIVE=cloud`)**: Connects to **Aiven Free Apache Kafka** (SSL/PEM, 2-partition cap), **Aiven Free MySQL** / **TiDB Cloud Serverless**, and **Upstash Free Redis** (`rediss://`), or runs full `docker-compose` on an **Oracle Cloud Always Free** VM.

See the complete step-by-step instructions in [DEPLOYMENT_FREE_TIER.md](DEPLOYMENT_FREE_TIER.md).

---

## Monitoring

The following metrics are exposed at `GET /actuator/prometheus` and can be visualized with a Grafana dashboard:

| Metric | What It Measures |
|--------|-----------------|
| `notification.received` | Total notifications accepted by the API |
| `notification.kafka.published` | Events successfully published to the queue |
| `notification.consumer.processed` | Notifications successfully delivered |
| `notification.consumer.skipped` | Duplicates blocked by idempotency check |
| `notification.consumer.suppressed` | Notifications blocked by user opt-out list |
| `notification.consumer.ratelimited` | Notifications throttled by sliding-window rate limiter |
| `notification.dispatch.success` | Successful deliveries, per channel |
| `notification.dispatch.failure` | Failed deliveries, per channel |
| `notification.dispatch.duration` | Delivery latency timer, per channel |
| `notification.retry.count` | Number of exponential-backoff retry attempts |
| `notification.dlq.count` | Notifications routed to the Dead Letter Queue |

---

## Resume-Ready Bullets

- Engineered a **high-throughput, event-driven notification engine** in **Java 17** and **Spring Boot 3** supporting Email, SMS, and Push delivery via priority-tiered **Apache Kafka** topics (`high-priority`, `low-priority`, `dlq`) with configurable partition-matched consumer concurrency.
- Implemented **Redis-backed distributed idempotency** (`SETNX` short processing lock + 24h completion TTL) and **DB state guards** to guarantee zero duplicate deliveries across Kafka consumer redeliveries.
- Built a **Redis Sorted Set (ZSET) sliding-window rate limiter** with fail-open resilience and a **cache-aside user suppression service** with negative lookup caching to prevent cache penetration.
- Designed a validated **delivery state machine** (`QUEUED → DISPATCHED → DELIVERED / FAILED / SUPPRESSED / RATE_LIMITED`) with **MySQL** persistence, full **audit trail logging**, **exponential backoff retries**, and manual **DLQ reprocessing** APIs.
- Instrumented custom **Micrometer + Prometheus** observability metrics, built an interactive **Control Center dashboard** for live system verification, and containerized the service for zero-cost cloud deployment.

---

## License

MIT
