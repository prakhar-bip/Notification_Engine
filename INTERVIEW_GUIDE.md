# SDE Interview Preparation Guide

This guide is designed for **junior SDEs / Freshers** to help you confidently explain the architecture and design decisions of this Notification Engine project in technical interviews.

---

## 1. Architectural Walkthrough (The elevator pitch)

When an interviewer asks: *"Tell me about the architecture of your project,"* use this response:

> "I built a high-throughput, event-driven notification engine that reliably handles SMS, Email, and Push notifications. 
> The core architecture decouples the ingestion API from the heavy delivery logic using **Apache Kafka**. When a client triggers a notification request:
> 1. The REST API validates the request, saves it in a **MySQL** database with a state of `QUEUED`, and returns a `202 Accepted` response immediately (reducing API latency to < 20ms).
> 2. It publishes the event to a specific **Kafka topic** based on priority.
> 3. **Kafka consumers** process the message asynchronously. To guarantee safety, we use **Redis** to check for duplicate requests (idempotency).
> 4. We dispatch the message via the appropriate channel, handle failures with **exponential backoff**, and route permanently failed messages to a **Dead Letter Queue (DLQ)**."

---

## 2. Key System Design Concepts

### Q1: Why did you use a Message Queue (Kafka) instead of direct HTTP calls?
*   **Decoupling & Low Latency:** Sending an email or SMS can take up to 2 seconds because of external gateway latency. If we called the gateway synchronously inside the HTTP request, the client would have to wait. Decoupling ensures the API responds in milliseconds.
*   **Load Leveling (Throttling):** If our application gets a traffic spike (e.g., a Black Friday sale triggering 10,000 requests per second), direct HTTP calls would crash our servers or get rate-limited by gateways. Kafka acts as a buffer—we write requests to the queue instantly, and the consumers pull them at a safe, controlled pace.
*   **Priority Tiering:** We use two separate topics: `notifications.high-priority` (for OTPs/payment alerts) and `notifications.low-priority` (for promotions). By allocating more thread workers to the high-priority topic, we guarantee that urgent notifications are never blocked by promotional messages.

---

### Q2: What is Idempotency, and how did you implement it?
*   **Definition:** Idempotency means that performing an operation multiple times has the exact same result as performing it once. (e.g., sending an OTP once vs twice).
*   **The Problem:** Kafka guarantees **at-least-once delivery**, which means network hiccups can sometimes cause a message to be redelivered. Without protection, the user would receive duplicate emails or SMS messages.
*   **Our Solution:** 
    1.  Clients pass a unique `idempotencyKey` with every request.
    2.  When a consumer picks up a message, it attempts to acquire a lock in Redis using an atomic `SETNX` operation: `setIfAbsent(key, "processing", 5_minutes)`.
    3.  If the lock is acquired, we proceed. If it's already there, we skip it as a duplicate.
    4.  **Crash Resilience:** We use a short TTL (**5 minutes**) during active processing. If the worker crashes mid-flight, the lock expires automatically, allowing redelivered messages to be retried.
    5.  **Long-Term Dedup:** Once successfully sent, we overwrite the key with the `notificationId` and set a **24-hour TTL** to block duplicate requests from clients.

---

### Q3: How do you handle delivery failures?
*   **Exponential Backoff:** Retrying immediately after a failure (e.g., when SendGrid is down) is counterproductive and hammers the failing service. Instead, we wait progressively longer: 1s, 2s, 4s, 8s, up to a maximum cap (60s).
*   **Dead Letter Queue (DLQ):** After exhausting 5 retry attempts, we transition the notification status to `FAILED` in the database, and publish the event to `notifications.dlq`. This isolates toxic or broken messages and allows administrators to manually inspect and trigger reprocessing once the external issue is resolved.

---

### Q4: Explain the Design Patterns you used.
*   **Strategy Pattern:** We use the Strategy Pattern to route notifications to the correct channel. All channel dispatchers (`EmailDispatcher`, `SmsDispatcher`, `PushDispatcher`) implement a common `ChannelDispatcher` interface. At startup, the `ChannelRouter` dynamically maps these dispatchers into an `EnumMap`. This satisfies the **Open/Closed Principle**—we can add a new channel (like WhatsApp) by creating a new class without modifying any router logic.
*   **State Machine:** We enforce strict state transitions using an Enum state machine (`QUEUED` ➔ `DISPATCHED` ➔ `DELIVERED`/`FAILED`). Every transition is validated, persisted in MySQL, and logged in an audit table.

---

### Q5: What database optimizations did you perform?
*   **Primary Key Indexes:** Lookups by ID are fast because InnoDB tables are clustered around the primary key.
*   **Foreign Keys with Cascade Deletes:** We link the `delivery_audit_log` to the `notifications` table using a foreign key with `ON DELETE CASCADE`. This ensures database referential integrity—deleting a notification automatically cleans up its audit logs.
*   **Index Overhead Management:** We ensured that the `idempotency_key` only has one unique index. We avoided creating a redundant secondary index on it since unique columns automatically create indexes in MySQL.
*   **Composite Indexing:** We added index combinations like `idx_channel_status (channel, status)` to speed up aggregated queries and dashboard calculations.

---

### Q6: Can you tell us about a feature you designed and implemented yourself in this codebase?
*   **The Feature:** **Suppression List (User Channel Opt-Outs)**.
*   **The Goal:** Real-world systems must respect user opt-out preferences (e.g., unsubscribing from SMS marketing or Email campaigns).
*   **How I Implemented It:**
    1.  **Database & Entity Design:** Created a `suppressions` table with a composite unique key `(user_id, channel)`. This strictly enforces that a user can only have one opt-out entry per channel.
    2.  **REST API:** Created `POST` and `DELETE` endpoints under `/api/v1/suppressions` to allow users to opt-out or opt-in back.
    3.  **Advanced Caching Strategy (Cache-Aside + Negative Lookup Caching):** Running DB queries for every single notification in a high-throughput pipeline would slow down our system. I implemented Redis caching with a key format of `suppress:{userId}:{channel}`:
        *   If the user is opted out, Redis stores `"true"`.
        *   If the user is NOT opted out, Redis stores `"false"`.
        *   Caching the `"false"` values (negative lookup caching) is an advanced SDE practice to prevent **Cache Penetration** (preventing database queries when querying for non-suppressed users).
    4.  **Consumer Integration:** Integrated this check inside the Kafka consumer thread before dispatching. If a user is suppressed, the message status is updated to `SUPPRESSED` (a terminal state in our state machine) and acknowledged immediately without calling external dispatchers.

---

### Q7: Can you tell us about another feature you designed and implemented?
*   **The Feature:** **Per-User Channel Rate Limiting (Anti-Spam Throttling)**.
*   **The Goal:** Prevent notification systems from spamming users with too many messages in a short timeframe (e.g. limiting SMS to 2 per minute).
*   **How I Implemented It:**
    1.  **Sliding Window Rate Limiter:** I implemented a sliding window rate limiting algorithm using **Redis Sorted Sets (ZSETs)**. Sorted sets are ideal for this because they allow storing timestamps as both the value and the score, allowing us to query and clean up precise time ranges.
    2.  **Algorithmic Logic:**
        *   When a notification arrives, we get the current epoch time in milliseconds.
        *   We remove elements from the ZSET with scores older than the sliding window boundary: `ZREMRANGEBYSCORE key 0 windowStart`.
        *   We fetch the remaining element count via `ZCARD key`. If it exceeds the limit (e.g., 2), the request is rejected.
        *   Otherwise, we add the current timestamp: `ZADD key timestamp timestamp` and reset the key expiration to match the window duration.
    3.  **Resilience & Fail-Open Strategy:** If Redis experiences downtime, we wrap the rate limiter check in a try-catch block and **fail open** (log the error but allow the notification to pass). This is a critical SDE decision—we choose user experience (letting an OTP through) over strict rate enforcement in the event of infrastructure failure.
    4.  **State Machine Integration:** Rate-limited notifications transition to a terminal status `RATE_LIMITED` in the database, with a Prometheus counter tracked for alerting.

---

### Q8: How is the Admin Dashboard UI served, and why did you design it this way?
*   **The Architecture:** The UI is built as a single-page application (SPA) using HTML5, Vanilla CSS (with glassmorphism styling), and Vanilla JS. It is served directly from Spring Boot's static resources (`src/main/resources/static`).
*   **The SDE Rationale:**
    1.  **Zero Build-Time Dependencies:** Instead of using React/Angular/Vue which require npm installations, Webpack compilation, and separate servers, serving the SPA directly from Spring Boot reduces deployment complexity to zero. The frontend and backend are compiled, versioned, and containerized as a single artifact.
    2.  **Stateless API Design:** The frontend is entirely stateless and communicates exclusively via the REST APIs (such as `/api/v1/notifications` and `/api/v1/suppressions`). This decouples the representation layer from the logic layer.
    3.  **Real-Time Polling:** The dashboard periodically polls the stats endpoint using JavaScript to display real-time throughput variations.
