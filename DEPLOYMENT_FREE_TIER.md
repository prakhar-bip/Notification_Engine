# Free-Tier Live Deployment Guide ($0 / No Credit Card)

This guide takes **High-Throughput Notification Engine** live with a public HTTPS URL and working dashboard at **$0/month**.

---

## Choose Your Deployment Track

| Track | Setup Time | Infrastructure | Best For |
|---|---|---|---|
| **Track A: 1-Click Standalone Demo** | ~3 minutes | Render Free Web Service (Docker) | Immediate live proof URL on resume/portfolio with zero external setup |
| **Track B: Full Distributed Cloud** | ~10–15 minutes | Render + **Aiven Kafka** + **Aiven MySQL** (or **TiDB Cloud**) + **Upstash Redis** | Proving live external Kafka, MySQL, and Redis running end-to-end |

---

## Track A — Instant Free Live Deploy on Render (3 Minutes)

1. Push your latest code to GitHub (`prakhar-bip/Notification_Engine`).
2. Go to [Render](https://render.com) → **New +** → **Blueprint** (or **Web Service**).
3. Connect your GitHub repository. Render automatically detects `render.yaml` and `Dockerfile`.
4. Ensure environment variables are set:
   - `SPRING_PROFILES_ACTIVE=demo`
   - `DEMO_SEED_ON_EMPTY=true`
5. Click **Apply / Create Web Service**.
6. Once live (3–5 minutes for Maven Docker build), open:
   - **Live Dashboard:** `https://<your-app>.onrender.com/`
   - **Health Check:** `https://<your-app>.onrender.com/api/v1/admin/health`
   - **Prometheus Metrics:** `https://<your-app>.onrender.com/actuator/prometheus`

> **Alternative (24/7 Full Docker Stack):** If you have a debit/credit card for identity verification, **Oracle Cloud Infrastructure (OCI) Always Free** provides free-forever ARM/AMD VMs where you can run `docker-compose up --build -d` (Kafka + MySQL + Redis + App) 24/7. *(Note: Koyeb and Railway no longer offer permanent free web service tiers.)*

---

## Track B — Full Distributed Free-Tier Cloud Stack ($0, No Credit Card)

Every service below offers an **always-free tier without a credit card**:

### 1. Create Free MySQL Database (**Aiven for MySQL** or **TiDB Cloud Serverless**)
- **Option 1 — Aiven Free MySQL** ([console.aiven.io](https://console.aiven.io)):
  1. Create a **MySQL** service on the **Free** plan.
  2. Copy Host, Port, Database Name (e.g., `defaultdb`), Username, and Password.
  3. Build JDBC URL:
     ```text
     jdbc:mysql://<HOST>:<PORT>/<DB_NAME>?sslMode=REQUIRED&enabledTLSProtocols=TLSv1.2,TLSv1.3&serverTimezone=UTC
     ```
- **Option 2 — TiDB Cloud Serverless** ([tidbcloud.com](https://tidbcloud.com)):
  1. Create a **Serverless** cluster (MySQL 8 protocol compatible, 5 GiB free).
  2. Create a database (e.g., `notification_engine`) and copy the JDBC connection string (`port 4000`, `sslMode=REQUIRED`).

> Hibernate (`ddl-auto: update` in `cloud` profile) and `TemplateSeeder` automatically create tables and seed templates on first boot—no manual SQL import needed.

### 2. Create Free Redis (**Upstash Redis**)
1. Sign up at [upstash.com](https://upstash.com) (500K commands/month free).
2. Create a Redis database and copy the **Redis URL** starting with `rediss://`:
   ```text
   rediss://default:<YOUR_TOKEN>@<YOUR_ENDPOINT>.upstash.io:6379
   ```

### 3. Create Free Apache Kafka (**Aiven for Apache Kafka**)
1. In [console.aiven.io](https://console.aiven.io), create an **Apache Kafka** service on the **Free** plan.
   - Free plan allows up to **5 topics** and **2 partitions per topic**.
   - The `cloud` profile in `application-cloud.yml` already sets partitions to `2 / 2 / 1` and concurrency to `2 / 1`.
2. In Aiven Console → **Topics**, create (or let `KAFKA_AUTO_CREATE_TOPICS=true` create if allowed):
   - `notifications.high-priority` (2 partitions)
   - `notifications.low-priority` (2 partitions)
   - `notifications.dlq` (1 partition)
3. From Aiven Service Overview, download **`ca.pem`**, **`service.cert`**, and **`service.key`** (for `SSL` mTLS authentication) and note the **Service URI** (`host:port`).

### 4. Deploy on Render with `SPRING_PROFILES_ACTIVE=cloud`
In Render → Your Web Service → **Environment**, set the variables from `.env.cloud.example`:
- `SPRING_PROFILES_ACTIVE=cloud`
- `SPRING_DATASOURCE_URL=...`
- `SPRING_DATASOURCE_USERNAME=...`
- `SPRING_DATASOURCE_PASSWORD=...`
- `SPRING_DATA_REDIS_URL=rediss://...`
- `SPRING_KAFKA_BOOTSTRAP_SERVERS=<AIVEN_HOST>:<PORT>`
- `SPRING_KAFKA_PROPERTIES_SECURITY_PROTOCOL=SSL`
- `SPRING_KAFKA_PROPERTIES_SSL_TRUSTSTORE_TYPE=PEM`
- `SPRING_KAFKA_PROPERTIES_SSL_TRUSTSTORE_CERTIFICATES=<contents of ca.pem>`
- `SPRING_KAFKA_PROPERTIES_SSL_KEYSTORE_TYPE=PEM`
- `SPRING_KAFKA_PROPERTIES_SSL_KEYSTORE_CERTIFICATE_CHAIN=<contents of service.cert>`
- `SPRING_KAFKA_PROPERTIES_SSL_KEYSTORE_KEY=<contents of service.key>`

Trigger a deploy and verify `GET /api/v1/admin/health` reports:
```json
{
  "status": "UP",
  "queueMode": "kafka",
  "database": "MySQL",
  "cacheMode": "Redis Connected"
}
```

---

## Keep Your Resume & LinkedIn Link Live Forever

1. **Why Track A (`demo` profile) stays live forever with zero upkeep:**
   - Render's free web service has **no 30-day expiration** (unlike Render's free PostgreSQL, which expires in 30 days).
   - Embedded H2 + `TemplateSeeder` (`DEMO_SEED_ON_EMPTY=true`) resets cleanly with fresh sample notifications on every startup, so no external database can expire or archive.
2. **Preventing cold starts (while staying under Render's 750 free hours/month):**
   - If left idle, Render sleeps after 15 minutes and wakes up automatically in ~40–50s when a recruiter visits.
   - To keep it warm during daytime/recruiter hours without risking the 750h/month cap on 1 service, set up a free cron job on **[cron-job.org](https://cron-job.org)** hitting:
     `GET https://<your-app>.onrender.com/api/v1/admin/health`
     every **12 minutes** (`*/12 7-23 * * *` ≈ 520 hours/month, well within 750 hours!).
3. **If using Track B (`cloud` profile) long-term:**
   - **TiDB Cloud Serverless** never expires or pauses on inactivity; **Upstash Redis** archives only after 30 days of *zero* commands (prevented automatically because `/api/v1/admin/health` executes Redis `PING`); **Aiven Free** powers off services after extended inactivity—if paused, simply resume it in the Aiven Console or run one demo burst per month.

---

## Live Proof Checklist (Before Adding Link to Resume)

1. Open your deployed dashboard URL `/` and verify the sidebar shows **System Status: Active**.
2. Go to **Sandbox & Proofs** and click:
   - **Test Idempotency Guard** → verifies duplicate requests return the same notification ID.
   - **Test Rate Limiter (4x SMS)** → verifies sliding-window throttling (`RATE_LIMITED`).
   - **Test Exponential Retry Recovery** → trace in **Audit Viewer** to see `QUEUED → DISPATCHED → QUEUED (retry) → DELIVERED`.
   - **Test DLQ Exhaustion** → inspect `FAILED` state and click **Reprocess from DLQ** to recover it.
3. Verify `GET /actuator/prometheus` returns live `notification.*` metrics.
