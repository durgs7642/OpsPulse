# Deploy OpsPulse on AWS EC2

This is a small single-instance deployment guide for an Ubuntu 24.04 EC2
instance. It uses Docker Compose and a `t3.medium` (2 vCPU, 4 GiB RAM). That
instance is suitable for a modest demo, not a high-availability production
system. Keep local LLM inference, Isolation Forest training, and sustained load
tests off this instance unless you have measured enough spare memory and CPU.

## 1. Launch and lock down the instance

1. Launch Ubuntu Server 24.04 LTS on a `t3.medium`; use an encrypted gp3 EBS
   volume of at least 30 GiB. Choose a key pair and require IMDSv2.
2. Create a security group with inbound rules:

   |    Port | Source                         | Purpose                                               |
   | ------: | ------------------------------ | ----------------------------------------------------- |
   |  22/tcp | Your fixed office/VPN IP `/32` | SSH administration                                    |
   |  80/tcp | `0.0.0.0/0`, `::/0`            | HTTP dashboard / TLS redirect                         |
   | 443/tcp | `0.0.0.0/0`, `::/0`            | HTTPS dashboard, if TLS is terminated on the instance |

   Do not add public ingress for PostgreSQL 5432, Kafka 9092, API 3000,
   ingestion 3001, Kafka UI 8080, or Ollama 11434. For TLS, prefer an ALB with
   an ACM certificate in front of the instance, or configure a maintained
   reverse proxy and certificate renewal before exposing 443.

3. SSH in, update the OS, and install Docker Engine plus the Compose v2 plugin
   using Docker's Ubuntu installation instructions. Add the deployment user to
   the `docker` group, then reconnect for that group change to take effect.
   Docker group membership grants root-equivalent access; keep it limited.
4. Configure the host firewall as a second layer: allow SSH only from your
   admin CIDR and allow 80/443; deny the service ports above. Keep the AWS
   security group as the public boundary.

## 2. Get the application and configure secrets

Clone the repository to a persistent path such as `/opt/opspulse`, then:

```bash
cd /opt/opspulse
cp .env.example .env
chmod 600 .env
${EDITOR:-vi} .env
```

Set a unique long `POSTGRES_PASSWORD`, a strong random `KAFKA_CLUSTER_ID` if
the broker has not yet initialized, `DASHBOARD_PORT=80`, and the public origin
in `CORS_ORIGINS`. Keep `.env` out of Git and backups that are not encrypted.
If Slack notifications are wanted, set `SLACK_WEBHOOK_URL` in this file. A
Slack incoming webhook is a credential: do not put it in a Compose file,
workflow log, command-line argument, or source control. Restrict who can read
the file and rotate the webhook if exposed.

The Compose file publishes database, Kafka, and API host ports for local
development, but the security group and host firewall must keep them private.
For a hardened production deployment, bind internal ports to loopback or a
private subnet and place a TLS reverse proxy in front of the dashboard.

## 3. Start the single-host stack

Build and start only services needed for the demo. First initialize Kafka,
Postgres, and their topics:

```bash
docker compose up -d --wait kafka timescaledb
npm ci
npm run build
npm run topics:create
```

Apply later schema migrations before starting services that need them. On a
fresh database, `db/init.sql` creates the current schema automatically. For an
existing database, use:

```bash
docker compose exec -T timescaledb psql -U opspulse -d opspulse \
  < db/migrations/001-ingest-timestamps-and-notifications.sql
```

The command uses the example database values; substitute your configured
Postgres user/database when they differ. Start the dashboard/API pipeline and
optional alerts:

```bash
docker compose up -d --build --wait ingestion incident-service api dashboard
docker compose --profile alerts up -d --build alert-notifier
```

Only start `alert-notifier` after setting `SLACK_WEBHOOK_URL`. The notifier
sends one high/critical notification per incident ID and stores delivery state
in Postgres. Keep simulator traffic off for a quiet deployment, or start the
simulator when demo data is needed:

```bash
docker compose up -d --build simulator
```

The z-score detector currently runs as a host process, so start it from the
checkout if anomaly-driven incident creation is needed:

```bash
npm run anomaly-detector
```

Open `http://EC2_PUBLIC_DNS/` or the configured HTTPS hostname. Check
`docker compose ps`, `docker compose logs --tail=100 api dashboard ingestion`,
and `curl -fsS http://localhost/api/health` after startup.

## 4. Operations and recovery

- Compose services use restart policies. After a reboot, Docker restarts the
  configured services; inspect `docker compose ps` and health checks.
- Keep named `timescaledb_data` and `kafka_data` volumes. Do not use
  `docker compose down -v` for routine updates; it deletes persisted data.
- Back up TimescaleDB and test restoring it. A single EC2 instance and local
  volumes do not provide high availability or disaster recovery.
- Patch the OS and images regularly. Review `docker compose logs`, disk use,
  memory, CPU-credit balance, and CloudWatch EC2 status checks.
- Use `docker compose pull` for image-only updates and `docker compose up -d
--build` after application changes. Check health and logs before considering
  the update complete. Keep a database backup before schema migrations.
- Do not deploy the Ollama profile or run `ml-worker` training on a 4 GiB host
  without measuring available resources; model memory can exhaust the instance.
- A `t3.medium` uses burst CPU credits. For sustained high event rates, run the
  load test first in a separate environment and size the instance from measured
  throughput and resource headroom.
