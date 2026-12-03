# Capstone: NetPulse

A small FastAPI network-monitoring architecture exercise. It models device
registration and status changes; it does not ping real devices. The API
supports in-memory, MongoDB, and MySQL storage. MongoDB is the configured
default; select in-memory storage explicitly for a clean, transient demo.

## Setup and Run

From the project root on Linux or macOS:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
DEVICE_REPOSITORY=memory uvicorn app.main:app --reload
```

On Windows, activate the environment with `.venv\\Scripts\\activate`. In
VS Code, select the `.venv` interpreter. Open
`http://127.0.0.1:8000/docs` for Swagger UI or
`http://127.0.0.1:8000/openapi.json` for the generated API contract. FastAPI
builds OpenAPI from the routes, response codes, annotations, and Pydantic
models.

To run the application with the configured MongoDB default, copy
`.env.example` to `.env`, configure `MONGODB_URI`, and start the server without
the `DEVICE_REPOSITORY=memory` override.

## API

- `POST /devices` registers a device and returns `201`; duplicate IDs return
	`409`.
- `GET /devices` lists devices; `GET /devices/{device_id}` returns one device
	or `404`.
- `PUT /devices/{device_id}` replaces a device's name, type, IPv4 address,
	status, and optional location; missing devices return `404`.
- `DELETE /devices/{device_id}` removes a device and returns `204`; missing
	devices return `404`.
- `PATCH /devices/{device_id}/status` changes status or returns `404`.
- `GET /alerts` lists transition alerts.
- `GET /health` returns `{"status":"ok"}`.

Device types are `router`, `switch`, and `server`; status is `online` or
`offline`. IP addresses must be IPv4. Invalid request data returns `422`.

## Swagger Walkthrough

For a clean in-memory state, start with `DEVICE_REPOSITORY=memory`, then open
`/docs`:

1. In `POST /devices`, register this device and expect HTTP `201`:

	 ```json
	 {
		 "device_id": "RTR-101",
		 "name": "Branch Router",
		 "device_type": "router",
		 "ip_address": "192.168.10.1",
		 "status": "online"
	 }
	 ```

2. In `PATCH /devices/{device_id}/status`, enter `RTR-101` and submit
	 `{"status":"offline"}` twice. Both requests return HTTP `200`.
3. Run `GET /alerts`: exactly one alert should exist for `RTR-101`. Starting
	 offline creates no alert; an online-to-offline transition creates one.
4. `GET /health` returns `{"status":"ok"}`. Re-registering the ID returns
	 HTTP `409`. Restarting the process clears in-memory data.

## MongoDB

Start MongoDB locally or provide an Atlas connection string. Copy
`.env.example` to `.env`, set `MONGODB_URI`, and select the MongoDB backend:

```bash
DEVICE_REPOSITORY=mongo uvicorn app.main:app --reload
```

The database name defaults to `netpulse_db`. At startup, the application
creates the `devices` and `alerts` collections and their indexes: a unique
`devices.device_id` index plus `alerts.device_id` and `alerts.timestamp`
lookup indexes. Index creation is idempotent. Verify the collections and
indexes with:

```bash
python -c 'from app.db.mongo import get_database, close_mongo_client; from app.db.collections import ensure_indexes; db = get_database(); ensure_indexes(db); print(db.list_collection_names(), db.devices.index_information()); close_mongo_client()'
```

MongoDB documents omit `location` when it is unset; older documents without
that field are returned with `location: null`. MongoDB's internal `_id` is
never included in API responses. The client closes during application
shutdown.

## Optional MySQL Persistence

Copy `.env.example` to `.env`, set `MYSQL_DATABASE_URL`, create the database,
and select the MySQL backend before applying migrations:

```bash
DEVICE_REPOSITORY=mysql alembic upgrade head
DEVICE_REPOSITORY=mysql uvicorn app.main:app --reload
```

The URL uses SQLAlchemy format, for example
`mysql+pymysql://user:password@localhost:3306/netpulse_db`. The initial
migration creates the device and alert tables, including the optional device
location field. Apply later schema migrations with:

```bash
DEVICE_REPOSITORY=mysql alembic upgrade head
```

Never commit `.env` files or real database credentials. Unit tests use SQLite
for MySQL repository behavior; the separate database integration tests require
both a reachable MongoDB and MySQL server.

## Tests and Verification

Run the local unit and adapter tests from the project root:

```bash
python -m pytest -q
```

To run the database integration checks locally, apply the MySQL migration,
make both database servers available, and run:

```bash
DEVICE_REPOSITORY=mysql alembic upgrade head
RUN_DATABASE_INTEGRATION=1 python -m pytest -q tests/test_database_integration.py
```

The latest local run passed `21` tests; the two live-database tests were
skipped because database services were unavailable. The latest GitHub Actions
run successfully applied the MySQL migration, ran the full suite, and passed
the integration checks against MongoDB and MySQL service containers. See the
[workflow run](https://github.com/ntatini/netpulse-device-api/actions/runs/45988520409).

## Distributed Saga Labs

The isolated `app.sagas` package implements target onboarding orchestration,
per-step idempotency with transactional outbox writes, offline-alert event
choreography, and bounded compensation retries with dead-letter recovery. It
does not change the existing device REST endpoints. Apply the Saga schema to
MySQL with `DEVICE_REPOSITORY=mysql alembic upgrade head`, then run its
SQLite-backed verification suite with:

```bash
python -m pytest tests/sagas -v
```

The outbox dispatcher provides at-least-once delivery; its consumers should
deduplicate using the stable `event_id`. Operators can resume a compensation
through `TargetOnboardingSaga.resume_failed_compensation(saga_id)` after
resolving the underlying dependency failure. Before accepting onboarding
requests, initialize the configured worker inventory with
`provision_probe_slots(session_factory, count=...)` from `app.sagas.steps`.

## Architecture

- Routes validate HTTP requests and translate service errors into HTTP status
	codes.
- The service enforces duplicate/missing-device rules and detects status
	transitions.
- Repositories own storage behind a shared interface, so storage backends can
	change without moving business rules out of the service.
- The event function creates a UTC-timestamped alert through the repository.

All layers run in one process and deploy as one modular monolith. Database
storage requires migrations and appropriate transaction/concurrency handling
for multi-write operations.