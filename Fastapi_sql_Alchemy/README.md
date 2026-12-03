# FastAPI, MySQL, and SQLAlchemy Lab

The API uses async SQLAlchemy 2.0 models, transaction-scoped writes, eager-loaded
alerts, and Pydantic response schemas. SQLite is the default for local runs.

## Start the API with SQLite

```bash
cd Fastapi_sql_Alchemy
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
uvicorn fastapi_sqlalchemy_lab:app --reload
```

Open `http://127.0.0.1:8000/docs` to try the endpoints. The API creates
`netpulse_lab.db` in the current directory on startup.

## Run the integration tests

```bash
pytest -v
```

The tests use a separate SQLite database, `test_netpulse.db`, and remove its
tables after each test.

## Connect to MySQL

Create the `netpulse_db` database, then set an async MySQL URL before starting
the API:

```bash
export DATABASE_URL='mysql+aiomysql://user:password@localhost:3306/netpulse_db?charset=utf8mb4'
uvicorn fastapi_sqlalchemy_lab:app --reload
```

Keep database credentials in environment variables, not source control.