# NASA APOD ETL Pipeline Using Airflow & Postgres

This project implements an end-to-end ETL data pipeline using **Apache Airflow** to extract NASA's *Astronomy Picture of the Day (APOD)* data, transform it, and load it into a **PostgreSQL** database.

The pipeline automatically runs **daily** and stores each APOD entry (title, explanation, URL, date, media type) into a Postgres table.

## Features

- Extracts daily NASA APOD metadata using the NASA API
- Transforms JSON response into a clean Python dictionary
- Automatically creates a Postgres table if it does not exist
- Inserts new APOD records into PostgreSQL
- Fully automated Airflow DAG with task dependencies
- Works with **Astro CLI (local Airflow development)**

## Project Structure

```
.
├── dags/
│   └── etl.py
├── docker-compose.yml
├── README.md
└── ...
```

## Requirements

- **Astronomer CLI (Astro)**
- **Docker Desktop**
- NASA API Key (https://api.nasa.gov)

## Setup Instructions

### 1. Clone the project

```bash
git clone <your-repo-url>
cd nasa-api-pipeline
```

### 2. Start Airflow using Astro

```bash
astro dev start
```

### 3. Create Airflow Connections

### A. NASA API Connection

| Field | Value |
|-------|-------|
| Conn Id | nasa_api |
| Conn Type | HTTP |
| Host | https://api.nasa.gov |
| Password | YOUR_NASA_API_KEY |

### B. Postgres Connection

| Field | Value |
|-------|--------|
| Conn Id | my_postgres_connection |
| Conn Type | Postgres |
| Host | postgres |
| Login | postgres |
| Password | postgres |
| Port | 5432 |
| Schema | postgres |

## DAG Overview

### Steps

1. **create_table** – Creates the `apod_data` table.
2. **extract_apod** – Fetches APOD JSON from NASA API.
3. **transform_apod_data** – Cleans and prepares data.
4. **load_data_to_postgres** – Inserts into Postgres.

## Table Schema

```sql
CREATE TABLE IF NOT EXISTS apod_data (
    id SERIAL PRIMARY KEY,
    title VARCHAR(255),
    explanation TEXT,
    url TEXT,
    date DATE,
    media_type VARCHAR(50)
);
```

## How to Verify Inserted Data

### Option 1: Airflow DB Viewer

Run:

```sql
SELECT * FROM apod_data;
```

### Option 2: Docker

```bash
docker exec -it postgres_db psql -U postgres -d postgres
SELECT * FROM apod_data;
```

### Option 3: DBeaver / PgAdmin

Connect using:

- Host: localhost
- Port: 5432
- User: postgres
- Password: postgres

## Scheduling

Daily run:

```python
schedule='@daily'
```

Trigger manually:

```bash
astro dev airflow dags trigger nasa_apod_postgres
```

## Troubleshooting

- **postgres_default not defined** → Create correct Postgres connection in UI.
- **Port 5432 in use** → Stop system Postgres.
- **Missing API Key** → Add key in the Password field of nasa_api connection.

## Future Enhancements

- Store images in S3
- Add data quality checks
- Add monitoring
- Add backfill support

## License

This project is open-source and free to use.
