# 🎙️ Voice AI Backend Service (FastAPI + Async Architecture)

## 📖 Introduction
This project is a resilient, high-concurrency **Microservice** designed to ingest simulated audio events from a PBX (Call Center) system, orchestrate AI analysis in the background, and provide real-time updates to supervisors.

It solves the "C10k problem" (handling thousands of concurrent connections) by leveraging **Asynchronous I/O**, ensuring the system remains responsive even when downstream AI services are slow or failing.

---

## 🏗️ Architecture & Flow

```mermaid
[Phone System] --(HTTP POST Packet)--> [FastAPI Ingestion Layer] 
                                            |
                                            v
                                     [PostgreSQL Database]
                                            |
                                            v
                                [Background Orchestrator] <--2. Assemble Audio
                                            |
                                            v
                                 [Mock AI Service (External)]
                                    (Fail 25%, Latency 1-3s)
                                            |
                                            v
[Dashboard] <--(WebSocket w/ Result)--- [Completion Handler]
```

### The Life of a Request
1.  **Ingestion**: A call packet arrives (`/v1/call/stream/{id}`). The server validates sequence order, saves it to DB using a **non-blocking** driver, and returns `202 Accepted` in **< 10ms**.
2.  **Concurrency handling**: If 5 packets arrive for a new call simultaneously, our **Upsert Strategy** ensures only 1 DB row is created, ignoring the race condition.
3.  **Trigger**: When the call ends, a **Background Task** is spawned. The user gets a response immediately, while the server continues processing offline.
4.  **Processing**: The Orchestrator aggregates all packets into a single transcript.
5.  **AI Analysis**: It sends data to the AI. If the AI fails (503 error), it uses **Exponential Backoff** (wait 2s, 4s, 8s...) to retry safely.
6.  **Notification**: Once successful, the results are pushed via **WebSockets** to any connected dashboard.

---

## 🛠️ Deep Dive: Tech Stack Explained

### 1. **FastAPI (The Engine)**
*   **What**: A modern Python web framework based on Starlette and Pydantic.
*   **Why**: 
    *   **Speed**: It compiles data validation rules to C code (via Pydantic V2), making it extremely fast.
    *   **Async/Await**: Traditional Python frameworks (Flask/Django) are "Blocking" — if one request waits 2 seconds for DB, the whole worker is stuck. FastAPI is "Non-Blocking" — while waiting for DB, it handles 1000 other requests.

### 2. **PostgreSQL + AsyncPG (The Storage)**
*   **PostgreSQL**: The industry-standard relational database. We utilize strictly typed schemas.
*   **AsyncPG**: The "driver" that lets Python talk to Postgres. Standard `psycopg2` is synchronous (blocking). `asyncpg` is asynchronous, allowing our single-threaded application to manage thousands of concurrent DB queries efficiently.

### 3. **SQLAlchemy 2.0 (The ORM)**
*   **What**: It maps Python classes (`class Call`) to SQL Tables (`CREATE TABLE calls`).
*   **Why**: It prevents "SQL Injection" attacks and makes code maintainable. We use the modern `AsyncSession` API to stay strictly non-blocking.

### 4. **Alembic (The Version Control for DB)**
*   **Concept**: Just like Git manages code changes, Alembic manages Database changes.
*   **Benefit**: If we need to add a "Duration" column next week, we run `alembic revision -m "add duration"`. It generates a script to apply the change safely without wiping the database.

### 5. **Tenacity (The Resilience)**
*   **Concept**: "Resilience Engineering".
*   **Logic**: Instead of crashing when the external AI service fails, we wrap the function in a `@retry` decorator.
*   **Exponential Backoff**: We don't just retry immediately (which creates a "Thundering Herd" problem). We wait exponentially longer between attempts (1s -> 2s -> 4s -> 8s), giving the struggling service time to recover.

---

## 📂 Project Structure Explained

```bash
/app
  /api              # 🌐 The Entry Points (Routes)
    routes.py       # Defines endpoints like POST /stream and WebSocket
  
  /core             # ⚙️ Configuration
    config.py       # Reads .env variables
    database.py     # Sets up the Async Engine & Session
    websockets.py   # Manages active WS connections

  /models           # 🗄️ Database Schemas
    database.py     # Defines 'Call' and 'CallPacket' tables

  /services         # 🧠 Business Logic
    ai_service.py   # Simulates the flaky AI (with Retries)
    orchestrator.py # Glues everything together (DB + AI + WS)
  
  schemas.py        # 🛡️ Pydantic Models (Input Validation)
  main.py           # 🚀 Application Bootsrap

/migrations         # 📜 Database Change Scripts
/static             # 🎨 Simple Frontend Dashboard
test_*.py           # 🧪 Integration Tests
```

---

## ⚡ Key Implementation Details

### A. Handling Race Conditions (Safe Upserts)
The hardest part of distributed systems is when two things happen at once.
**Scenario**: Two packets (Seq 0 and Seq 1) arrive for `Call_A` at the exact same millisecond. Both check "Does Call_A exist?". Both see "No". Both try to create it. -> CRASH (Primary Key Collision).

**Our Solution**:
We use the native PostgreSQL command `ON CONFLICT DO NOTHING`.
```python
stmt = pg_insert(Call).values(id=call_id).on_conflict_do_nothing()
await db.execute(stmt)
```
This pushes the locking logic to the Database Engine, which is optimized for atomic operations, rather than trying to use slow Python locks.

### B. Websocket Connection Manager
We implemented a custom class `ConnectionManager` that tracks which user is watching which call.
*   When a user connects to `/ws/call/123`, we add their socket to a list `connections["123"]`.
*   When background processing finishes for `123`, we loop through that list and send JSON data to everyone watching.

---

## ⚙️ How to Run This Project

### Prerequisites
- **Python 3.10+**
- **PostgreSQL** (running locally or via Docker)

### 1. Database Setup (Docker Recommended)
```bash
docker compose up -d
```
*This starts a clean Postgres container on port 5432.*

### 2. Install Deps & Migrate
```bash
python -m venv venv
venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Apply Database Tables
python -m alembic upgrade head
```

### 3. Start Server
```bash
python -m uvicorn app.main:app --reload
```

---

## 🧪 Testing & Verification

### 1. The Dashboard (Visual Test)
Go to **http://127.0.0.1:8000**.
Click **"Simulate Calls"**. You will see the entire flow (Ingest -> Process -> AI Result) happen live.

### 2. Load Testing (Scripted)
Run the race condition test to prove stability under fire:
```bash
python test_race_condition.py
```
*You will see multiple "202 Accepted" responses, but the database will stay clean with only 1 record created.*
