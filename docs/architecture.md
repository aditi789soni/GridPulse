# GridPulse Architecture

## 1. The 5-Year-Old / Donkey Explanation

Imagine you own a **giant green-energy farm** with **100 machines** making electricity:
- Windmills (wind turbines)
- Sun catchers (solar inverters)
- Giant power banks (battery storage units)

Every single second, every single one of those 100 machines writes a little sticky note saying:
> *"Hi! I am Windmill #42. Right now I am making 3.4 MW of electricity, my gear temperature is 64°C, and the grid frequency is 60.0 Hz."*

That is **100 sticky notes every second** (6,000 per minute!). If one person tried to catch all of them by hand, they would panic and drop half of them.

So here is how **GridPulse** handles it step by step:

1. **The 100 Shouting Machines (`simulator` — Python)**
   Creates 100 pretend renewable energy machines that act like real hardware and send 1 sticky note every second. Sometimes a machine gets too hot or drops power (an anomaly), and occasionally a sticky note gets smudged/broken (so we can test our safety net).

2. **The Super-Fast Conveyor Belt (`Apache Kafka` in KRaft mode)**
   Instead of throwing sticky notes directly at the database, all 100 machines drop their notes onto a fast, sturdy conveyor belt called **Kafka**.
   - **Why KRaft mode?** Older Kafka needed a separate babysitter called ZooKeeper. KRaft mode means Kafka manages itself—simpler, faster, modern.
   - Kafka has separate lanes (**topics**):
     - `grid.telemetry.raw` — all incoming sticky notes
     - `grid.telemetry.dlq` — the "Trash / Inspect Later" bin for unreadable sticky notes
     - `grid.alerts` — urgent red-flag alarms when a machine is in trouble

3. **The Smart Inspector (`ingestion` — Python)**
   Stands at the end of the conveyor belt and checks every sticky note:
   - **Check 1 — Schema Validation:** "Does this note make sense? Does it have a valid machine ID, timestamp, and real numbers?"
     - If **NO**: Do NOT crash! Put the broken note into the **Dead-Letter Queue (`grid.telemetry.dlq`)** and log why it failed so engineers can inspect it later.
   - **Check 2 — Anomaly Detection:** "Is this machine overheating? Did grid frequency drift dangerously away from 60 Hz? Did power suddenly crash?"
     - If **YES**: Ring the alarm! Send an alert to `grid.alerts` and save it as an active alert.
   - **Check 3 — Save It:** Batch up valid notes and write them cleanly to the database.

4. **The Giant Filing Cabinet (`PostgreSQL`)**
   Remembers everything neatly in tables:
   - `assets`: the 100 renewable machines (name, type, region, max capacity)
   - `telemetry`: every valid second-by-second reading
   - `alerts`: every anomaly alarm (severity, reason, time, status)
   - `dlq_events`: every rejected bad message and why it was rejected

5. **The Friendly Receptionist (`FastAPI`)**
   Other apps and humans don't dig through the filing cabinet themselves. They ask the Receptionist over HTTP/JSON:
   - *"Give me the latest status of all 100 machines."*
   - *"Show me all critical alerts right now."*
   - *"Stream live grid metrics to the TV screen."*

6. **The Control-Room TV Screen (`dashboard`)**
   A live web screen (like a real power-grid control room) that asks the Receptionist for live data and shows total megawatts generated, grid frequency, asset health, alerts, and pipeline stats in real time.

7. **The Shipping Boxes & Robot Helpers (`Docker`, `Kubernetes`, `pytest`, `GitHub Actions`)**
   - **Docker & Docker Compose**: Packs every piece into neat identical lunchboxes so it runs the exact same way on any computer.
   - **Kubernetes**: A smart manager that automatically restarts any box that crashes and adds more Inspectors when traffic spikes.
   - **pytest**: Automated checklists that prove every piece actually works.
   - **GitHub Actions**: A robot that runs all tests automatically every time code is pushed.

---

## 2. System Data Flow

```mermaid
flowchart LR
    SIM["100 Asset Simulator\n(Python — 100 msg/s)"] -->|Produce JSON| K_RAW[("Kafka Topic:\ngrid.telemetry.raw\n(KRaft Mode)")]
    K_RAW -->|Consume| ING["Ingestion Worker\n(Validate + Anomaly Detect)"]

    ING -->|Invalid Payload| K_DLQ[("Kafka Topic:\ngrid.telemetry.dlq")]
    ING -->|Anomaly Detected| K_ALERT[("Kafka Topic:\ngrid.alerts")]

    ING -->|Batch Write Telemetry| PG[("PostgreSQL\nassets / telemetry /\nalerts / dlq_events")]
    ING -->|Write Alerts & DLQ Audit| PG

    PG -->|SQL Queries| API["FastAPI Service\n(REST + Live Stream)"]
    API -->|Live Data| DASH["Control-Room\nMonitoring Dashboard"]
```

---

## 3. Component Boundaries

| Component | Package | Responsibility |
| :--- | :--- | :--- |
| Common | `gridpulse.common` | Environment settings, structured JSON logging, Pydantic schemas |
| Simulator | `gridpulse.simulator` | Generates realistic 1 Hz telemetry for 100 wind/solar/battery assets |
| Ingestion | `gridpulse.ingestion` | Kafka consumption, schema validation, DLQ routing, anomaly rules |
| Storage | `gridpulse.storage` | PostgreSQL pool, SQL repositories, batch persistence |
| API | `gridpulse.api` | FastAPI REST endpoints, live streaming, health/metrics |
| Dashboard | `gridpulse.dashboard` | Real-time grid operations UI powered by FastAPI |
