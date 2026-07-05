# Real-Time Market Data Streamer

A complete, high-performance, real-time stock price streaming and alerting system built using Python (FastAPI, WebSockets, and Asyncio) and modern Vanilla HTML5/CSS3/JavaScript.

This project is completely self-contained and operates entirely locally without requiring any external services (like Docker, Redis, Kafka, or traditional databases). Instead, it simulates these patterns in memory using native Python asynchronous structures.

---

## Architecture Overview

The system coordinates background workers, event queues, in-memory caches, WebSockets, and REST APIs:

```
                    ┌────────────────────────┐
                    │  Price Producer Task   │ (Runs every 1s, generates random walks)
                    └───────────┬────────────┘
                                │
                        [Enqueue Updates]
                                │
                                ▼
                    ┌────────────────────────┐
                    │     asyncio.Queue      │ (Simulates Kafka broker)
                    └───────────┬────────────┘
                                │
                       [Dequeue Updates]
                                │
                                ▼
                    ┌────────────────────────┐
                    │  Price Consumer Task   │
                    └───────────┬────────────┘
                                │
          ┌─────────────────────┼─────────────────────┐
          ▼                     ▼                     ▼
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│ In-Memory Cache  │  │   Alert Engine   │  │WebSocket Manager │
│ (Simulates Redis │  │ (Matches rules,  │  │(Broadcasts live  │
│  & Databases)    │  │  deactivates once│  │ prices & alerts) │
│                  │  │  triggered)      │  │                  │
└──────────────────┘  └──────────────────┘  └─────────┬────────┘
                                                      │
                                                      ▼ (WebSocket connection)
                                            ┌──────────────────┐
                                            │   Web Frontend   │ (HTML/CSS/JS with
                                            │    Dashboard     │  real-time Chart.js)
                                            └──────────────────┘
```

### Components:
1. **Asyncio Queue (Kafka Broker)**: Serves as the message bus. The producer pushes stock updates to it, and the consumer processes them asynchronously.
2. **In-Memory Cache (Redis)**: Python dictionaries that store:
   - Current prices: `{ "AAPL": 174.52, "TSLA": 259.10, ... }`
   - Price history: Keep last 30 readings of each stock to draw historical trends on load.
   - Alert rules: Active threshold values registered by users.
   - Triggered alert history: Stores the last 50 triggered alerts for log audits.
3. **WebSockets Manager**: Maintains connection pools, handles client connection state, and broadcasts events simultaneously.
4. **Interactive Dashboard**: A glassmorphic dark-theme single page application with visual green/red flash effects on price ticks, interactive charts (using Chart.js), rule registration, and live log banners with synthetic Audio Context sounds when alerts trigger.

---

## Getting Started

### Prerequisites
- Python 3.9+
- A web browser (Chrome, Firefox, Edge, etc.)

### 1. Install Dependencies
Navigate to the project root and install the required Python dependencies:
```bash
pip install -r requirements.txt
```

### 2. Run the Server
Launch the FastAPI server using Uvicorn:
```bash
uvicorn app:app --reload
```
You should see logging messages indicating that the server has started and background producer/consumer workers are running.

### 3. Open the Dashboard
Open your web browser and navigate to:
```url
http://localhost:8000
```
- Open multiple tabs/windows to witness synchronized real-time price updates running in parallel across all sessions!

---

## REST API Documentation

The server exposes REST APIs for managing alert configurations.

### 1. Get Live Stock States
Retrieves current market data for all supported stocks, including initialization references, changes, and their past 30-second ticks.
- **URL**: `/api/stocks`
- **Method**: `GET`
- **Response Example**:
  ```json
  {
    "stocks": [
      {
        "symbol": "AAPL",
        "price": 175.25,
        "initial_price": 175.0,
        "change": 0.25,
        "change_pct": 0.14,
        "history": [
          { "price": 175.0, "timestamp": "2026-07-06T00:30:00.000" },
          { "price": 175.25, "timestamp": "2026-07-06T00:30:01.000" }
        ]
      }
    ]
  }
  ```

### 2. Create Alert Rule
Registers a new alert rule for a stock symbol. Available operators are `>` (Crosses Above) or `<` (Drops Below).
- **URL**: `/api/alerts`
- **Method**: `POST`
- **Headers**: `Content-Type: application/json`
- **Payload Schema**:
  ```json
  {
    "symbol": "TSLA",
    "condition": "<",
    "threshold": 255.50
  }
  ```
- **Response Example (`201 Created`)**:
  ```json
  {
    "id": "2d7b88fa-ec71-4a1d-8451-9ef0d4d989fb",
    "symbol": "TSLA",
    "condition": "<",
    "threshold": 255.5,
    "active": true,
    "created_at": "2026-07-06T00:30:05.123456"
  }
  ```

### 3. Retrieve Alert Rules
Retrieves all configured alert rules (both active and inactive).
- **URL**: `/api/alerts`
- **Method**: `GET`
- **Response Example**:
  ```json
  [
    {
      "id": "2d7b88fa-ec71-4a1d-8451-9ef0d4d989fb",
      "symbol": "TSLA",
      "condition": "<",
      "threshold": 255.5,
      "active": true,
      "created_at": "2026-07-06T00:30:05.123456"
    }
  ]
  ```

### 4. Delete Alert Rule
Removes a specific rule.
- **URL**: `/api/alerts/{alert_id}`
- **Method**: `DELETE`
- **Response Example**:
  ```json
  {
    "message": "Alert rule 2d7b88fa-ec71-4a1d-8451-9ef0d4d989fb successfully deleted."
  }
  ```

### 5. Get Triggered Alerts History
Retrieves the historical log of alerts that have fired during this server session (capped at the last 50 triggers).
- **URL**: `/api/alerts/history`
- **Method**: `GET`

---

## WebSocket Events Specification

The client connects to `/ws` to stream real-time JSON packets.

### 1. `initial_state` (Server-to-Client)
Fires immediately on WebSocket handshake. Returns full market status and alert rule logs to build the dashboard immediately.
```json
{
  "type": "initial_state",
  "data": {
    "prices": { ... },
    "alerts": [ ... ],
    "triggered_alerts": [ ... ]
  }
}
```

### 2. `price_update` (Server-to-Client)
Fires whenever a stock ticks.
```json
{
  "type": "price_update",
  "data": {
    "symbol": "NVDA",
    "price": 421.43,
    "change": 1.43,
    "change_pct": 0.34,
    "timestamp": "2026-07-06T00:30:10.551221"
  }
}
```

### 3. `alert_triggered` (Server-to-Client)
Fires instantly when a stock price satisfies an active rule threshold. Triggered rules are marked `active: false` on the server to prevent recurring alert spam.
```json
{
  "type": "alert_triggered",
  "data": {
    "id": "e6741b6c-8515-4ba2-b258-c0b8b0e77d20",
    "alert_id": "2d7b88fa-ec71-4a1d-8451-9ef0d4d989fb",
    "symbol": "TSLA",
    "condition": "<",
    "threshold": 255.5,
    "price": 255.32,
    "timestamp": "2026-07-06T00:30:12.115432"
  }
}
```

### 4. `alert_rules_updated` (Server-to-Client)
Fires whenever user interaction alters active rules (adding or deleting rules).
```json
{
  "type": "alert_rules_updated",
  "data": [ ... ]
}
```

---

## Design Highlights

1. **Responsive Glassmorphism**: High-end styling inspired by modern crypto/stock broker trading terminals. The grid is responsive and adapts dynamically from mobile viewports to widescreen desktops.
2. **Double-Tick Visual cues**: Stock grid cards flash neon emerald-green when a price increases and neon rose-red when a price decreases, helping users identify market movements immediately.
3. **Smooth Micro-Animations**: Interactivity states (button hovers, active rules transitions, table deletions, and card select clicks) are accompanied by smooth CSS translations.
4. **Beep Alarm Synthesizer**: The dashboard uses the web browser's **Web Audio API** (`OscillatorNode` and `GainNode`) to generate real-time chime notifications when alerts trigger without loading heavy external sound audio files.
