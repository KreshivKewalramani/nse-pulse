<div align="center">

# NSE Pulse

### Real-Time Indian Market Intelligence Platform

[![Python](https://img.shields.io/badge/Python-3.9+-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.100+-009688?style=flat-square&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com)
[![WebSockets](https://img.shields.io/badge/WebSockets-WS-010101?style=flat-square&logo=socket.io&logoColor=white)](https://developer.mozilla.org/en-US/docs/Web/API/WebSockets_API)
[![Chart.js](https://img.shields.io/badge/Chart.js-v4-FF6384?style=flat-square&logo=chartdotjs&logoColor=white)](https://www.chartjs.org)
[![Yahoo Finance](https://img.shields.io/badge/Data_Source-Yahoo_Finance-720072?style=flat-square&logo=yahoo&logoColor=white)](https://finance.yahoo.com)
[![Railway](https://img.shields.io/badge/Deployment-Railway-0B0D0E?style=flat-square&logo=railway&logoColor=white)](https://railway.app)
[![MIT License](https://img.shields.io/badge/License-MIT-green?style=flat-square)](https://choosealicense.com/licenses/mit/)
[![GitHub Stars](https://img.shields.io/github/stars/KreshivKewalramani/nse-pulse?style=flat-square)](https://github.com/KreshivKewalramani/nse-pulse/stargazers)
[![GitHub Forks](https://img.shields.io/github/forks/KreshivKewalramani/nse-pulse?style=flat-square)](https://github.com/KreshivKewalramani/nse-pulse/network/members)

[**Explore Live Dashboard**](https://nse-pulse-production.up.railway.app/)

---
</div>

## Overview

**NSE Pulse** is an event-driven market intelligence platform built for the Indian stock market. It streams live National Stock Exchange (NSE) market data, processes asynchronous user-defined price alerts, and visualizes market activity in real time. 

By utilizing Python's `asyncio` framework for backend concurrency, WebSockets for low-latency client communication, and a clean, responsive single-page application (SPA) dashboard, the project represents a production-ready showcase of scalable event-driven engineering.

The application pulls live NSE tickers and indices directly from Yahoo Finance, eliminating simulated data and mock tickers. The system is designed to handle high-frequency data pipelines while maintaining low processor overhead.

---

## Architecture

The application decouples data ingestion (producing) from data processing and notification (consuming) to prevent slow WebSocket operations or network issues from locking the data pipeline.

```mermaid
graph TD
    YF[Yahoo Finance API] -->|Threadpool Async Poll| AP[Async Producer]
    AP -->|Enqueue Update| AQ[asyncio.Queue]
    AQ -->|Dequeue Update| AC[Async Consumer]
    AC -->|Write cache| MC[In-Memory Cache]
    AC -->|Evaluate rules| AE[Alert Engine]
    AE -->|Trigger Notification| WM[WebSocket Connection Manager]
    WM -->|Broadcast JSON| WS[WebSockets]
    WS -->|Real-Time Push| FD[Frontend Dashboard]
    API[FastAPI REST Router] -->|Read cache| MC
    FD -->|REST CRUD Requests| API
```

### Decoupled Data Pipeline

1. **Yahoo Finance Source**: Real-time quotes and historical candles are fetched in worker threads (`asyncio.to_thread`) to avoid blocking the event loop.
2. **Async Producer**: Fetches prices sequentially for a list of stocks and market indices (round-robin every 2 seconds) and feeds the queue.
3. **Queue Broker (`asyncio.Queue`)**: A lightweight, in-memory queue that acts as a thread-safe message broker between tasks.
4. **Async Consumer & Alert Engine**: Evaluates current prices against user threshold rules and updates the application state.
5. **WebSocket Connection Manager**: Manages active browser connections and broadcasts JSON updates.

---

## Features

- **Live NSE Stock Prices**: Real-time quotes for major tickers (`RELIANCE.NS`, `TCS.NS`, `INFY.NS`, `HDFCBANK.NS`, `ICICIBANK.NS`, and `SBIN.NS`).
- **Index Benchmarks**: Direct monitoring of benchmark indices `NIFTY 50` (`^NSEI`) and `SENSEX` (`^BSESN`).
- **Interactive Dashboards**: Modern, dark-themed trading terminal interface built using vanilla JavaScript and CSS.
- **Historical Intraday Charts**: Seeded on startup with 1-minute interval candles for the current trading day.
- **TradingView-style Chart Experience**: Canvas-based line chart rendering with smooth updates powered by Chart.js.
- **Real-Time WebSocket Streaming**: Instantaneous price ticks and system events pushed directly to all active clients.
- **Asynchronous Producer-Consumer Pipeline**: Modular architecture designed for high scalability and throughput.
- **Live Price Alerts**: REST API-driven CRUD for alerts, processed instantly when price targets are breached.
- **Previous Close Calculations**: Automatic tracking of opening prices, daily highs, daily lows, and session changes.
- **Market Status Detection**: Active calculation determining if the Indian Stock Market is `LIVE` or `CLOSED` based on IST operating hours (9:15 AM to 3:30 PM, Monday to Friday).
- **Responsive Layout**: Designed for optimal scaling across mobile devices, tablets, and desktop terminals.
- **Railway Deployment**: Configured for automated production hosting and deployment.

---

## Tech Stack

| Tier | Tech | Description |
| :--- | :--- | :--- |
| **Backend** | Python, FastAPI | ASGI framework providing highly-concurrent async execution and robust validation |
| **Concurrency** | `asyncio` | Core concurrency runner for coroutines, queues, and task workers |
| **Real-time API** | WebSockets | Bidirectional persistent communication channels |
| **Data API** | `yfinance` | Direct integration layer with Yahoo Finance web scraping and API endpoints |
| **Frontend** | HTML5, CSS3, Vanilla JS | High-performance, lightweight SPA code with zero external CSS frameworks |
| **Charts** | Chart.js | Dynamic, responsive chart renderer for intraday price lines |
| **Hosting** | Railway | Production PaaS supporting auto-builds, environment config, and logs |
| **Version Control**| Git / GitHub | Distributed version control and CI/CD triggers |

---

## Project Structure

```
nse-pulse/
├── app.py                  # FastAPI server, WebSockets, background tasks (Producer/Consumer)
├── requirements.txt        # Backend dependencies
├── LICENSE                 # Project license
├── .env                    # Local environment config
├── .gitignore              # Ignored files for version control
└── static/                 # Frontend assets
    ├── index.html          # Main SPA interface
    ├── style.css           # Vanilla CSS layout and animations
    ├── app.js              # State management and charts logic
    └── logo.svg            # Custom SVG branding
```

---

## Screenshots

<details>
<summary><b>Click to expand screenshots</b></summary>

### Dashboard
![Dashboard Placeholder](https://via.placeholder.com/1200x600/1e222d/ffffff?text=NSE+Pulse+-+Main+Terminal+Dashboard)

### Market Overview
![Market Overview Placeholder](https://via.placeholder.com/1200x400/1e222d/ffffff?text=NSE+Pulse+-+Indices+and+Tickers+Grid)

### Interactive Charts
![Interactive Charts Placeholder](https://via.placeholder.com/1200x500/1e222d/ffffff?text=NSE+Pulse+-+TradingView-Style+Intraday+Charts)

### Alerts
![Alerts Placeholder](https://via.placeholder.com/1200x400/1e222d/ffffff?text=NSE+Pulse+-+Create+and+Manage+Trigger+Rules)

### Watchlist
![Watchlist Placeholder](https://via.placeholder.com/1200x400/1e222d/ffffff?text=NSE+Pulse+-+Dynamic+Tickers+Watchlist)

</details>

---

## API Documentation

The REST endpoints enable management of custom stock alerts.

### REST Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/api/stocks` | Returns the current cached prices, daily parameters (open, high, low, volume), session change percent, and 1-minute historical intraday data for all symbols. |
| `GET` | `/api/alerts` | Retrieves all active alert rules configured by users. |
| `POST` | `/api/alerts` | Configures a new price alert rule for verification. |
| `DELETE`| `/api/alerts/{id}` | Removes a specific alert rule by its UUID. |
| `GET` | `/api/alerts/history` | Retrieves the chronological log of the last 50 triggered alerts. |

#### Create Alert payload (`POST /api/alerts`)
```json
{
  "symbol": "RELIANCE.NS",
  "condition": ">",
  "threshold": 2600.00
}
```

---

## WebSocket Events

Persistent browser connections utilize `/ws` for bi-directional communication.

### Broadcast Messages

| Event Name | Sent By | Description |
| :--- | :--- | :--- |
| `initial_state` | Server | Transmitted immediately on connection. Seeds the client dashboard with prices, alerts rules, alerts history, and market session details. |
| `price_update` | Server | Transmitted when a symbol finishes polling. Pushes the price, calculated change, daily high/low, and market status to the dashboard. |
| `alert_rules_updated` | Server | Transmitted upon creation or deletion of alert rules to synchronize active states across all connected browsers. |
| `alert_triggered` | Server | Transmitted instantly when the consumer evaluates a price crossing the user-defined threshold. |

---

## Installation & Setup

### Deployed Production Application (Recommended)
Explore the fully deployed production platform running on cloud infrastructure:
👉 **[NSE Pulse Live Platform](https://nse-pulse-production.up.railway.app/)**

### Local Development

#### Prerequisites
* Python 3.9+ installed
* Git

#### 1. Clone the repository
```bash
git clone https://github.com/KreshivKewalramani/nse-pulse.git
cd nse-pulse
```

#### 2. Configure Virtual Environment & Install Dependencies
```bash
python -m venv venv
# On Windows
venv\Scripts\activate
# On Linux/macOS
source venv/bin/activate

pip install -r requirements.txt
```

#### 3. Run the Server
```bash
uvicorn app:app --reload
```

#### 4. Open the Interface
Navigate to `http://127.0.0.1:8000` inside your browser. No external API keys are required as `yfinance` fetches data from public endpoints.

---

## Performance & Scalability

NSE Pulse has been designed from the ground up to reflect a real-world system architecture, using design patterns that scale:

- **Why `asyncio.Queue`?**
  In market data systems, network bottlenecks or slow consumers must not halt ingestion. Using `asyncio.Queue` implements an in-memory message broker pattern. Data fetches are non-blocking, and if client broadcasts face temporary latency, the queue acts as an ingestion buffer.
- **Scaling to Apache Kafka**:
  The Producer task can be extracted into an independent microservice writing to an Apache Kafka topic. The Consumer tasks can then run as scaled worker pods in a cluster, consuming from Kafka partitions.
- **Scaling to Redis**:
  The Python in-memory cache dictionaries (`prices_cache`, `price_history`, `alert_rules`) are mapped to represent key-value structures. By substituting these with a Redis cluster, the backend can be run in multiple stateless Docker containers behind a load balancer without loss of state.
- **Modular Services**:
  Clear division of responsibilities (Ingestion, Processing, Cache, Notifications, REST Routing) facilitates microservice refactoring.

---

## Future Roadmap

- [ ] **Portfolio Tracking**: Support portfolios with buy/sell transactions and overall equity curves.
- [ ] **User Authentication**: Secure token-based access and user profiles.
- [ ] **Redis Backend**: Shift in-memory structures to a managed Redis instance.
- [ ] **Apache Kafka Pipeline**: Integrate Apache Kafka for high-throughput distributed message brokering.
- [ ] **Dockerization**: Containerize FastAPI application for simple replication.
- [ ] **Kubernetes Configs**: Implement YAML templates for horizontal scale on K8s clusters.
- [ ] **Financial News integration**: RSS feeds matching active symbols directly on the charts dashboard.
- [ ] **Sector Grouping**: Dashboard grouping showing performance by sectors (Banking, IT, Energy).

---

## Why This Project?

NSE Pulse demonstrates advanced backend engineering skills relevant to enterprise financial architectures:
- **Asynchronous Event-Loops**: Extensive usage of Python's async core for handling concurrent WebSocket lines, HTTP requests, and background task loops.
- **Asynchronous Thread Execution**: Thread execution delegation for CPU/IO heavy external APIs (`yfinance` synchronous requests) using thread pools (`asyncio.to_thread`) to ensure the server remains responsive.
- **Decoupled System Patterns**: Separating concerns between data producer and alert processing prevents connection drops from affecting data sanity.
- **Real-Time Data Distribution**: Low-latency communication over duplex WebSocket connections.

---

## Author

<div align="center">

### Kreshiv Kewalramani
**Computer Science & Financial Technology | MIT Manipal**

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Kreshiv_Kewalramani-0A66C2?style=flat-square&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/kreshiv-kewalramani/)
[![Email](https://img.shields.io/badge/Email-kreshiv.kewalramani%40gmail.com-D14836?style=flat-square&logo=gmail&logoColor=white)](mailto:kreshiv.kewalramani@gmail.com)

</div>

---

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
