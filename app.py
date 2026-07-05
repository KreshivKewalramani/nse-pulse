"""
Real-Time Market Data Streamer - Backend Server

This file contains the FastAPI web application, featuring:
1. An in-memory cache simulating a Redis cache for stock prices, alert rules, and history.
2. An asyncio.Queue simulating a Kafka broker for asynchronous message passing.
3. A background Producer task generating random price fluctuations for stocks every second.
4. A background Consumer task processing price updates, checking active alert rules,
   and broadcasting events.
5. A WebSocket Connection Manager for managing persistent client connections and real-time streaming.
6. REST APIs for adding, retrieving, and deleting stock alerts.
7. Static file serving for the frontend dashboard.
"""

import os
import asyncio
import json
import logging
import random
import uuid
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional
from contextlib import asynccontextmanager

from dotenv import load_dotenv
import httpx
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, status
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field, validator

# Load environment variables from .env file
load_dotenv()
FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY", "")

# Configure logging to see output clearly in the console
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger("MarketStreamer")

# --- DATA STORES & CONFIGURATION ---
# Supported NSE stock tickers
SUPPORTED_SYMBOLS = ["RELIANCE.NS", "TCS.NS", "INFY.NS", "HDFCBANK.NS", "ICICIBANK.NS", "SBIN.NS"]
# Tickers for key market indices
INDEX_SYMBOLS = ["^NSEI", "^BSESN"]
# Combine all symbols to query them in a round-robin schedule
ALL_SYMBOLS = SUPPORTED_SYMBOLS + INDEX_SYMBOLS

# Initial prices to start the tracker (base reference, updated with real-time on start)
INITIAL_PRICES = {
    "RELIANCE.NS": 2500.00,
    "TCS.NS": 3800.00,
    "INFY.NS": 1450.00,
    "HDFCBANK.NS": 1600.00,
    "ICICIBANK.NS": 1000.00,
    "SBIN.NS": 750.00,
    "^NSEI": 22000.00,
    "^BSESN": 72000.00
}

# In-Memory Cache (Simulating Redis)
# Store current stock and index details
prices_cache: Dict[str, dict] = {
    symbol: {
        "price": INITIAL_PRICES[symbol],
        "previous_close": INITIAL_PRICES[symbol],
        "day_open": INITIAL_PRICES[symbol],
        "day_high": INITIAL_PRICES[symbol],
        "day_low": INITIAL_PRICES[symbol],
        "volume": 0,
        "company_name": symbol
    }
    for symbol in ALL_SYMBOLS
}

# Store historical price data (last 500 ticks) for chart plotting
price_history: Dict[str, List[dict]] = {
    symbol: [{"price": INITIAL_PRICES[symbol], "timestamp": datetime.now().isoformat()}]
    for symbol in ALL_SYMBOLS
}

# Store user-defined alert rules
# Format: { "alert_id": {"id": "...", "symbol": "RELIANCE.NS", "condition": ">", "threshold": 2600.0, "active": True} }
alert_rules: Dict[str, dict] = {}

# Store list of triggered alerts (last 50 alerts)
triggered_alerts_history: List[dict] = []

# Queue for message-passing between Producer and Consumer (Simulating Kafka)
update_queue: asyncio.Queue = asyncio.Queue()


# --- PYDANTIC SCHEMAS ---
class AlertCreate(BaseModel):
    symbol: str = Field(..., description="Stock symbol, e.g., AAPL")
    condition: str = Field(..., description="Comparison operator, '>' or '<'")
    threshold: float = Field(..., description="Price threshold for alert trigger")

    @validator("symbol")
    def validate_symbol(cls, v):
        symbol = v.upper()
        if symbol not in SUPPORTED_SYMBOLS:
            raise ValueError(f"Symbol must be one of {SUPPORTED_SYMBOLS}")
        return symbol

    @validator("condition")
    def validate_condition(cls, v):
        if v not in [">", "<"]:
            raise ValueError("Condition must be either '>' or '<'")
        return v

    @validator("threshold")
    def validate_threshold(cls, v):
        if v <= 0:
            raise ValueError("Threshold must be a positive number")
        return v


# --- WEBSOCKET CONNECTION MANAGER ---
class ConnectionManager:
    """Manages active WebSocket connections and broadcasting messages."""
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        logger.info(f"New client connected. Active connections: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
            logger.info(f"Client disconnected. Active connections: {len(self.active_connections)}")

    async def broadcast(self, message: dict):
        """Broadcasts a JSON message to all connected clients."""
        if not self.active_connections:
            return
            
        # Send concurrently to all active sockets
        tasks = []
        for connection in self.active_connections:
            tasks.append(self._send_safe(connection, message))
        await asyncio.gather(*tasks)

    async def _send_safe(self, websocket: WebSocket, message: dict):
        try:
            await websocket.send_json(message)
        except Exception:
            # Client connection might have dropped unexpectedly
            self.disconnect(websocket)


manager = ConnectionManager()


# --- MARKET STATUS HELPER ---
def get_market_status() -> str:
    """
    Returns 'LIVE' if current time is within Indian Stock Market hours (09:15 - 15:30 IST on weekdays).
    Otherwise returns 'CLOSED'.
    """
    # Indian Standard Time (IST) is UTC + 5:30
    ist_tz = timezone(timedelta(hours=5, minutes=30))
    now_ist = datetime.now(timezone.utc).astimezone(ist_tz)
    
    # Check weekday (Monday to Friday, weekday() index 0 to 4)
    if now_ist.weekday() >= 5:  # Saturday or Sunday
        return "CLOSED"
        
    # Check time range 09:15 to 15:30
    market_start = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
    market_end = now_ist.replace(hour=15, minute=30, second=0, microsecond=0)
    
    if market_start <= now_ist <= market_end:
        return "LIVE"
    return "CLOSED"


# --- YAHOO FINANCE API CLIENT ---
def sync_fetch_yfinance_data(symbol: str) -> Optional[dict]:
    """
    Synchronously fetches detailed quote metrics and metadata from Yahoo Finance.
    """
    try:
        ticker = yf.Ticker(symbol)
        
        # Access yfinance fast_info properties
        fast = ticker.fast_info
        
        price = getattr(fast, 'last_price', None)
        prev_close = getattr(fast, 'previous_close', None)
        day_open = getattr(fast, 'open', None)
        day_high = getattr(fast, 'day_high', None)
        day_low = getattr(fast, 'day_low', None)
        volume = getattr(fast, 'last_volume', None)
        
        # Safe checks
        if price is None or price <= 0:
            # Fallback to history close if fast_info fails
            hist = ticker.history(period="1d")
            if not hist.empty:
                price = float(hist['Close'].iloc[-1])
                if prev_close is None:
                    prev_close = price
        
        # Attempt to get company name and extra properties from .info dict
        company_name = symbol
        try:
            info = ticker.info
            company_name = info.get('longName') or info.get('shortName') or symbol
            if prev_close is None:
                prev_close = info.get('regularMarketPreviousClose') or info.get('previousClose')
            if day_open is None:
                day_open = info.get('regularMarketOpen') or info.get('open')
            if day_high is None:
                day_high = info.get('regularMarketDayHigh') or info.get('dayHigh')
            if day_low is None:
                day_low = info.get('regularMarketDayLow') or info.get('dayLow')
            if volume is None:
                volume = info.get('regularMarketVolume') or info.get('volume')
        except Exception as e:
            logger.warning(f"Could not read full info for {symbol}: {e}")
            
        # Hard fallbacks for remaining missing values
        if price is None:
            price = INITIAL_PRICES.get(symbol, 100.0)
        if prev_close is None:
            prev_close = price
        if day_open is None:
            day_open = price
        if day_high is None:
            day_high = price
        if day_low is None:
            day_low = price
        if volume is None:
            volume = 0
            
        return {
            "price": float(price),
            "previous_close": float(prev_close),
            "day_high": float(day_high),
            "day_low": float(day_low),
            "day_open": float(day_open),
            "volume": int(volume),
            "company_name": str(company_name)
        }
    except Exception as e:
        logger.error(f"yfinance data query failed for {symbol}: {e}")
        return None

async def fetch_yfinance_data_async(symbol: str) -> Optional[dict]:
    """Runs detailed quote queries inside a thread pool."""
    return await asyncio.to_thread(sync_fetch_yfinance_data, symbol)

def sync_fetch_yfinance_history(symbol: str) -> List[dict]:
    """
    Synchronously fetches today's 1-minute historical candles from Yahoo Finance.
    """
    try:
        ticker = yf.Ticker(symbol)
        df = ticker.history(period="1d", interval="1m")
        history_list = []
        if not df.empty:
            for index, row in df.iterrows():
                timestamp_str = index.isoformat()
                history_list.append({
                    "price": float(row["Close"]),
                    "timestamp": timestamp_str
                })
        return history_list
    except Exception as e:
        logger.error(f"yfinance history query failed for {symbol}: {e}")
        return []

async def fetch_yfinance_history_async(symbol: str) -> List[dict]:
    """Runs historical query inside a thread pool."""
    return await asyncio.to_thread(sync_fetch_yfinance_history, symbol)


# --- YAHOO FINANCE PRICE PRODUCER ---
async def price_producer():
    """
    Background worker polling live stock prices from Yahoo Finance (yfinance).
    Pulls a quote for one symbol in a round-robin schedule every 2 seconds,
    and pushes the update to update_queue.
    """
    logger.info("Starting live Yahoo Finance Price Producer background task...")
    
    # Track the index for round-robin polling
    symbol_index = 0
    
    try:
        while True:
            # Wait 2 seconds between API requests
            await asyncio.sleep(2.0)
            
            # Determine the next symbol in round-robin sequence (includes stocks and indices)
            symbol = ALL_SYMBOLS[symbol_index % len(ALL_SYMBOLS)]
            symbol_index += 1
            
            # Fetch detailed data asynchronously using threadpool wrapper
            data = await fetch_yfinance_data_async(symbol)
            
            if data is None:
                # If fetching failed, use the last cached details instead of crashing
                data = prices_cache[symbol]
                logger.warning(f"Could not fetch new quote for {symbol}. Falling back to last cached values.")
            
            price = data["price"]
            previous_close = data["previous_close"]
            
            # Calculate metrics compared to previous close instead of initial base reference
            change = round(price - previous_close, 2)
            change_pct = round((change / previous_close) * 100, 2)
            
            update_data = {
                "symbol": symbol,
                "price": price,
                "previous_close": previous_close,
                "day_high": data["day_high"],
                "day_low": data["day_low"],
                "day_open": data["day_open"],
                "volume": data["volume"],
                "company_name": data["company_name"],
                "change": change,
                "change_pct": change_pct,
                "timestamp": datetime.now().isoformat()
            }
            
            # Enqueue the stock price update (consumer processes it exactly as before)
            await update_queue.put(update_data)
            
    except asyncio.CancelledError:
        logger.info("Price Producer task canceled.")
    except Exception as e:
        logger.error(f"Error in Price Producer: {e}", exc_info=True)


# --- SIMULATION CONSUMER & ALERTING ENGINE ---
async def price_consumer():
    """
    Background worker simulating a Kafka Consumer.
    Reads updates from update_queue, updates cache, checks alerts, and broadcasts to web client.
    """
    logger.info("Starting Price Consumer background task...")
    try:
        while True:
            # Dequeue stock price update
            update = await update_queue.get()
            symbol = update["symbol"]
            new_price = update["price"]
            
            # 1. Update in-memory Redis-like cache
            prices_cache[symbol] = {
                "price": update["price"],
                "previous_close": update["previous_close"],
                "day_open": update["day_open"],
                "day_high": update["day_high"],
                "day_low": update["day_low"],
                "volume": update["volume"],
                "company_name": update["company_name"]
            }
            
            # 2. Append to price history, keeping last 500 data points
            price_history[symbol].append({
                "price": new_price,
                "timestamp": update["timestamp"]
            })
            if len(price_history[symbol]) > 500:
                price_history[symbol].pop(0)
                
            # 3. Broadcast price update via WebSockets
            await manager.broadcast({
                "type": "price_update",
                "data": {
                    **update,
                    "market_status": get_market_status()
                }
            })
            
            # 4. Check active alert rules
            triggered_alerts = []
            for alert_id, rule in list(alert_rules.items()):
                if not rule["active"] or rule["symbol"] != symbol:
                    continue
                
                is_triggered = False
                if rule["condition"] == ">" and new_price > rule["threshold"]:
                    is_triggered = True
                elif rule["condition"] == "<" and new_price < rule["threshold"]:
                    is_triggered = True
                    
                if is_triggered:
                    # Deactivate the alert so it only triggers once
                    rule["active"] = False
                    
                    alert_event = {
                        "id": str(uuid.uuid4()),
                        "alert_id": alert_id,
                        "symbol": symbol,
                        "condition": rule["condition"],
                        "threshold": rule["threshold"],
                        "price": new_price,
                        "timestamp": datetime.now().isoformat()
                    }
                    triggered_alerts.append(alert_event)
                    triggered_alerts_history.insert(0, alert_event) # Add to head of log
                    
                    # Cap alert history at 50 entries
                    if len(triggered_alerts_history) > 50:
                        triggered_alerts_history.pop()
                        
                    logger.info(f"ALERT TRIGGERED: {symbol} crossed threshold {rule['condition']} {rule['threshold']} (Current: {new_price})")
            
            # 5. Broadcast triggered alerts to WebSockets immediately
            for alert_event in triggered_alerts:
                await manager.broadcast({
                    "type": "alert_triggered",
                    "data": alert_event
                })
                
            # Acknowledge queue item task completion
            update_queue.task_done()
            
    except asyncio.CancelledError:
        logger.info("Price Consumer task canceled.")
    except Exception as e:
        logger.error(f"Error in Price Consumer: {e}", exc_info=True)


# --- LIFESPAN MANAGEMENT ---
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Handles startup and shutdown events for background tasks."""
    # Startup: Fetch initial real stock and index prices from Yahoo Finance to calibrate references
    logger.info("Fetching initial real-time stock and index prices from Yahoo Finance...")
    for symbol in ALL_SYMBOLS:
        data = await fetch_yfinance_data_async(symbol)
        if data:
            prices_cache[symbol] = data
            # Calibrate INITIAL_PRICES to the current fetched price
            INITIAL_PRICES[symbol] = data["price"]
            
            # Fetch today's 1-minute historical candles to seed the chart history
            history = await fetch_yfinance_history_async(symbol)
            if history:
                price_history[symbol] = history
                logger.info(f"Initialized {symbol} price cache and loaded {len(history)} historical candles from yfinance")
            else:
                price_history[symbol] = [{"price": data["price"], "timestamp": datetime.now().isoformat()}]
                logger.info(f"Initialized {symbol} price cache (no historical candles found)")
        else:
            logger.warning(f"Could not fetch initial price data for {symbol}, using default fallbacks")

    # Launch background consumer and producer tasks
    producer_task = asyncio.create_task(price_producer())
    consumer_task = asyncio.create_task(price_consumer())
    
    yield
    
    # Shutdown: Clean up background tasks
    logger.info("Shutting down background tasks...")
    producer_task.cancel()
    consumer_task.cancel()
    
    # Wait for tasks to clean up
    await asyncio.gather(producer_task, consumer_task, return_exceptions=True)
    logger.info("Background tasks shut down successfully.")


# --- FASTAPI APP SETUP ---
app = FastAPI(
    title="Real-Time Market Data Streamer",
    description="Simulated real-time stock feed and alert system",
    lifespan=lifespan
)

# Serves CSS, JS, and image assets from the /static folder
app.mount("/static", StaticFiles(directory="static"), name="static")


# --- HTML PAGE ENDPOINT ---
@app.get("/", response_class=HTMLResponse)
async def get_dashboard():
    """Serves the main application SPA dashboard."""
    try:
        with open("static/index.html", "r", encoding="utf-8") as f:
            html_content = f.read()
        return HTMLResponse(content=html_content, status_code=200)
    except FileNotFoundError:
        return HTMLResponse(
            content="<h3>Error: static/index.html not found. Please build the frontend components.</h3>",
            status_code=404
        )


# --- REST API: ALERTS CRUD & STOCKS ---
@app.get("/api/stocks")
async def get_stocks_status():
    """Returns the latest price, reference price, session change, and price history."""
    response_data = []
    for symbol in SUPPORTED_SYMBOLS:
        details = prices_cache[symbol]
        price = details["price"]
        prev_close = details["previous_close"]
        change = round(price - prev_close, 2)
        change_pct = round((change / prev_close) * 100, 2)
        
        response_data.append({
            "symbol": symbol,
            "price": price,
            "previous_close": prev_close,
            "day_open": details["day_open"],
            "day_high": details["day_high"],
            "day_low": details["day_low"],
            "volume": details["volume"],
            "company_name": details["company_name"],
            "change": change,
            "change_pct": change_pct,
            "history": price_history[symbol]
        })
    return {"stocks": response_data}


@app.get("/api/alerts")
async def get_alerts():
    """Retrieves all alert rules."""
    return list(alert_rules.values())


@app.post("/api/alerts", status_code=status.HTTP_201_CREATED)
async def create_alert(alert_data: AlertCreate):
    """Creates a new stock threshold alert rule."""
    alert_id = str(uuid.uuid4())
    new_rule = {
        "id": alert_id,
        "symbol": alert_data.symbol,
        "condition": alert_data.condition,
        "threshold": alert_data.threshold,
        "active": True,
        "created_at": datetime.now().isoformat()
    }
    alert_rules[alert_id] = new_rule
    logger.info(f"Created alert rule: {new_rule}")
    
    # Broadcast rules list update to all connected WebSockets
    await manager.broadcast({
        "type": "alert_rules_updated",
        "data": list(alert_rules.values())
    })
    
    return new_rule


@app.delete("/api/alerts/{alert_id}")
async def delete_alert(alert_id: str):
    """Deletes/removes an existing alert rule by its unique ID."""
    if alert_id not in alert_rules:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Alert rule with ID {alert_id} not found."
        )
    
    deleted_rule = alert_rules.pop(alert_id)
    logger.info(f"Deleted alert rule: {deleted_rule}")
    
    # Broadcast rules list update to all connected WebSockets
    await manager.broadcast({
        "type": "alert_rules_updated",
        "data": list(alert_rules.values())
    })
    
    return {"message": f"Alert rule {alert_id} successfully deleted."}


@app.get("/api/alerts/history")
async def get_alerts_history():
    """Retrieves history of triggered alerts."""
    return triggered_alerts_history


# --- WEBSOCKET STREAMING ---
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """
    WebSocket endpoint for real-time data streaming.
    Streams live prices and triggered alerts directly to clients.
    """
    await manager.connect(websocket)
    
    # On connection, send the initial system state to populate the dashboard immediately
    initial_state = {
        "type": "initial_state",
        "data": {
            "prices": {
                symbol: {
                    "price": prices_cache[symbol]["price"],
                    "previous_close": prices_cache[symbol]["previous_close"],
                    "day_open": prices_cache[symbol]["day_open"],
                    "day_high": prices_cache[symbol]["day_high"],
                    "day_low": prices_cache[symbol]["day_low"],
                    "volume": prices_cache[symbol]["volume"],
                    "company_name": prices_cache[symbol]["company_name"],
                    "change": round(prices_cache[symbol]["price"] - prices_cache[symbol]["previous_close"], 2),
                    "change_pct": round(((prices_cache[symbol]["price"] - prices_cache[symbol]["previous_close"]) / prices_cache[symbol]["previous_close"]) * 100, 2) if prices_cache[symbol]["previous_close"] > 0 else 0.0,
                    "history": price_history[symbol]
                }
                for symbol in ALL_SYMBOLS
            },
            "alerts": list(alert_rules.values()),
            "triggered_alerts": triggered_alerts_history,
            "market_status": get_market_status()
        }
    }
    await websocket.send_json(initial_state)
    
    try:
        # Keep connection open. Read client messages if any (not strictly needed, but keeps loop alive)
        while True:
            data = await websocket.receive_text()
            # Handle user incoming ping or messages if needed
            pass
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        logger.error(f"WebSocket communication error: {e}")
        manager.disconnect(websocket)
