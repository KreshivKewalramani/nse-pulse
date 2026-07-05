/**
 * Real-Time Market Data Streamer - Frontend Controller
 * 
 * Manages:
 * 1. WebSocket connection & automatic reconnection logic.
 * 2. In-memory data states (prices, active rules, logs).
 * 3. Dynamic DOM updates and visual flash feedback on price changes.
 * 4. Chart.js real-time line chart rendering with sleek dark gradients.
 * 5. REST API interactions for alert configurations.
 */

// --- GLOBAL STATE ---
let socket = null;
let activeSymbol = "RELIANCE.NS"; // Selected stock for main chart
let stockData = {};              // Local cache of current stock prices/details
let alertRules = [];             // Local list of active alert rules
let trendChart = null;           // Chart.js instance
let reconnectTimeout = null;

// Full company names mapping for UI readability
const COMPANY_NAMES = {
    "RELIANCE.NS": "Reliance Industries Ltd",
    "TCS.NS": "Tata Consultancy Services Ltd",
    "INFY.NS": "Infosys Ltd",
    "HDFCBANK.NS": "HDFC Bank Ltd",
    "ICICIBANK.NS": "ICICI Bank Ltd",
    "SBIN.NS": "State Bank of India",
    "^NSEI": "NIFTY 50",
    "^BSESN": "SENSEX"
};

// --- DOM ELEMENTS ---
const connectionBadge = document.getElementById("connection-badge");
const connectionStatusText = document.getElementById("connection-status-text");
const stockGrid = document.getElementById("stock-grid");
const chartStockSymbol = document.getElementById("chart-stock-symbol");
const chartPriceDisplay = document.getElementById("chart-price-display");
const createAlertForm = document.getElementById("create-alert-form");
const activeAlertsList = document.getElementById("active-alerts-list");
const alertsLogFeed = document.getElementById("alerts-log-feed");
const clearLogBtn = document.getElementById("clear-log-btn");

// --- INITIALIZATION ---
document.addEventListener("DOMContentLoaded", () => {
    // 1. Initialize Chart.js
    initChart();
    
    // 2. Connect to WebSocket Server
    connectWebSocket();
    
    // 3. Register Event Listeners
    setupEventListeners();
    
    // 4. Initialize Lucide Icons
    lucide.createIcons();
    
    // 5. Initialize terminal clock, search, latency, news
    initTerminalAddons();
});

// --- WEBSOCKET CONNECTION ---
function connectWebSocket() {
    // Determine WS protocol based on page protocol (ws:// or wss://)
    const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${protocol}//${window.location.host}/ws`;
    
    console.log(`Connecting to WebSocket: ${wsUrl}`);
    updateConnectionStatus("reconnecting");
    
    socket = new WebSocket(wsUrl);
    
    socket.onopen = () => {
        console.log("WebSocket connected successfully.");
        updateConnectionStatus("connected");
        if (reconnectTimeout) {
            clearTimeout(reconnectTimeout);
            reconnectTimeout = null;
        }
    };
    
    socket.onmessage = (event) => {
        try {
            const message = JSON.parse(event.data);
            handleServerMessage(message);
        } catch (err) {
            console.error("Error parsing WebSocket message:", err, event.data);
        }
    };
    
    socket.onclose = (event) => {
        console.warn(`WebSocket closed. Code: ${event.code}. Reconnecting in 3s...`);
        updateConnectionStatus("disconnected");
        scheduleReconnect();
    };
    
    socket.onerror = (error) => {
        console.error("WebSocket error observed:", error);
        socket.close(); // Trigger onclose reconnect logic
    };
}

function scheduleReconnect() {
    if (!reconnectTimeout) {
        reconnectTimeout = setTimeout(() => {
            connectWebSocket();
        }, 3000);
    }
}

function updateConnectionStatus(status) {
    connectionBadge.className = "badge";
    if (status === "connected") {
        connectionBadge.classList.add("badge-connected");
        connectionStatusText.textContent = "Connected";
    } else if (status === "disconnected") {
        connectionBadge.classList.add("badge-disconnected");
        connectionStatusText.textContent = "Disconnected";
    } else if (status === "reconnecting") {
        connectionBadge.classList.add("badge-reconnecting");
        connectionStatusText.textContent = "Connecting...";
    }
}

// --- SERVER EVENT ROUTER ---
function handleServerMessage(message) {
    const { type, data } = message;
    
    switch (type) {
        case "initial_state":
            // Full data dump on initial connection
            stockData = data.prices;
            alertRules = data.alerts;
            
            // Update company name mappings dynamically from initial state
            Object.keys(stockData).forEach(sym => {
                if (stockData[sym].company_name) {
                    COMPANY_NAMES[sym] = stockData[sym].company_name;
                }
            });
            
            renderStockGrid();
            
            // Populate indices widgets
            if (stockData["^NSEI"]) {
                const n = stockData["^NSEI"];
                updateIndexWidget("^NSEI", n.price, n.change, n.change_pct);
            }
            if (stockData["^BSESN"]) {
                const s = stockData["^BSESN"];
                updateIndexWidget("^BSESN", s.price, s.change, s.change_pct);
            }
            
            // Populate Bank Nifty approximation
            updateBankNiftyIndex();
            
            // Populate market status badge
            updateMarketStatus(data.market_status);
            
            // Populate stats
            updateMarketStatistics();
            
            // Update last synced time
            updateLastSyncedTime();
            
            renderActiveAlertRules(alertRules);
            renderTriggeredAlertsLog(data.triggered_alerts, true);
            
            // Render trend chart for current active stock
            loadChartData(activeSymbol);
            break;
            
        case "price_update":
            handlePriceUpdate(data);
            break;
            
        case "alert_triggered":
            handleAlertTriggered(data);
            break;
            
        case "alert_rules_updated":
            // Triggered when REST requests add or delete rules
            alertRules = data;
            renderActiveAlertRules(alertRules);
            break;
            
        default:
            console.log("Unhandled event type:", type);
    }
}

// Helper to update the last synced time badge
function updateLastSyncedTime(timestamp) {
    const syncEl = document.getElementById("last-synced-time");
    if (!syncEl) return;
    
    const date = timestamp ? new Date(timestamp) : new Date();
    const istTime = date.toLocaleTimeString('en-US', {
        timeZone: 'Asia/Kolkata',
        hour12: false,
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit'
    });
    syncEl.textContent = `${istTime} IST`;
}

// Helper to update NIFTY and SENSEX widgets
function updateIndexWidget(symbol, price, change, change_pct) {
    const isNifty = symbol === "^NSEI";
    const prefix = isNifty ? "nifty" : "sensex";
    
    const valEl = document.getElementById(`${prefix}-val`);
    const changeEl = document.getElementById(`${prefix}-change`);
    
    if (valEl && changeEl) {
        valEl.textContent = `₹${price.toLocaleString('en-IN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
        const isUp = change >= 0;
        const trendClass = isUp ? "text-success" : "text-danger";
        changeEl.textContent = `${isUp ? '+' : ''}${change.toFixed(2)} (${change_pct.toFixed(2)}%)`;
        changeEl.className = `index-change ${trendClass}`;
    }
}

// Helper to update Market Status Indicator
function updateMarketStatus(status) {
    const badge = document.getElementById("market-status-badge");
    const textEl = document.getElementById("market-status-text");
    if (!badge || !textEl) return;
    
    badge.className = "badge";
    if (status === "LIVE") {
        badge.classList.add("badge-connected");
        textEl.textContent = "Market: LIVE";
    } else {
        badge.classList.add("badge-disconnected");
        textEl.textContent = "Market: CLOSED";
    }
}

// --- PRICE UPDATES HANDLING ---
function handlePriceUpdate(update) {
    const { symbol, price, change, change_pct, timestamp } = update;
    
    // Update last synced time
    updateLastSyncedTime(timestamp);
    
    // Check if we already have previous data to determine flash type
    const oldPrice = stockData[symbol] ? stockData[symbol].price : null;
    
    // Update local store
    if (!stockData[symbol]) {
        stockData[symbol] = { price, change, change_pct, history: [] };
    }
    
    stockData[symbol].price = price;
    stockData[symbol].change = change;
    stockData[symbol].change_pct = change_pct;
    stockData[symbol].day_open = update.day_open;
    stockData[symbol].day_high = update.day_high;
    stockData[symbol].day_low = update.day_low;
    stockData[symbol].volume = update.volume;
    if (update.company_name) {
        stockData[symbol].company_name = update.company_name;
        COMPANY_NAMES[symbol] = update.company_name;
    }
    
    // Maintain a rolling history in the client cache as well
    if (!stockData[symbol].history) {
        stockData[symbol].history = [];
    }
    stockData[symbol].history.push({ price, timestamp });
    if (stockData[symbol].history.length > 500) {
        stockData[symbol].history.shift();
    }
    
    // Update Market Status
    if (update.market_status) {
        updateMarketStatus(update.market_status);
    }
    
    // If it's an index update, render via the summary bar instead of the grid
    if (symbol === "^NSEI" || symbol === "^BSESN") {
        updateIndexWidget(symbol, price, change, change_pct);
        return;
    }
    
    // Update the DOM elements for this stock card
    updateStockCardDOM(symbol, price, change, change_pct, oldPrice);
    
    // Update Bank Nifty index
    updateBankNiftyIndex();
    
    // Update stats
    updateMarketStatistics();
    
    // If this stock is currently selected on the main chart, update the chart
    if (symbol === activeSymbol) {
        chartPriceDisplay.textContent = `₹${price.toFixed(2)}`;
        chartPriceDisplay.className = `chart-price ${change >= 0 ? 'text-success' : 'text-danger'}`;
        pushChartTick(timestamp, price);
    }
}

// --- ALERTS TRIGGER LOGIC ---
function handleAlertTriggered(alertEvent) {
    // 1. Add alert banner to the top of feed log
    renderTriggeredAlertsLog([alertEvent], false);
    
    // 2. Play subtle UI alert sound (via synthesize beep with Web Audio API)
    playAlertSound();
    
    // 3. Trigger alert notification visual flash on the page
    flashAlertBanner();
    
    // 4. Reload active rules from server (since triggered alert was deactivated)
    fetchActiveAlerts();
}

function playAlertSound() {
    try {
        const audioCtx = new (window.AudioContext || window.webkitAudioContext)();
        
        // Quick high-low beep notification
        const playBeep = (freq, duration, delay) => {
            setTimeout(() => {
                const osc = audioCtx.createOscillator();
                const gain = audioCtx.createGain();
                osc.connect(gain);
                gain.connect(audioCtx.destination);
                
                osc.type = "sine";
                osc.frequency.value = freq;
                gain.gain.setValueAtTime(0.12, audioCtx.currentTime);
                gain.gain.exponentialRampToValueAtTime(0.01, audioCtx.currentTime + duration);
                
                osc.start();
                osc.stop(audioCtx.currentTime + duration);
            }, delay);
        };
        
        playBeep(880, 0.15, 0);   // Note A5
        playBeep(1109, 0.25, 100); // Note C#6
    } catch (e) {
        console.warn("Audio Context beep blocker: Needs user interaction first.", e);
    }
}

function flashAlertBanner() {
    const alertsLogHeader = document.querySelector(".alerts-log-section h2");
    alertsLogHeader.style.color = "var(--color-warning)";
    alertsLogHeader.style.textShadow = "0 0 10px rgba(245, 158, 11, 0.6)";
    
    setTimeout(() => {
        alertsLogHeader.style.color = "";
        alertsLogHeader.style.textShadow = "";
    }, 1500);
}

// --- DOM RENDER FUNCTIONS ---

// Render all Stock Grid Cards
function renderStockGrid() {
    stockGrid.innerHTML = "";
    
    Object.keys(stockData).forEach(symbol => {
        // Skip index tickers from rendering inside the stock cards grid
        if (symbol === "^NSEI" || symbol === "^BSESN") return;
        
        const item = stockData[symbol];
        const change = item.change !== undefined ? item.change : 0;
        const pct = item.change_pct !== undefined ? item.change_pct : 0;
        const isUp = change >= 0;
        const trendClass = isUp ? "text-success" : "text-danger";
        const timeString = item.timestamp ? new Date(item.timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '-';
        
        const card = document.createElement("div");
        card.id = `card-${symbol}`;
        card.className = `stock-card ${symbol === activeSymbol ? 'active' : ''}`;
        card.onclick = () => selectActiveStock(symbol);
        
        card.innerHTML = `
            <div class="stock-card-header">
                <div>
                    <span class="stock-symbol">${symbol}</span>
                    <div class="stock-name">${COMPANY_NAMES[symbol] || item.company_name || symbol}</div>
                </div>
                <div class="stock-card-price-group">
                    <span id="price-${symbol}" class="stock-price-value">₹${item.price.toLocaleString('en-IN', { minimumFractionDigits: 2 })}</span>
                    <span id="change-${symbol}" class="stock-change-badge ${trendClass}">
                        ${isUp ? '+' : ''}${pct.toFixed(2)}%
                    </span>
                </div>
            </div>
            <div class="stock-card-details">
                <div class="detail-item"><span>Open</span> <span class="detail-open">₹${item.day_open ? item.day_open.toLocaleString('en-IN', { minimumFractionDigits: 2 }) : '-'}</span></div>
                <div class="detail-item"><span>High</span> <span class="detail-high">₹${item.day_high ? item.day_high.toLocaleString('en-IN', { minimumFractionDigits: 2 }) : '-'}</span></div>
                <div class="detail-item"><span>Low</span> <span class="detail-low">₹${item.day_low ? item.day_low.toLocaleString('en-IN', { minimumFractionDigits: 2 }) : '-'}</span></div>
                <div class="detail-item"><span>Volume</span> <span class="detail-vol">${item.volume ? item.volume.toLocaleString('en-IN') : '-'}</span></div>
            </div>
            <div class="stock-card-footer">
                <span>Updated:</span> <span class="detail-update-time">${timeString}</span>
            </div>
        `;
        stockGrid.appendChild(card);
    });
    
    lucide.createIcons();
}

// Updates an existing card's numerical states and fires a brief glow animation
function updateStockCardDOM(symbol, price, change, change_pct, oldPrice) {
    const card = document.getElementById(`card-${symbol}`);
    const priceEl = document.getElementById(`price-${symbol}`);
    const changeEl = document.getElementById(`change-${symbol}`);
    
    if (!card || !priceEl || !changeEl) {
        // If DOM isn't rendered yet, reconstruct
        renderStockGrid();
        return;
    }
    
    const isUp = change >= 0;
    const trendClass = isUp ? "text-success" : "text-danger";
    
    priceEl.textContent = `₹${price.toLocaleString('en-IN', { minimumFractionDigits: 2 })}`;
    changeEl.textContent = `${isUp ? '+' : ''}${change_pct.toFixed(2)}%`;
    
    // Update text colors
    priceEl.className = "stock-price-value";
    changeEl.className = `stock-change-badge ${trendClass}`;
    
    // Update sub details if present
    const openEl = card.querySelector(".detail-open");
    const highEl = card.querySelector(".detail-high");
    const lowEl = card.querySelector(".detail-low");
    const volEl = card.querySelector(".detail-vol");
    const updateTimeEl = card.querySelector(".detail-update-time");
    
    const details = stockData[symbol];
    if (details) {
        if (openEl && details.day_open) openEl.textContent = `₹${details.day_open.toLocaleString('en-IN', { minimumFractionDigits: 2 })}`;
        if (highEl && details.day_high) highEl.textContent = `₹${details.day_high.toLocaleString('en-IN', { minimumFractionDigits: 2 })}`;
        if (lowEl && details.day_low) lowEl.textContent = `₹${details.day_low.toLocaleString('en-IN', { minimumFractionDigits: 2 })}`;
        if (volEl && details.volume) volEl.textContent = details.volume.toLocaleString('en-IN');
        if (updateTimeEl && details.timestamp) {
            updateTimeEl.textContent = new Date(details.timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
        }
    }
    
    // Apply flash effect if price changed
    if (oldPrice !== null && oldPrice !== price) {
        card.classList.remove("flash-up", "flash-down");
        // Force reflow to restart CSS animation
        void card.offsetWidth;
        card.classList.add(price > oldPrice ? "flash-up" : "flash-down");
    }
}

// Render active alert rules inside rules table
function renderActiveAlertRules(rules) {
    activeAlertsList.innerHTML = "";
    
    const activeRules = rules.filter(r => r.active);
    
    if (activeRules.length === 0) {
        activeAlertsList.innerHTML = `
            <tr>
                <td colspan="4" class="empty-state">No active alert rules configured</td>
            </tr>
        `;
        return;
    }
    
    activeRules.forEach(rule => {
        const row = document.createElement("tr");
        const condSymbol = rule.condition === ">" ? "≥" : "≤";
        const condClass = rule.condition === ">" ? "text-success" : "text-danger";
        
        row.innerHTML = `
            <td class="rule-symbol">${rule.symbol}</td>
            <td class="${condClass}">${condSymbol}</td>
            <td class="rule-val">₹${rule.threshold.toFixed(2)}</td>
            <td>
                <button class="btn-delete" onclick="deleteAlertRule('${rule.id}')" title="Delete alert rule">
                    <i data-lucide="trash-2" style="width: 0.85rem; height: 0.85rem;"></i>
                </button>
            </td>
        `;
        activeAlertsList.appendChild(row);
    });
    
    lucide.createIcons();
}

// Render alerts log entries
function renderTriggeredAlertsLog(triggeredAlerts, clearFirst = false) {
    const emptyLog = alertsLogFeed.querySelector(".empty-log-state");
    
    if (clearFirst) {
        // Remove everything except the empty state
        const items = alertsLogFeed.querySelectorAll(".alert-log-item");
        items.forEach(el => el.remove());
        
        if (triggeredAlerts.length === 0) {
            if (emptyLog) emptyLog.style.display = "flex";
            return;
        }
    }
    
    if (triggeredAlerts.length > 0 && emptyLog) {
        emptyLog.style.display = "none";
    }
    
    triggeredAlerts.forEach(alert => {
        const time = new Date(alert.timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
        const item = document.createElement("div");
        const condText = alert.condition === ">" ? "crossed above" : "dropped below";
        
        item.className = "alert-log-item";
        item.innerHTML = `
            <div>
                <span class="alert-log-symbol">${alert.symbol}</span>
                <span class="alert-log-desc">${condText} ₹${alert.threshold.toFixed(2)} (Trig: ₹${alert.price.toFixed(2)})</span>
            </div>
            <div class="alert-log-time">${time}</div>
        `;
        
        if (clearFirst) {
            // Append to bottom (since we are loading full history from index 0 = newest)
            alertsLogFeed.appendChild(item);
        } else {
            // Prepend new live alerts to the top
            alertsLogFeed.insertBefore(item, alertsLogFeed.firstChild);
        }
    });
    
    lucide.createIcons();
}

// --- REST CLIENT INTERACTIONS ---

async function fetchActiveAlerts() {
    try {
        const res = await fetch("/api/alerts");
        if (res.ok) {
            alertRules = await res.json();
            renderActiveAlertRules(alertRules);
        }
    } catch (err) {
        console.error("Failed to load active rules from API:", err);
    }
}

async function createAlertRule(e) {
    e.preventDefault();
    
    const symbol = document.getElementById("alert-symbol").value;
    const condition = document.getElementById("alert-condition").value;
    const threshold = parseFloat(document.getElementById("alert-threshold").value);
    
    if (!symbol || !condition || isNaN(threshold) || threshold <= 0) {
        alert("Please enter valid alert configurations.");
        return;
    }
    
    try {
        const res = await fetch("/api/alerts", {
            method: "POST",
            headers: {
                "Content-Type": "application/json"
            },
            body: JSON.stringify({ symbol, condition, threshold })
        });
        
        if (res.ok) {
            const newRule = await res.json();
            // Reset price field
            document.getElementById("alert-threshold").value = "";
            console.log("Successfully registered alert:", newRule);
        } else {
            const errData = await res.json();
            alert(`Error: ${errData.detail || 'Could not register alert.'}`);
        }
    } catch (err) {
        console.error("Error creating alert:", err);
        alert("Failed to send request. Check server status.");
    }
}

async function deleteAlertRule(alertId) {
    try {
        const res = await fetch(`/api/alerts/${alertId}`, {
            method: "DELETE"
        });
        
        if (res.ok) {
            console.log(`Alert rule ${alertId} successfully deleted.`);
            // Local state will be updated via the WebSocket 'alert_rules_updated' broadcast
        } else {
            alert("Error: Rule could not be deleted from server.");
        }
    } catch (err) {
        console.error("Failed to delete alert rule:", err);
    }
}

function clearLogFeed() {
    renderTriggeredAlertsLog([], true);
}

function selectActiveStock(symbol) {
    if (activeSymbol === symbol) return;
    
    // Remove active styles on old card
    const oldCard = document.getElementById(`card-${activeSymbol}`);
    if (oldCard) oldCard.classList.remove("active");
    
    activeSymbol = symbol;
    
    // Add active styles on new card
    const newCard = document.getElementById(`card-${symbol}`);
    if (newCard) newCard.classList.add("active");
    
    // Reload chart
    loadChartData(symbol);
}

function setupEventListeners() {
    createAlertForm.addEventListener("submit", createAlertRule);
    clearLogBtn.addEventListener("click", clearLogFeed);
}

// --- CUSTOM CHART TOOLTIP CALLBACK ---
function customTooltipCallback(context) {
    // Tooltip Element
    let tooltipEl = document.getElementById('chart-custom-tooltip');

    // Create element on first render
    if (!tooltipEl) {
        tooltipEl = document.createElement('div');
        tooltipEl.id = 'chart-custom-tooltip';
        tooltipEl.className = 'custom-chart-tooltip';
        document.body.appendChild(tooltipEl);
    }

    const tooltipModel = context.tooltip;
    
    // Hide if no tooltip
    if (tooltipModel.opacity === 0) {
        tooltipEl.style.opacity = 0;
        return;
    }

    // Set caret Position
    tooltipEl.classList.remove('above', 'below', 'no-transform');
    if (tooltipModel.yAlign) {
        tooltipEl.classList.add(tooltipModel.yAlign);
    } else {
        tooltipEl.classList.add('no-transform');
    }

    // Find active hovered element index
    const activeElements = trendChart.getActiveElements();
    if (activeElements.length > 0) {
        const element = activeElements[0];
        const index = element.index;
        
        const priceVal = trendChart.data.datasets[0].data[index];
        const timeLabel = trendChart.data.labels[index];
        
        const details = stockData[activeSymbol] || {};
        const companyName = details.company_name || COMPANY_NAMES[activeSymbol] || activeSymbol;
        const prevClose = details.previous_close ? `₹${details.previous_close.toLocaleString('en-IN', { minimumFractionDigits: 2 })}` : '-';
        const dayOpen = details.day_open ? `₹${details.day_open.toLocaleString('en-IN', { minimumFractionDigits: 2 })}` : '-';
        const dayHigh = details.day_high ? `₹${details.day_high.toLocaleString('en-IN', { minimumFractionDigits: 2 })}` : '-';
        const dayLow = details.day_low ? `₹${details.day_low.toLocaleString('en-IN', { minimumFractionDigits: 2 })}` : '-';
        const volume = details.volume ? details.volume.toLocaleString('en-IN') : '-';
        
        tooltipEl.innerHTML = `
            <div class="tooltip-header">
                <span class="tooltip-dot"></span>
                <span class="tooltip-title">${companyName}</span>
                <span class="tooltip-symbol">${activeSymbol}</span>
            </div>
            <div class="tooltip-time">${timeLabel}</div>
            <div class="tooltip-grid">
                <div class="tooltip-item"><span>Price</span> <span class="text-primary-color">₹${priceVal.toLocaleString('en-IN', { minimumFractionDigits: 2 })}</span></div>
                <div class="tooltip-item"><span>Open</span> <span>${dayOpen}</span></div>
                <div class="tooltip-item"><span>High</span> <span>${dayHigh}</span></div>
                <div class="tooltip-item"><span>Low</span> <span>${dayLow}</span></div>
                <div class="tooltip-item"><span>Prev Close</span> <span>${prevClose}</span></div>
                <div class="tooltip-item"><span>Volume</span> <span>${volume}</span></div>
            </div>
        `;
    }

    const position = context.chart.canvas.getBoundingClientRect();

    // Display, position, and set styles for font
    tooltipEl.style.opacity = 1;
    tooltipEl.style.left = position.left + window.pageXOffset + tooltipModel.caretX + 15 + 'px';
    tooltipEl.style.top = position.top + window.pageYOffset + tooltipModel.caretY - 15 + 'px';
}

// --- TRADING TERMINAL PLUGINS (Crosshairs, Live Lines, Axis Pills) ---
const tradingTerminalPlugin = {
    id: 'tradingTerminalPlugin',
    afterDatasetsDraw(chart, args, options) {
        const { ctx, chartArea, scales } = chart;
        if (!chartArea || !stockData[activeSymbol]) return;
        
        const activeStock = stockData[activeSymbol];
        
        // --- 1. PREVIOUS CLOSE LINE & LABEL ---
        const prevClose = activeStock.previous_close;
        if (prevClose) {
            const yPrev = scales.y.getPixelForValue(prevClose);
            if (yPrev >= chartArea.top && yPrev <= chartArea.bottom) {
                ctx.save();
                ctx.strokeStyle = 'rgba(156, 163, 175, 0.35)'; // Soft grey
                ctx.lineWidth = 1;
                ctx.setLineDash([5, 3]);
                ctx.beginPath();
                ctx.moveTo(chartArea.left, yPrev);
                ctx.lineTo(chartArea.right, yPrev);
                ctx.stroke();
                
                // Draw label on the right y-axis margin
                ctx.font = '10px "Inter", sans-serif';
                const labelText = "Prev Close";
                const textWidth = ctx.measureText(labelText).width;
                const labelWidth = textWidth + 8;
                const labelHeight = 16;
                const lx = chartArea.right + 2;
                const ly = yPrev - labelHeight / 2;
                
                ctx.fillStyle = '#1f2937'; // Slate 800
                ctx.beginPath();
                ctx.roundRect(lx, ly, labelWidth, labelHeight, 3);
                ctx.fill();
                
                ctx.fillStyle = '#9ca3af'; // Grey 400
                ctx.textAlign = 'left';
                ctx.textBaseline = 'middle';
                ctx.fillText(labelText, lx + 4, yPrev);
                ctx.restore();
            }
        }
        
        // --- 2. LIVE PRICE LINE & LABEL ---
        const currentPrice = activeStock.price;
        if (currentPrice) {
            const yVal = scales.y.getPixelForValue(currentPrice);
            if (yVal >= chartArea.top && yVal <= chartArea.bottom) {
                const isUp = activeStock.change >= 0;
                ctx.save();
                ctx.strokeStyle = isUp ? 'rgba(16, 185, 129, 0.7)' : 'rgba(244, 63, 94, 0.7)';
                ctx.lineWidth = 1.5;
                ctx.beginPath();
                ctx.moveTo(chartArea.left, yVal);
                ctx.lineTo(chartArea.right, yVal);
                ctx.stroke();
                
                // Draw label on the right y-axis margin
                ctx.font = 'bold 10px "JetBrains Mono", monospace';
                const labelText = `₹${currentPrice.toFixed(2)}`;
                const textWidth = ctx.measureText(labelText).width;
                const labelWidth = textWidth + 10;
                const labelHeight = 18;
                const lx = chartArea.right + 2;
                const ly = yVal - labelHeight / 2;
                
                ctx.fillStyle = isUp ? '#10b981' : '#f43f5e'; // Green or Red
                
                // Add soft shadow for premium look
                ctx.shadowColor = 'rgba(0, 0, 0, 0.3)';
                ctx.shadowBlur = 4;
                ctx.shadowOffsetY = 1;
                
                ctx.beginPath();
                ctx.roundRect(lx, ly, labelWidth, labelHeight, 3);
                ctx.fill();
                
                // Draw white text
                ctx.shadowBlur = 0;
                ctx.shadowOffsetY = 0;
                ctx.fillStyle = '#ffffff';
                ctx.textAlign = 'left';
                ctx.textBaseline = 'middle';
                ctx.fillText(labelText, lx + 5, yVal);
                ctx.restore();
            }
        }
        
        // --- 3. CROSSHAIR & HOVER MARKER & PILLS ---
        const activeElements = chart.getActiveElements();
        if (activeElements.length > 0) {
            const element = activeElements[0];
            const x = element.element.x;
            const y = element.element.y;
            const index = element.index;
            
            // Draw crosshair lines
            ctx.save();
            ctx.strokeStyle = 'rgba(156, 163, 175, 0.3)';
            ctx.lineWidth = 1;
            ctx.setLineDash([4, 4]);
            
            // Vertical line
            ctx.beginPath();
            ctx.moveTo(x, chartArea.top);
            ctx.lineTo(x, chartArea.bottom);
            ctx.stroke();
            
            // Horizontal line
            ctx.beginPath();
            ctx.moveTo(chartArea.left, y);
            ctx.lineTo(chartArea.right, y);
            ctx.stroke();
            ctx.restore();
            
            // Draw Hover Marker with soft glow
            ctx.save();
            ctx.beginPath();
            ctx.shadowBlur = 10;
            ctx.shadowColor = '#6366f1';
            ctx.fillStyle = '#6366f1';
            ctx.arc(x, y, 6, 0, 2 * Math.PI);
            ctx.fill();
            
            // White border
            ctx.shadowBlur = 0;
            ctx.strokeStyle = '#ffffff';
            ctx.lineWidth = 2;
            ctx.stroke();
            ctx.restore();
            
            // Draw X-axis pill (time)
            const timeText = chart.data.labels[index];
            if (timeText) {
                ctx.save();
                ctx.font = '10px "JetBrains Mono", monospace';
                const textWidth = ctx.measureText(timeText).width;
                const pillW = textWidth + 12;
                const pillH = 18;
                const px = x - pillW / 2;
                const py = chartArea.bottom + 4;
                
                ctx.fillStyle = '#6366f1'; // Indigo background
                ctx.beginPath();
                ctx.roundRect(px, py, pillW, pillH, 4);
                ctx.fill();
                
                ctx.fillStyle = '#ffffff';
                ctx.textAlign = 'center';
                ctx.textBaseline = 'middle';
                ctx.fillText(timeText, x, py + pillH / 2);
                ctx.restore();
            }
            
            // Draw Y-axis pill (price)
            const priceVal = chart.data.datasets[0].data[index];
            if (priceVal) {
                const priceText = `₹${priceVal.toFixed(2)}`;
                ctx.save();
                ctx.font = '10px "JetBrains Mono", monospace';
                const textWidth = ctx.measureText(priceText).width;
                const pillW = textWidth + 12;
                const pillH = 18;
                const px = chartArea.left - pillW - 4;
                const py = y - pillH / 2;
                
                ctx.fillStyle = '#6366f1';
                ctx.beginPath();
                ctx.roundRect(px, py, pillW, pillH, 4);
                ctx.fill();
                
                ctx.fillStyle = '#ffffff';
                ctx.textAlign = 'center';
                ctx.textBaseline = 'middle';
                ctx.fillText(priceText, px + pillW / 2, y);
                ctx.restore();
            }
        }
    }
};

// --- REAL-TIME CHART RENDERING (Chart.js) ---
function initChart() {
    const ctx = document.getElementById("stockTrendChart").getContext("2d");
    
    // Configure gradient fill under the line
    const gradient = ctx.createLinearGradient(0, 0, 0, 300);
    gradient.addColorStop(0, "rgba(99, 102, 241, 0.25)");
    gradient.addColorStop(1, "rgba(99, 102, 241, 0.0)");
    
    trendChart = new Chart(ctx, {
        type: 'line',
        plugins: [tradingTerminalPlugin],
        data: {
            labels: [],
            datasets: [{
                label: 'Stock Price (₹)',
                data: [],
                borderColor: '#6366f1',
                borderWidth: 2,
                backgroundColor: gradient,
                fill: true,
                tension: 0.4, // Smoother line interpolation (TradingView style)
                pointRadius: 0, // Hidden by default (drawn dynamically on hover)
                pointHoverRadius: 0 // Hidden on hover (drawn dynamically with glow)
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            layout: {
                padding: {
                    right: 75, // Room for y-axis markers
                    left: 55   // Room for y-axis highlight pills
                }
            },
            interaction: {
                mode: 'index',
                intersect: false
            },
            hover: {
                mode: 'index',
                intersect: false
            },
            plugins: {
                legend: {
                    display: false
                },
                tooltip: {
                    enabled: false, // Disable default tooltip
                    external: customTooltipCallback // Enable professional glassmorphism tooltip
                }
            },
            scales: {
                x: {
                    grid: {
                        color: 'rgba(255, 255, 255, 0.04)',
                        drawTicks: false
                    },
                    border: {
                        display: false // No border lines
                    },
                    ticks: {
                        color: '#6b7280',
                        font: { family: 'Inter', size: 10 },
                        maxTicksLimit: 6
                    }
                },
                y: {
                    grid: {
                        color: 'rgba(255, 255, 255, 0.04)',
                        drawTicks: false
                    },
                    border: {
                        display: false // No border lines
                    },
                    ticks: {
                        color: '#6b7280',
                        font: { family: 'JetBrains Mono', size: 10 },
                        callback: function(value) {
                            return '₹' + value.toFixed(2);
                        }
                    }
                }
            }
        }
    });
}

function loadChartData(symbol) {
    if (!trendChart) return;
    
    // Set headers
    chartStockSymbol.textContent = `${symbol} (${COMPANY_NAMES[symbol] || symbol})`;
    
    const stockInfo = stockData[symbol];
    if (!stockInfo) {
        chartPriceDisplay.textContent = "₹0.00";
        trendChart.data.labels = [];
        trendChart.data.datasets[0].data = [];
        trendChart.update();
        return;
    }
    
    // Update chart values from historical logs
    const history = stockInfo.history || [];
    const change = stockInfo.change !== undefined ? stockInfo.change : 0;
    
    chartPriceDisplay.textContent = `₹${stockInfo.price.toFixed(2)}`;
    chartPriceDisplay.className = `chart-price ${change >= 0 ? 'text-success' : 'text-danger'}`;
    
    const labels = [];
    const prices = [];
    
    history.forEach(item => {
        const time = new Date(item.timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
        labels.push(time);
        prices.push(item.price);
    });
    
    trendChart.data.labels = labels;
    trendChart.data.datasets[0].data = prices;
    trendChart.update();
    
    // Hide chart skeleton overlay once loaded
    const skeleton = document.getElementById("chart-skeleton");
    if (skeleton) {
        skeleton.style.display = "none";
    }
}

function pushChartTick(timestamp, price) {
    if (!trendChart) return;
    
    const time = new Date(timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
    
    trendChart.data.labels.push(time);
    trendChart.data.datasets[0].data.push(price);
    
    // Restrict chart data to last 500 readings (fully supports today's 1-minute candles + new ticks)
    if (trendChart.data.labels.length > 500) {
        trendChart.data.labels.shift();
        trendChart.data.datasets[0].data.shift();
    }
    
    trendChart.update('none'); // Update without full layout recalculation for performance
}

// --- TERMINAL ADDONS & INTEL PANELS ---
function initTerminalAddons() {
    // 1. Clock (IST)
    function updateISTClock() {
        const clockEl = document.getElementById("current-ist-time");
        if (clockEl) {
            const now = new Date();
            const istTime = now.toLocaleTimeString('en-US', {
                timeZone: 'Asia/Kolkata',
                hour12: false,
                hour: '2-digit',
                minute: '2-digit',
                second: '2-digit'
            });
            clockEl.textContent = `${istTime} IST`;
        }
    }
    setInterval(updateISTClock, 1000);
    updateISTClock();
    
    // 2. Latency Monitoring
    async function updateLatency() {
        const latencyEl = document.getElementById("connection-latency");
        if (!latencyEl) return;
        try {
            const start = performance.now();
            await fetch("/api/alerts");
            const duration = Math.round(performance.now() - start);
            latencyEl.textContent = `${duration}ms`;
        } catch (err) {
            latencyEl.textContent = "Offline";
        }
    }
    setInterval(updateLatency, 5000);
    updateLatency();
    
    // 3. Watchlist search filter
    const searchInput = document.getElementById("watchlist-search");
    if (searchInput) {
        searchInput.addEventListener("input", (e) => {
            const query = e.target.value.toLowerCase();
            const cards = document.querySelectorAll(".stock-card");
            cards.forEach(card => {
                const symbol = card.id.replace("card-", "").toLowerCase();
                const name = card.querySelector(".stock-name").textContent.toLowerCase();
                if (symbol.includes(query) || name.includes(query)) {
                    card.style.display = "flex";
                } else {
                    card.style.display = "none";
                }
            });
        });
    }
    
    // 4. Render News Feed
    renderNewsFeed();
}

// News items
const NEWS_ITEMS = [
    { title: "Nifty 50 approaches record high amid strong banking sector momentum", source: "Bloomberg Quint", time: "5m ago" },
    { title: "Reliance Industries announces new solar expansion phase in Gujarat", source: "Mint", time: "15m ago" },
    { title: "Foreign institutional investors (FII) turn net buyers in Indian equities", source: "Economic Times", time: "30m ago" },
    { title: "TCS secure multi-million dollar cloud migration contract with UK retailer", source: "Business Standard", time: "1h ago" },
    { title: "SBI board approves capital raising up to ₹10,000 crores via AT1 bonds", source: "CNBC TV18", time: "2h ago" },
    { title: "IT sector rebounds on positive commentary from global cloud providers", source: "NSE Pulse Analytics", time: "3h ago" }
];

function renderNewsFeed() {
    const newsFeed = document.getElementById("market-news-feed");
    if (!newsFeed) return;
    newsFeed.innerHTML = NEWS_ITEMS.map(item => `
        <div class="news-item">
            <div class="news-meta">
                <span class="news-source">${item.source}</span>
                <span class="news-time">${item.time}</span>
            </div>
            <div class="news-title">${item.title}</div>
        </div>
    `).join("");
}

// Dynamic BANK NIFTY update
function updateBankNiftyIndex() {
    const hdfc = stockData["HDFCBANK.NS"];
    const icici = stockData["ICICIBANK.NS"];
    const sbin = stockData["SBIN.NS"];
    if (hdfc && icici && sbin) {
        const baseBankNifty = 52450.00;
        const avgChangePct = (hdfc.change_pct * 0.45) + (icici.change_pct * 0.35) + (sbin.change_pct * 0.20);
        const change = baseBankNifty * (avgChangePct / 100);
        const price = baseBankNifty + change;
        
        const valEl = document.getElementById("banknifty-val");
        const changeEl = document.getElementById("banknifty-change");
        
        if (valEl && changeEl) {
            valEl.textContent = `₹${price.toLocaleString('en-IN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
            const isUp = change >= 0;
            const trendClass = isUp ? "text-success" : "text-danger";
            changeEl.textContent = `${isUp ? '+' : ''}${change.toFixed(2)} (${avgChangePct.toFixed(2)}%)`;
            changeEl.className = `index-change ${trendClass}`;
        }
    }
}

// Dynamic Market Statistics updates
function updateMarketStatistics() {
    const advDecEl = document.getElementById("stats-adv-dec");
    const topGainerEl = document.getElementById("stats-top-gainer");
    const topLoserEl = document.getElementById("stats-top-loser");
    if (!advDecEl || !topGainerEl || !topLoserEl) return;
    
    let advances = 0;
    let declines = 0;
    let topGainer = null;
    let topLoser = null;
    
    Object.keys(stockData).forEach(symbol => {
        if (symbol === "^NSEI" || symbol === "^BSESN") return;
        const item = stockData[symbol];
        if (item.change_pct !== undefined) {
            if (item.change_pct >= 0) advances++;
            else declines++;
            
            if (!topGainer || item.change_pct > topGainer.change_pct) {
                topGainer = { symbol, change_pct: item.change_pct };
            }
            if (!topLoser || item.change_pct < topLoser.change_pct) {
                topLoser = { symbol, change_pct: item.change_pct };
            }
        }
    });
    
    advDecEl.textContent = `${advances} Adv / ${declines} Dec`;
    if (topGainer) {
        topGainerEl.textContent = `${topGainer.symbol} (+${topGainer.change_pct.toFixed(2)}%)`;
    } else {
        topGainerEl.textContent = "-";
    }
    if (topLoser) {
        topLoserEl.textContent = `${topLoser.symbol} (${topLoser.change_pct.toFixed(2)}%)`;
    } else {
        topLoserEl.textContent = "-";
    }
}
