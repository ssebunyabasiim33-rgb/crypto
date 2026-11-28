# 13A Order Flow Terminal — Python Edition

A Python + React/TypeScript market-analysis terminal for Binance BTC/USDT Spot, with an optional Electron desktop shell. This replacement project contains **no Rust source or Rust build dependency**.

## Implemented modules

- Binance public Spot trades and Level 2 depth stream, using a REST snapshot plus incremental depth updates and sequence-gap resynchronisation.
- Live Smart DOM with bid/ask depth, simple liquidity-wall detection, and observed depth reductions/replenishments.
- Price-aligned liquidity heatmap built from locally sampled depth snapshots (approximately one sample per second), with a selectable history window and fixed $25 price buckets.
- One-minute footprint bars by price bucket with buy/sell aggressor volume, delta, trade counts and a simple stacked-imbalance ratio.
- Rolling CVD from retained aggressive buy/sell trade notional.
- Trade-derived Volume Profile with POC and approximate 70% VAH/VAL.
- Large-trade detector and heuristic absorption watch.
- Descriptive quantitative monitor: trade-flow imbalance, sample price move, one-minute realized-volatility estimate and a simple range/momentum regime label.
- Deribit public BTC options summaries with exchange-reported IV, open interest and Greeks where supplied; rough GEX scenario estimate, IV skew pairs and open-interest-based max-pain estimate.
- Public RSS news from CoinDesk, Cointelegraph, Federal Reserve and BLS; simple keyword tags distinguish crypto and macro headlines.
- Rule-based market commentary that combines market statistics and cached news headlines. It is **not** a generative AI model.
- Local SQLite persistence for observed Binance trades and depth snapshots; recent trades are restored after restart, and a trade-history API is available.
- Free-data-first design: Binance public Spot market data, Deribit public BTC options market data and public RSS feeds; paid providers are optional future adapters, not required for the current public-data feeds.
- React dashboard and an Electron desktop window that runs as its own application window (it does not launch Chrome or Edge).
- Chart drawing workspace with trendline, ray, horizontal/vertical line, channel, Fibonacci retracement, rectangle/zone, ellipse, arrow, freehand, text, FVG, order-block, long/short position and measurement tools.
- Drawing undo/redo, lock, clear, grid toggle and automatic local persistence in the desktop app profile.
- Three operating modes: analysis, paper trading and live Binance Spot.
- Paper account with persistent virtual USDT/BTC balances, simulated market orders and pending limit orders.
- Binance API key verification, encrypted OS credential-vault storage via `keyring`, account balance display and live Spot order preview/typed confirmation.
- Live Spot order history/open-order endpoints and order cancellation endpoint. Live orders are limited to BTCUSDT and a default 25 USDT per-order notional cap.
- The application does not implement withdrawal, transfer, margin, futures, leverage or automated-strategy endpoints. Binance API permission settings are controlled by the user and must be restricted before connection.

## Trading security and setup

The Trade tab supports Binance Spot only in this release. OKX and Kraken are not connected yet.

1. Start the application locally on your own Windows PC.
2. In Binance API Management, create a dedicated key. Enable reading and Spot trading only if you want live order placement. Disable withdrawals, transfers, futures and margin permissions wherever Binance exposes those controls. If Binance's permission grouping does not let you grant the required narrow permissions, stay in paper mode.
3. Use IP restrictions on the API key where possible. Never paste keys into chat, source code, `.env` files, screenshots or GitHub.
4. Enter the key and secret only in the local Trade tab. The Python service validates the key and stores it through the operating-system keyring (Windows Credential Manager on Windows). The app never returns the secret to the UI.
5. Live mode requires a separate order preview and a typed confirmation phrase for each order. A default hard cap of 25 USDT notional per order is enforced by the backend. The available balance is checked before a preview.
6. Use the dedicated API key only for this application. Revoke it from Binance immediately if you suspect exposure.

**Important:** the trading API is intended for localhost use only. Do not expose port 8000 to the internet, port-forward it, or deploy the live-order endpoints to a public server. A market order can fill at a different price than the preview because prices move. Exchange filters, fees, network failures and partial fills can affect execution. Start with paper mode.

## Chart drawings and desktop launch

Use `start-desktop.ps1` to open 13A in its own Electron window. `start-web.ps1` is optional and is only for opening the web dashboard separately. The desktop development launcher starts the local Python API and Vite UI behind the Electron window; it does not intentionally open a browser. Chart drawings are saved automatically on the same Windows user profile. They are local to that installation/profile and are not cloud-synced or automatically shared with a browser session. The current chart view is a drawing workspace using recent retained trade prices; a full candlestick/timeframe chart and a signed self-contained Windows installer are still future work.

## Free data and local history

The first data tier uses public exchange endpoints without a paid market-data subscription: Binance Spot public REST/WebSocket feeds for BTCUSDT, Deribit public BTC options endpoints, and public RSS headlines. The backend exposes `/api/history/status` for local collection coverage and `/api/history/trades` for persisted trades. The SQLite database retains observed trades and sampled depth for up to 7 days; it does not download/backfill the missing days before the app was first run. Keep 13A running to collect data. Data is stored on this PC and is not automatically cloud-synced. Paid data sources can be added later as optional adapters if you choose.

## Known limitations — read before relying on the data

- Binance Spot depth is aggregated public Level 2 data. It does not reveal participant identity, full queue position or historical order-by-order events.
- Depth reductions/replenishments are inferred from changes between sampled books; a reduction does not prove a cancellation.
- Footprint and CVD use the latest 30,000 observed trades in the running analytics window. Trades are also persisted locally in SQLite for up to 7 days, subject to app uptime and disk space. The collector starts when 13A runs; it does not yet backfill missing historical trades from Binance. Footprint price buckets currently use a fixed $10 grouping.
- Volume Profile VAH/VAL currently use a simplified largest-volume-bin accumulation; this is not yet a conventional contiguous value-area expansion algorithm.
- Absorption is a heuristic divergence watch, not proof of hidden liquidity.
- GEX uses a simplified gamma × open interest × underlying² × 1% scenario formula and assumes positive call / negative put positioning. Dealer positioning and correct contract multipliers are not directly observable from this summary feed.
- Max pain is an approximate open-interest payoff calculation per expiry. IV skew is shown only where matching call/put strikes are available.
- Public RSS headlines may be delayed or unavailable. Keyword tags do not establish causal market impact. There is no economic calendar, licensed news terminal, or automated event-impact model.
- The analyst is a transparent rules engine, not an LLM. A real AI model, trained forecasting system, backtesting suite, calibrated probability model and walk-forward validation remain future work.
- Replay currently reviews persisted one-second depth snapshots. It is not a synchronized tick-by-tick replay of trades and order-book events. The trade-history endpoint exposes persisted trade records, but a full synchronized replay interface is not yet implemented.
- Live trading currently supports Binance Spot BTCUSDT only. It is not an analysis-only tool anymore, but it requires manual per-order confirmation and a small default notional cap.
- The paper simulator executes market orders against the current reference price with an estimated 0.1% fee; paper limit orders remain pending and do not auto-fill.
- Live market BUY orders use a reviewed USDT quote amount to limit quote spend; market SELL orders use the requested BTC quantity. Live order previews do not guarantee a fill or an exact price. Binance's exchange filters remain authoritative.
- API credentials are stored in the OS credential vault via `keyring`; the backend is bound to 127.0.0.1. Do not expose it to the public internet.
- OKX/Kraken adapters, a signed production installer, remote multi-user authentication and automated trading are not implemented.

## Requirements (Windows 11)

- Python 3.11 or newer
- Node.js LTS (includes npm)
- Internet access for public Binance, Deribit and RSS feeds

## Install

1. Extract the project folder.
2. Open PowerShell in the extracted `13a-order-flow` folder.
3. Run:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
.\setup.ps1
```

## Run in browser

```powershell
.\start-web.ps1
```

Python API: `http://127.0.0.1:8000`  
React dashboard: `http://127.0.0.1:5173`

## Run as a Windows desktop window

```powershell
.\start-desktop.ps1
```

Electron currently launches the same local dashboard in a desktop window. A signed installer and production packaging are not included yet.

## Project structure

```text
13a-order-flow/
  backend/       Python FastAPI, Binance/Deribit/RSS services, SQLite history
  frontend/      React + TypeScript dashboard
  desktop/       Electron desktop entry point
  setup.ps1      Windows dependency setup
  start-web.ps1  Start browser dashboard
  start-desktop.ps1 Start Electron desktop window
```


## Build a downloadable Windows installer

On Windows 10/11, install Python 3.11+ and Node.js LTS. Open PowerShell in this project folder and run:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
.\build-windows-installer.ps1
```

The script bundles the Python backend into a Windows executable, builds the React frontend, and creates an NSIS installer in `release\13A-Order-Flow-Setup-0.4.3.exe`. The installer creates a desktop shortcut and Start Menu entry. User data is stored under the current Windows user's application-data folder, not inside the installation directory, so reinstalling or updating the app does not normally erase it. Back up that folder before major updates.

This installer builder must be run on Windows. The source ZIP is not itself the finished `.exe` installer.

## Build the installer through GitHub (no Python/Node installation on your PC)

This repository includes `.github/workflows/build-windows-installer.yml`. To use it:

1. Create a GitHub account if you do not already have one.
2. Create a new repository on GitHub. For a private personal project, choose **Private**.
3. Upload the contents of this project folder to the repository (the `.github` folder must be included), and commit them to the `main` branch.
4. Open the repository's **Actions** tab and select **Build 13A Windows installer**. If prompted, enable GitHub Actions, then choose **Run workflow**.
5. Wait for the workflow to finish. Open the completed run and download the artifact named **13A-Windows-Installer**.
6. Extract that artifact. It should contain `13A-Order-Flow-Setup-0.4.3.exe`. Double-click it on Windows 11 to install.

The workflow builds on a GitHub-hosted Windows machine. It does not make the installer signed, and the first build may need troubleshooting if a dependency or packaging issue is found. Do not put exchange API keys, secrets, `.env` files or account credentials in the GitHub repository.
