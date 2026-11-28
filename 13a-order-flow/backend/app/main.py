from __future__ import annotations
import asyncio, json, os, time, math, sqlite3, re, html, statistics, xml.etree.ElementTree as ET
import hashlib, hmac, secrets
from decimal import Decimal, InvalidOperation
from urllib.parse import urlencode
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
import httpx, websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from pydantic import BaseModel, Field
from fastapi.middleware.cors import CORSMiddleware

SYMBOL = "BTCUSDT"
REST = "https://api.binance.com"
STREAM = "wss://stream.binance.com:9443/stream?streams=btcusdt@depth@100ms/btcusdt@trade"
ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = Path(os.environ.get("13A_DATA_DIR", str(ROOT / "data")))
DB_PATH = DATA_DIR / "13a-market-history.sqlite3"

class MarketState:
    def __init__(self):
        self.bids: dict[float,float] = {}; self.asks: dict[float,float] = {}
        self.trades: deque[dict[str,Any]] = deque(maxlen=30000)
        self.depth_history: deque[dict[str,Any]] = deque(maxlen=21600) # rolling 6 hours in memory
        self.pending_trades: list[dict[str,Any]] = []
        self.last_update_id = 0; self.connected = False; self.error = "Starting market feed"
        self.last_price = 0.0; self.last_trade_ts = 0
        self.lock = asyncio.Lock(); self.clients: set[WebSocket] = set(); self.running = True
        self.last_depth_sample = 0.0; self.previous_depth: dict[str,dict[float,float]] = {"bids":{},"asks":{}}
        self.db: sqlite3.Connection | None = None

    async def snapshot(self):
        async with httpx.AsyncClient(timeout=12) as c:
            r=await c.get(f"{REST}/api/v3/depth",params={"symbol":SYMBOL,"limit":1000}); r.raise_for_status(); d=r.json()
        self.bids={float(p):float(q) for p,q in d["bids"] if float(q)>0}
        self.asks={float(p):float(q) for p,q in d["asks"] if float(q)>0}
        self.last_update_id=int(d["lastUpdateId"])

    async def feed(self):
        while self.running:
            try:
                async with websockets.connect(STREAM,ping_interval=20,ping_timeout=20,max_size=2**22) as ws:
                    await self.snapshot(); self.connected=True; self.error=""
                    async for raw in ws:
                        msg=json.loads(raw); d=msg.get("data",{}); typ=d.get("e")
                        async with self.lock:
                            if typ=="depthUpdate":
                                U=int(d["U"]); u=int(d["u"])
                                if u <= self.last_update_id: continue
                                if U > self.last_update_id+1: raise RuntimeError("Order-book sequence gap; resynchronising")
                                for p,q in d["b"]:
                                    p=float(p); q=float(q)
                                    if q==0: self.bids.pop(p,None)
                                    else: self.bids[p]=q
                                for p,q in d["a"]:
                                    p=float(p); q=float(q)
                                    if q==0: self.asks.pop(p,None)
                                    else: self.asks[p]=q
                                self.last_update_id=u
                            elif typ=="trade":
                                # Binance m=true: buyer was maker, so seller was aggressor.
                                qty=float(d["q"]); price=float(d["p"]); sell=bool(d["m"])
                                t={"price":price,"qty":qty,"quote":price*qty,"side":"sell" if sell else "buy","time":int(d["T"]),"trade_id":int(d["t"])}
                                self.trades.append(t); self.pending_trades.append(t); self.last_price=price; self.last_trade_ts=t["time"]
            except asyncio.CancelledError: raise
            except Exception as e:
                self.connected=False; self.error=str(e)[:180]; await asyncio.sleep(2)

    def flush_trades(self):
        if not self.db or not self.pending_trades: return
        batch=self.pending_trades[:]
        self.pending_trades.clear()
        self.db.executemany("INSERT OR IGNORE INTO trades(trade_id,ts,price,qty,quote,side) VALUES(?,?,?,?,?,?)",
            [(t["trade_id"],t["time"],t["price"],t["qty"],t["quote"],t["side"]) for t in batch])
        self.db.commit()

    def sample_depth(self):
        now=time.time()
        self.flush_trades()
        if now-self.last_depth_sample < 1: return
        self.last_depth_sample=now
        bids=sorted(self.bids.items(),reverse=True)[:80]; asks=sorted(self.asks.items())[:80]
        snap={"time":int(now*1000),"bids":[[p,q] for p,q in bids],"asks":[[p,q] for p,q in asks],"mid":self.mid_price()}
        self.depth_history.append(snap)
        if self.db:
            self.db.execute("INSERT INTO depth_samples(ts,mid,bids,asks) VALUES(?,?,?,?)",(snap["time"],snap["mid"],json.dumps(snap["bids"]),json.dumps(snap["asks"])))
            self.db.execute("DELETE FROM depth_samples WHERE ts < ?",(snap["time"]-604800000,)); self.db.execute("DELETE FROM trades WHERE ts < ?",(snap["time"]-604800000,)); self.db.commit()

    def mid_price(self):
        if self.bids and self.asks: return (max(self.bids)+min(self.asks))/2
        return self.last_price

    def book_changes(self):
        result=[]
        for side,book in (("bid",self.bids),("ask",self.asks)):
            prev=self.previous_depth[side+"s"]
            for p,q in book.items():
                old=prev.get(p,0)
                if old>0 and q<old*0.55 and old-q>0.05:
                    result.append({"side":side,"price":p,"previous":old,"current":q,"change":"reduced","estimated_removed":old-q})
                elif old>0 and q>old*1.8 and q-old>0.05:
                    result.append({"side":side,"price":p,"previous":old,"current":q,"change":"replenished","added":q-old})
            self.previous_depth[side+"s"]={p:q for p,q in book.items()}
        return sorted(result,key=lambda x:x.get("estimated_removed",x.get("added",0)),reverse=True)[:20]

    def payload(self):
        self.sample_depth()
        bids=sorted(self.bids.items(),reverse=True)[:40]; asks=sorted(self.asks.items())[:40]
        recent=list(self.trades)[-1800:]
        bidv=sum(q for _,q in bids); askv=sum(q for _,q in asks); total=bidv+askv
        delta=sum(t["quote"]*(1 if t["side"]=="buy" else -1) for t in recent)
        return {"type":"market","symbol":SYMBOL,"connected":self.connected,"error":self.error,"last":self.last_price,
          "bids":[[p,q] for p,q in bids],"asks":[[p,q] for p,q in asks],"trades":recent[-400:],
          "bidDepth":bidv,"askDepth":askv,"imbalance":(bidv-askv)/total if total else 0,"cvd":delta,
          "serverTime":int(time.time()*1000)}

state=MarketState()
NEWS_CACHE={"updated":0.0,"payload":{"items":[],"errors":[]}}
OPTIONS_CACHE={"updated":0.0,"payload":None}
async def broadcaster():
    while state.running:
        if state.clients:
            data=json.dumps(state.payload())
            dead=[]
            for client in list(state.clients):
                try: await client.send_text(data)
                except Exception: dead.append(client)
            for c in dead: state.clients.discard(c)
        else: state.sample_depth()
        await asyncio.sleep(.25)

@asynccontextmanager
async def lifespan(app:FastAPI):
    DB_PATH.parent.mkdir(parents=True,exist_ok=True)
    state.db=sqlite3.connect(DB_PATH,check_same_thread=False)
    state.db.execute("CREATE TABLE IF NOT EXISTS depth_samples(ts INTEGER PRIMARY KEY,mid REAL,bids TEXT,asks TEXT)")
    state.db.execute("CREATE TABLE IF NOT EXISTS trades(trade_id INTEGER PRIMARY KEY,ts INTEGER NOT NULL,price REAL NOT NULL,qty REAL NOT NULL,quote REAL NOT NULL,side TEXT NOT NULL)")
    state.db.execute("CREATE INDEX IF NOT EXISTS idx_trades_ts ON trades(ts)")
    # Restore the most recent observed trades so analytics survive an app restart.
    restored=state.db.execute("SELECT trade_id,ts,price,qty,quote,side FROM trades ORDER BY ts DESC LIMIT 30000").fetchall()
    state.trades.extend({"trade_id":r[0],"time":r[1],"price":r[2],"qty":r[3],"quote":r[4],"side":r[5]} for r in reversed(restored))
    depth_rows=state.db.execute("SELECT ts,mid,bids,asks FROM depth_samples ORDER BY ts DESC LIMIT 21600").fetchall()
    state.depth_history.extend({"time":r[0],"mid":r[1],"bids":json.loads(r[2]),"asks":json.loads(r[3])} for r in reversed(depth_rows))
    state.db.execute("CREATE TABLE IF NOT EXISTS paper_account(asset TEXT PRIMARY KEY,balance REAL NOT NULL)")
    state.db.execute("CREATE TABLE IF NOT EXISTS paper_orders(id TEXT PRIMARY KEY, payload TEXT NOT NULL)")
    for asset, balance in (("USDT", float(PAPER_START_USDT)), ("BTC", float(PAPER_START_BTC))):
        state.db.execute("INSERT OR IGNORE INTO paper_account(asset,balance) VALUES(?,?)", (asset,balance))
    state.db.commit()
    PAPER_ACCOUNT.update({r[0]:r[1] for r in state.db.execute("SELECT asset,balance FROM paper_account").fetchall()})
    PAPER_ORDERS[:] = [json.loads(r[0]) for r in state.db.execute("SELECT payload FROM paper_orders ORDER BY rowid DESC LIMIT 100").fetchall()]
    feed=asyncio.create_task(state.feed()); broadcast=asyncio.create_task(broadcaster())
    yield
    state.flush_trades()
    state.running=False; feed.cancel(); broadcast.cancel()
    await asyncio.gather(feed,broadcast,return_exceptions=True)
    if state.db: state.db.close()

app=FastAPI(title="13A Order Flow API",version="0.3.0",lifespan=lifespan)
app.add_middleware(CORSMiddleware,allow_origins=["http://localhost:5173","http://127.0.0.1:5173","http://localhost:4173"],allow_methods=["*"],allow_headers=["*"])

@app.get("/api/health")
async def health(): return {"ok":True,"feed_connected":state.connected,"feed_error":state.error,"engine":"Python","history_samples":len(state.depth_history)}
@app.get("/api/market")
async def market(): return state.payload()

@app.get("/api/candles")
async def candles(interval: str = "1m", limit: int = 300, start_time: int | None = None):
    # Binance public Spot klines; no API key is required.
    allowed = {"1m","3m","5m","15m","30m","1h","2h","4h","6h","8h","12h","1d","3d","1w"}
    if interval not in allowed:
        raise HTTPException(status_code=400, detail="Unsupported candle interval")
    limit = max(1, min(limit, 1000))
    params: dict[str, Any] = {"symbol": SYMBOL, "interval": interval, "limit": limit}
    if start_time is not None:
        params["startTime"] = max(0, int(start_time))
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            response = await client.get(f"{REST}/api/v3/klines", params=params)
            response.raise_for_status()
            rows = response.json()
        result = [{
            "time": int(row[0]), "open": float(row[1]), "high": float(row[2]),
            "low": float(row[3]), "close": float(row[4]), "volume": float(row[5]),
            "close_time": int(row[6]), "quote_volume": float(row[7]),
            "trades": int(row[8]), "taker_buy_base": float(row[9]),
            "taker_buy_quote": float(row[10])
        } for row in rows]
        return {"symbol": SYMBOL, "interval": interval, "candles": result,
                "source": "Binance Spot REST klines", "count": len(result)}
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Binance candle request failed: {str(exc)[:180]}")

@app.get("/api/history/status")
async def history_status():
    if not state.db:
        return {"storage":"unavailable","trade_count":len(state.trades),"depth_samples":len(state.depth_history)}
    trade_count=state.db.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
    trade_range=state.db.execute("SELECT MIN(ts),MAX(ts) FROM trades").fetchone()
    depth_count=state.db.execute("SELECT COUNT(*) FROM depth_samples").fetchone()[0]
    depth_range=state.db.execute("SELECT MIN(ts),MAX(ts) FROM depth_samples").fetchone()
    return {"storage":"local SQLite","exchange":"Binance Spot public market data","symbol":SYMBOL,
      "trade_count":trade_count,"trade_from_ms":trade_range[0],"trade_to_ms":trade_range[1],
      "depth_samples":depth_count,"depth_from_ms":depth_range[0],"depth_to_ms":depth_range[1],
      "retention":"Up to 7 days, subject to available disk space and app uptime",
      "limitations":["Collection begins when 13A is running; historical gaps are not backfilled yet.","Depth is sampled about once per second, not stored as every incremental book event.","Trade history is limited to the most recent 30,000 trades in live analytics; older retained trades remain in SQLite."]}

@app.get("/api/history/trades")
async def history_trades(limit:int=1000, start_ms:int|None=None, end_ms:int|None=None):
    limit=max(1,min(limit,10000))
    if not state.db: return {"trades":[],"count":0}
    clauses=[]; params=[]
    if start_ms is not None: clauses.append("ts>=?"); params.append(start_ms)
    if end_ms is not None: clauses.append("ts<=?"); params.append(end_ms)
    where=(" WHERE "+" AND ".join(clauses)) if clauses else ""
    rows=state.db.execute(f"SELECT trade_id,ts,price,qty,quote,side FROM trades{where} ORDER BY ts DESC LIMIT ?",(*params,limit)).fetchall()
    return {"trades":[{"trade_id":r[0],"time":r[1],"price":r[2],"qty":r[3],"quote":r[4],"side":r[5]} for r in reversed(rows)],"count":len(rows),"source":"Binance public Spot trade stream"}

@app.get("/api/analytics")
async def analytics():
    trades=list(state.trades)[-12000:]
    if not trades: return {"footprint":[],"footprint_bars":[],"profile":[],"walls":[],"large_trades":[],"depth_changes":[],"heatmap":list(state.depth_history),"signals":{}}
    # Trade-derived footprint, 10 USD price buckets; volume and delta in BTC.
    fp=defaultdict(lambda:{"buy":0.0,"sell":0.0,"buy_count":0,"sell_count":0})
    fpbars=defaultdict(lambda:defaultdict(lambda:{"buy":0.0,"sell":0.0,"buy_count":0,"sell_count":0}))
    profile=defaultdict(float); buys=sells=0.0
    for t in trades:
        bucket=round(t["price"]/10)*10
        fp[bucket][t["side"]]+=t["qty"]; fp[bucket][t["side"]+"_count"]+=1
        minute=t["time"]//60000
        fpbars[minute][bucket][t["side"]]+=t["qty"]
        fpbars[minute][bucket][t["side"]+"_count"]+=1
        profile[round(t["price"]/50)*50]+=t["qty"]
        if t["side"]=="buy": buys+=t["qty"]
        else: sells+=t["qty"]
    footprint=[]
    for p,v in sorted(fp.items(),reverse=True):
        total=v["buy"]+v["sell"]; delta=v["buy"]-v["sell"]
        footprint.append({"price":p,**v,"delta":delta,"total":total,"imbalance":max(v["buy"],v["sell"])/max(.0000001,min(v["buy"],v["sell"]))})
    footprint_bars=[]
    for minute, levels in sorted(fpbars.items())[-24:]:
        bar_rows=[]
        for p,v in sorted(levels.items(),reverse=True):
            total=v["buy"]+v["sell"]
            bar_rows.append({"price":p,**v,"delta":v["buy"]-v["sell"],"total":total,
                             "imbalance":max(v["buy"],v["sell"])/max(.0000001,min(v["buy"],v["sell"]))})
        footprint_bars.append({"minute":minute,"time":minute*60000,"rows":bar_rows})
    prof=sorted([{"price":p,"volume":v} for p,v in profile.items()],key=lambda x:x["volume"],reverse=True)
    totalvol=sum(x["volume"] for x in prof); poc=prof[0]["price"] if prof else 0
    # Approximate value area: accumulate highest-volume price rows until 70% of traded volume.
    included=[]; acc=0
    for x in prof:
        included.append(x["price"]); acc+=x["volume"]
        if acc>=totalvol*.70: break
    bidwalls=sorted([(p,q) for p,q in state.bids.items() if q>=max(.1, sum(state.bids.values())/max(1,len(state.bids))*4)],key=lambda x:x[1],reverse=True)[:12]
    askwalls=sorted([(p,q) for p,q in state.asks.items() if q>=max(.1, sum(state.asks.values())/max(1,len(state.asks))*4)],key=lambda x:x[1],reverse=True)[:12]
    recent=trades[-1200:]; meanq=sum(t["qty"] for t in recent)/max(1,len(recent)); large=[t for t in recent if t["qty"]>=max(meanq*8,.15)][-30:]
    topb=sum(q for _,q in sorted(state.bids.items(),reverse=True)[:40]); topa=sum(q for _,q in sorted(state.asks.items())[:40]); book_imb=(topb-topa)/(topb+topa) if topb+topa else 0
    last=trades[-1]["price"]; first=trades[max(0,len(trades)-1200)]["price"]
    move=(last-first)/first if first else 0; imb=(buys-sells)/(buys+sells) if buys+sells else 0
    minute_closes={}
    for t in trades:
        minute=t["time"]//60000
        minute_closes[minute]=t["price"]
    closes=[v for _,v in sorted(minute_closes.items())][-61:]
    minute_returns=[math.log(closes[i]/closes[i-1]) for i in range(1,len(closes)) if closes[i]>0 and closes[i-1]>0]
    rv_pct=(statistics.stdev(minute_returns)*100 if len(minute_returns)>1 else 0)
    depth_changes=state.book_changes()
    alerts=[]
    if abs(book_imb)>.35: alerts.append({"type":"BOOK IMBALANCE","message":f"Top-40 order-book depth imbalance is {book_imb:+.1%} (bid minus ask)."})
    if abs(imb)>.25: alerts.append({"type":"TRADE FLOW","message":f"Recent aggressive trade imbalance is {imb:+.1%} (buy minus sell volume)."})
    if large: alerts.append({"type":"LARGE TRADES","message":f"{len(large)} unusually large trades detected in the retained sample."})
    if depth_changes: alerts.append({"type":"DEPTH CHANGE","message":f"{len(depth_changes)} notable depth reductions or replenishments observed since the previous analytics refresh."})
    signals={"trade_buy_sell_imbalance":imb,"trade_delta_btc":buys-sells,"poc":poc,"vah":max(included) if included else 0,"val":min(included) if included else 0,"realized_volatility_1m_pct":rv_pct,
      "sample_move_pct":move*100,"regime":"UPWARD MOMENTUM" if move>.0015 else "DOWNWARD MOMENTUM" if move<-.0015 else "RANGE / BALANCED",
      "absorption_watch":"Possible sell absorption" if imb<-.2 and book_imb>0.15 else "Possible buy absorption" if imb>.2 and book_imb<-.15 else "No clear absorption divergence"}
    return {"footprint":footprint[-50:],"footprint_bars":footprint_bars,"profile":sorted(list(profile.items()),key=lambda x:x[0]),"profile_ranked":prof[:30],"walls":{"bids":[{"price":p,"size":q} for p,q in bidwalls],"asks":[{"price":p,"size":q} for p,q in askwalls]},"large_trades":large,"depth_changes":depth_changes,"alerts":alerts,"heatmap":list(state.depth_history)[-900:],"signals":signals}

@app.get("/api/replay")
async def replay(limit:int=300):
    limit=max(1,min(limit,1800))
    if state.db:
        rows=state.db.execute("SELECT ts,mid,bids,asks FROM depth_samples ORDER BY ts DESC LIMIT ?",(limit,)).fetchall()
        samples=[{"time":r[0],"mid":r[1],"bids":json.loads(r[2]),"asks":json.loads(r[3])} for r in reversed(rows)]
        count=state.db.execute("SELECT COUNT(*) FROM depth_samples").fetchone()[0]
        return {"samples":samples,"available":count,"note":"Persisted local depth snapshots sampled approximately once per second."}
    return {"samples":list(state.depth_history)[-limit:],"available":len(state.depth_history),"note":"Local rolling depth history."}

@app.get("/api/options")
async def options():
    if OPTIONS_CACHE["payload"] is not None and time.time()-OPTIONS_CACHE["updated"] < 55:
        return OPTIONS_CACHE["payload"]
    async with httpx.AsyncClient(timeout=15) as c:
        r=await c.get("https://www.deribit.com/api/v2/public/get_book_summary_by_currency",params={"currency":"BTC","kind":"option"}); r.raise_for_status(); rows=r.json().get("result",[])
        # The summary endpoint supplies OI/IV/underlying data. Fetch public ticker
        # details for the most active 80 contracts to obtain their Greeks.
        selected=sorted(rows,key=lambda x:float(x.get("open_interest") or 0),reverse=True)[:80]
        semaphore=asyncio.Semaphore(8)
        async def ticker_for(row):
            async with semaphore:
                try:
                    tr=await c.get("https://www.deribit.com/api/v2/public/ticker",params={"instrument_name":row.get("instrument_name")})
                    tr.raise_for_status(); return row.get("instrument_name"),(tr.json().get("result") or {})
                except Exception: return row.get("instrument_name"),{}
        tickers=dict(await asyncio.gather(*(ticker_for(x) for x in selected)))
        try:
            hv_r=await c.get("https://www.deribit.com/api/v2/public/get_historical_volatility",params={"currency":"BTC"}); hv_r.raise_for_status(); historical_volatility=hv_r.json().get("result",[])
        except Exception: historical_volatility=[]
    data=[]; gex=[]
    for x in rows:
        name=x.get("instrument_name",""); ticker=tickers.get(name,{})
        gr=ticker.get("greeks") or x.get("greeks") or {}; oi=float(x.get("open_interest") or 0); gamma=float(gr.get("gamma") or 0); underlying=float(ticker.get("underlying_price") or x.get("underlying_price") or 0)
        cp="call" if name.endswith("-C") else "put" if name.endswith("-P") else "unknown"
        contract_gex=gamma*oi*underlying*underlying*.01*(1 if cp=="call" else -1 if cp=="put" else 0)
        parts=name.split("-")
        try: strike=float(parts[-2]) if len(parts)>=4 else None
        except ValueError: strike=None
        gex.append({"instrument":name,"type":cp,"expiry":parts[1] if len(parts)>=4 else "","strike":strike,"gex_estimate":contract_gex})
        data.append({"instrument":name,"underlying":underlying,"mark_iv":ticker.get("mark_iv",x.get("mark_iv")),"open_interest":oi,"volume":x.get("volume"),"delta":gr.get("delta"),"gamma":gr.get("gamma"),"vega":gr.get("vega"),"theta":gr.get("theta"),"type":cp,"greeks_source":"Deribit public ticker" if gr else "not returned"})
    total_gex=sum(x["gex_estimate"] for x in gex); bystrike=defaultdict(float)
    for x in gex:
        if x["strike"] is not None: bystrike[x["strike"]]+=x["gex_estimate"]
    expiry_groups=defaultdict(list)
    for row in data:
        parts=row["instrument"].split("-")
        if len(parts)>=4 and row["type"] in ("call","put"):
            try: strike=float(parts[-2]); expiry=parts[1]
            except ValueError: continue
            expiry_groups[expiry].append({"strike":strike,"type":row["type"],"oi":float(row["open_interest"] or 0),"iv":float(row["mark_iv"] or 0)})
    max_pain=[]; iv_skew=[]
    for expiry,contracts in expiry_groups.items():
        strikes=sorted({c["strike"] for c in contracts})
        if strikes:
            payouts=[]
            for settle in strikes:
                payout=sum(c["oi"]*max(settle-c["strike"],0) if c["type"]=="call" else c["oi"]*max(c["strike"]-settle,0) for c in contracts)
                payouts.append((payout,settle))
            max_pain.append({"expiry":expiry,"strike":min(payouts)[1],"estimated_minimum_open_interest_payout":min(payouts)[0]})
        by_k=defaultdict(dict)
        for c in contracts: by_k[c["strike"]][c["type"]]=c["iv"]
        for strike,pair in by_k.items():
            if "call" in pair and "put" in pair:
                iv_skew.append({"expiry":expiry,"strike":strike,"put_minus_call_iv":pair["put"]-pair["call"],"put_iv":pair["put"],"call_iv":pair["call"]})
    payload={"source":"Deribit public market-data API","data":data[:250],"greeks_coverage":"Ticker Greeks fetched for up to 80 highest-open-interest contracts; remaining contracts may not have Greeks in this response.","gex":{"estimated_total_per_1pct_move":total_gex,"by_strike":[{"strike":k,"estimate":v} for k,v in sorted(bystrike.items())],"method":"Gamma × open interest × underlying² × 1%; calls positive and puts negative as a simplifying dealer-position assumption.","warning":"This is a rough scenario estimate, not observed dealer positioning. Contract multipliers and dealer side assumptions can change the result."},"max_pain":max_pain,"iv_skew":iv_skew,"historical_volatility":historical_volatility}
    OPTIONS_CACHE["updated"]=time.time(); OPTIONS_CACHE["payload"]=payload
    return payload

@app.get("/api/news")
async def news():
    if time.time()-NEWS_CACHE["updated"] < 180:
        return NEWS_CACHE["payload"]
    feeds=["https://www.coindesk.com/arc/outboundfeeds/rss/","https://cointelegraph.com/rss","https://www.federalreserve.gov/feeds/press_all.xml","https://www.bls.gov/feed/bls_latest.rss"]
    items=[]; errors=[]
    async with httpx.AsyncClient(timeout=12,follow_redirects=True,headers={"User-Agent":"13A-Order-Flow/0.2"}) as c:
        for url in feeds:
            try:
                r=await c.get(url); r.raise_for_status(); root=ET.fromstring(r.text)
                for item in root.findall(".//item")[:25]:
                    title=item.findtext("title") or ""; link=item.findtext("link") or ""; pub=item.findtext("pubDate") or ""; desc=item.findtext("description") or ""
                    if title:
                        text_blob=(title+" "+desc).lower()
                        tags=[]
                        for label,terms in {"rates":["rate","federal reserve","fed","interest"],"inflation":["inflation","cpi","ppi","prices"],"employment":["jobs","employment","payroll","unemployment"],"regulation":["regulation","sec","lawsuit","ban","policy"],"crypto-market":["bitcoin","btc","ethereum","crypto","exchange","etf"]}.items():
                            if any(term in text_blob for term in terms): tags.append(label)
                        items.append({"title":title,"url":link,"published":pub,"summary":re.sub(r"<[^>]+>"," ",html.unescape(desc))[:400],"source":url.split('/')[2],"tags":tags,"category":"macro" if "federalreserve.gov" in url or "bls.gov" in url else "crypto"})
            except Exception as e: errors.append(url.split('/')[2]+": "+str(e)[:100])
    payload={"items":items[:60],"sources":feeds,"errors":errors,"note":"Public RSS headlines; not a licensed real-time news terminal. Headlines are not trading signals."}
    NEWS_CACHE["updated"]=time.time(); NEWS_CACHE["payload"]=payload
    return payload

@app.get("/api/analysis")
async def analysis():
    m=state.payload(); a=await analytics(); s=a.get("signals",{}); price=m["last"]
    observations=[]
    if not m["connected"]: observations.append("Binance feed is disconnected; wait for reconnection before relying on the display.")
    if s:
        observations.append(f"Recent trade-flow regime: {s.get('regime','unavailable')} ({s.get('sample_move_pct',0):+.3f}% sample move).")
        observations.append(f"Recent one-minute realized volatility estimate: {s.get('realized_volatility_1m_pct',0):.4f}% (sample standard deviation of minute log returns).")
        observations.append(f"Aggressor buy/sell imbalance: {s.get('trade_buy_sell_imbalance',0):+.3f}; this describes recent executed trades, not future direction.")
        observations.append(s.get("absorption_watch","No absorption assessment available.")+"; this is a heuristic watch, not proof of absorption.")
        observations.append(f"Recent trade-derived volume profile: POC {s.get('poc',0):,.0f}, approximate VAH {s.get('vah',0):,.0f}, VAL {s.get('val',0):,.0f}.")
    try:
        headlines=(await news()).get("items",[])[:5]
        for item in headlines[:3]: observations.append(f"News watch ({item.get('category','news')}): {item.get('title','')}")
    except Exception: pass
    return {"engine":"transparent rule-based market summary (not a generative AI model)","price":price,"observations":observations,"limitations":["No prediction guarantee.","Order-book depth is aggregated public L2 data.","Footprint and volume profile cover retained observed trades, not full exchange history.","Absorption is a heuristic and requires visual confirmation.","News tags are keyword-based and do not establish causal market impact."]}


# ---------------------------------------------------------------------------
# Exchange account and Spot trading module.
# API credentials are stored in the operating system credential vault through
# python-keyring. They are never returned to the browser or written to files.
# ---------------------------------------------------------------------------
BINANCE_KEY_SERVICE = "13A-Order-Flow-Binance"
LIVE_ORDER_CAP_USDT = Decimal(os.getenv("13A_MAX_LIVE_ORDER_USDT", "25"))
PAPER_START_USDT = Decimal("10000")
PAPER_START_BTC = Decimal("0")
LIVE_PREVIEWS: dict[str, dict[str, Any]] = {}
PAPER_ACCOUNT = {"USDT": float(PAPER_START_USDT), "BTC": float(PAPER_START_BTC)}
PAPER_ORDERS: list[dict[str, Any]] = []
TRADE_MODE = "paper"

class BinanceConnectRequest(BaseModel):
    api_key: str = Field(min_length=20, max_length=160)
    api_secret: str = Field(min_length=20, max_length=160)

class OrderRequest(BaseModel):
    side: str
    order_type: str = "MARKET"
    quantity: Decimal
    price: Decimal | None = None

class LiveConfirmRequest(BaseModel):
    preview_id: str
    confirmation: str

def _get_keyring():
    try:
        import keyring
        backend = keyring.get_keyring()
        backend_name = type(backend).__name__.lower()
        if "fail" in backend_name or "null" in backend_name or getattr(backend, "priority", 0) <= 0:
            raise RuntimeError("No secure OS credential vault backend is available.")
        return keyring
    except Exception as exc:
        raise HTTPException(503, "Secure credential storage is unavailable. Install the project requirements and retry.") from exc

def _credentials():
    try:
        kr = _get_keyring()
        key = kr.get_password(BINANCE_KEY_SERVICE, "api_key")
        secret = kr.get_password(BINANCE_KEY_SERVICE, "api_secret")
    except HTTPException:
        return None
    if not key or not secret:
        return None
    return key, secret

async def _binance_signed(method: str, path: str, params: dict[str, Any] | None = None):
    creds = _credentials()
    if not creds:
        raise HTTPException(400, "Connect a Binance API key first.")
    api_key, api_secret = creds
    values = dict(params or {})
    values["timestamp"] = int(time.time() * 1000)
    values["recvWindow"] = 5000
    query = urlencode(values)
    signature = hmac.new(api_secret.encode(), query.encode(), hashlib.sha256).hexdigest()
    url = f"{REST}{path}?{query}&signature={signature}"
    async with httpx.AsyncClient(timeout=12) as client:
        response = await client.request(method, url, headers={"X-MBX-APIKEY": api_key})
    if response.status_code >= 400:
        try: detail = response.json()
        except Exception: detail = {"msg": response.text[:250]}
        raise HTTPException(response.status_code, f"Binance API: {detail.get('msg', 'Request failed')}")
    return response.json()

def _dec(value: Any) -> Decimal:
    try:
        d = Decimal(str(value))
        if not d.is_finite(): raise InvalidOperation()
        return d
    except (InvalidOperation, ValueError, TypeError):
        raise HTTPException(400, "Invalid numeric order value.")

def _validate_order(req: OrderRequest):
    side = req.side.upper()
    typ = req.order_type.upper()
    if side not in ("BUY", "SELL"): raise HTTPException(400, "Side must be BUY or SELL.")
    if typ not in ("MARKET", "LIMIT"): raise HTTPException(400, "Only Spot MARKET and LIMIT orders are supported.")
    qty = _dec(req.quantity)
    if qty <= 0: raise HTTPException(400, "Quantity must be greater than zero.")
    price = _dec(req.price) if req.price is not None else None
    if typ == "LIMIT" and (price is None or price <= 0): raise HTTPException(400, "A positive limit price is required.")
    ref_price = price if typ == "LIMIT" else _dec(state.last_price)
    if ref_price <= 0: raise HTTPException(503, "Waiting for a valid Binance BTC/USDT market price.")
    notional = qty * ref_price
    if notional > LIVE_ORDER_CAP_USDT:
        raise HTTPException(400, f"Order value exceeds the current safety cap of {LIVE_ORDER_CAP_USDT} USDT.")
    return side, typ, qty, price, ref_price, notional

@app.get("/api/exchange/binance/status")
async def binance_status():
    creds = _credentials()
    return {"connected": bool(creds), "exchange": "Binance Spot", "key_stored": bool(creds),
            "storage": "Windows Credential Manager / operating-system keyring" if creds else "Not connected",
            "withdrawals_supported": False, "live_trading_enabled": bool(creds)}

@app.post("/api/exchange/binance/connect")
async def binance_connect(req: BinanceConnectRequest):
    kr = _get_keyring()
    # Validate the credentials before saving them.
    try:
        account = await _binance_signed_with(req.api_key, req.api_secret, "GET", "/api/v3/account")
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(400, f"Could not verify Binance credentials: {str(exc)[:160]}")
    try:
        kr.set_password(BINANCE_KEY_SERVICE, "api_key", req.api_key)
        kr.set_password(BINANCE_KEY_SERVICE, "api_secret", req.api_secret)
    except Exception as exc:
        raise HTTPException(500, "Could not save credentials to the operating-system credential vault.") from exc
    balances = {x["asset"]: {"free": x["free"], "locked": x["locked"]}
                for x in account.get("balances", []) if Decimal(x.get("free","0")) or Decimal(x.get("locked","0"))}
    return {"connected": True, "exchange": "Binance Spot", "balances": balances,
            "permissions": {"spot_trading": bool(account.get("canTrade")), "withdrawals": False},
            "message": "Credentials verified and saved in the OS credential vault."}

async def _binance_signed_with(api_key: str, api_secret: str, method: str, path: str, params=None):
    values = dict(params or {})
    values["timestamp"] = int(time.time() * 1000); values["recvWindow"] = 5000
    query = urlencode(values)
    sig = hmac.new(api_secret.encode(), query.encode(), hashlib.sha256).hexdigest()
    async with httpx.AsyncClient(timeout=12) as client:
        r = await client.request(method, f"{REST}{path}?{query}&signature={sig}", headers={"X-MBX-APIKEY":api_key})
    if r.status_code >= 400:
        try: detail=r.json()
        except Exception: detail={"msg":r.text[:250]}
        raise HTTPException(400, f"Binance API: {detail.get('msg','Credential verification failed')}")
    return r.json()

@app.delete("/api/exchange/binance/connect")
async def binance_disconnect():
    global TRADE_MODE
    kr = _get_keyring()
    for username in ("api_key", "api_secret"):
        try: kr.delete_password(BINANCE_KEY_SERVICE, username)
        except Exception: pass
    LIVE_PREVIEWS.clear()
    TRADE_MODE = "paper"
    return {"connected": False, "message": "Binance credentials removed from the OS credential vault. Mode returned to Paper."}

@app.get("/api/exchange/binance/account")
async def binance_account():
    account = await _binance_signed("GET", "/api/v3/account")
    balances = [{"asset": x["asset"], "free": x["free"], "locked": x["locked"]}
                for x in account.get("balances", []) if Decimal(x.get("free","0")) or Decimal(x.get("locked","0"))]
    return {"exchange":"Binance Spot","can_trade":bool(account.get("canTrade")),"withdrawals_supported":False,"balances":balances}

@app.get("/api/trading/status")
async def trading_status():
    return {"mode":TRADE_MODE,"paper_account":PAPER_ACCOUNT,"paper_orders":PAPER_ORDERS[-50:],
            "live_order_cap_usdt":str(LIVE_ORDER_CAP_USDT),"live_confirmation_required":True,
            "live_connected":bool(_credentials()),"allowed_market":"BTCUSDT","product":"Spot only"}

@app.post("/api/trading/mode")
async def set_trading_mode(payload: dict):
    global TRADE_MODE
    mode = str(payload.get("mode","")).lower()
    if mode not in ("analysis","paper","live"): raise HTTPException(400,"Mode must be analysis, paper or live.")
    if mode == "live":
        if not _credentials(): raise HTTPException(400,"Connect and verify a Binance API key before selecting live mode.")
        account = await _binance_signed("GET", "/api/v3/account")
        if not account.get("canTrade"): raise HTTPException(403,"This Binance API key is read-only. Enable Spot trading permission in Binance or remain in Paper mode.")
    TRADE_MODE = mode
    return {"mode":TRADE_MODE,"message":f"Trading mode set to {mode}."}

@app.post("/api/trading/paper/order")
async def paper_order(req: OrderRequest):
    if TRADE_MODE != "paper": raise HTTPException(400,"Select Paper Trading mode before submitting a simulated order.")
    side, typ, qty, price, ref_price, notional = _validate_order(req)
    if typ == "MARKET":
        fill_price = ref_price
        fee = notional * Decimal("0.001")
        if side == "BUY":
            cost = notional + fee
            if Decimal(str(PAPER_ACCOUNT["USDT"])) < cost: raise HTTPException(400,"Insufficient paper USDT balance.")
            PAPER_ACCOUNT["USDT"] = float(Decimal(str(PAPER_ACCOUNT["USDT"])) - cost)
            PAPER_ACCOUNT["BTC"] = float(Decimal(str(PAPER_ACCOUNT["BTC"])) + qty)
        else:
            if Decimal(str(PAPER_ACCOUNT["BTC"])) < qty: raise HTTPException(400,"Insufficient paper BTC balance.")
            PAPER_ACCOUNT["BTC"] = float(Decimal(str(PAPER_ACCOUNT["BTC"])) - qty)
            PAPER_ACCOUNT["USDT"] = float(Decimal(str(PAPER_ACCOUNT["USDT"])) + notional - fee)
        order={"id":secrets.token_hex(8),"side":side,"type":typ,"quantity":str(qty),"price":str(fill_price),"notional":str(notional),"fee":str(fee),"status":"FILLED","time":int(time.time()*1000),"mode":"paper"}
    else:
        order={"id":secrets.token_hex(8),"side":side,"type":typ,"quantity":str(qty),"price":str(price),"notional":str(notional),"status":"PENDING (manual simulation)","time":int(time.time()*1000),"mode":"paper"}
    PAPER_ORDERS.append(order)
    if state.db:
        for asset, balance in PAPER_ACCOUNT.items():
            state.db.execute("INSERT INTO paper_account(asset,balance) VALUES(?,?) ON CONFLICT(asset) DO UPDATE SET balance=excluded.balance",(asset,balance))
        state.db.execute("INSERT INTO paper_orders(id,payload) VALUES(?,?)",(order["id"],json.dumps(order)))
        state.db.commit()
    return {"order":order,"account":PAPER_ACCOUNT,"message":"Paper order recorded. Limit orders remain pending; this simulator does not claim exchange fills."}

@app.delete("/api/trading/paper/order/{order_id}")
async def cancel_paper_order(order_id: str):
    for order in PAPER_ORDERS:
        if order.get("id")==order_id and order.get("status","").startswith("PENDING"):
            order["status"]="CANCELED"
            if state.db:
                state.db.execute("UPDATE paper_orders SET payload=? WHERE id=?",(json.dumps(order),order_id)); state.db.commit()
            return {"canceled":True,"order":order}
    raise HTTPException(404,"Pending paper order not found.")

@app.post("/api/trading/live/preview")
async def live_preview(req: OrderRequest):
    if TRADE_MODE != "live": raise HTTPException(400,"Select Live Spot mode first.")
    side, typ, qty, price, ref_price, notional = _validate_order(req)
    # Confirm the exchange account is trade-enabled and has the required free balance.
    account = await _binance_signed("GET", "/api/v3/account")
    if not account.get("canTrade"): raise HTTPException(403,"This API key does not have Spot trading permission.")
    bal = {x["asset"]: Decimal(x["free"]) for x in account.get("balances", [])}
    if side == "BUY" and bal.get("USDT",Decimal(0)) < notional * Decimal("1.002"):
        raise HTTPException(400,"Insufficient free USDT for this order and a fee allowance.")
    if side == "SELL" and bal.get("BTC",Decimal(0)) < qty:
        raise HTTPException(400,"Insufficient free BTC for this sell order.")
    preview_id = secrets.token_urlsafe(24)
    expires = time.time()+60
    LIVE_PREVIEWS[preview_id]={"side":side,"type":typ,"quantity":str(qty),"price":str(price) if price else None,
                              "notional":str(notional),"expires":expires}
    return {"preview_id":preview_id,"expires_in_seconds":60,"side":side,"type":typ,"symbol":"BTCUSDT",
            "quantity":str(qty),"reference_price":str(ref_price),"estimated_notional_usdt":str(notional),
            "max_notional_usdt":str(LIVE_ORDER_CAP_USDT),
            "execution_note":"Market BUY uses a fixed reviewed USDT quote amount; received BTC depends on the fill price." if side=="BUY" and typ=="MARKET" else "This preview is not an order.",
            "warning":"Market price can move before execution. This preview is not an order."}

@app.post("/api/trading/live/confirm")
async def live_confirm(req: LiveConfirmRequest):
    if TRADE_MODE != "live": raise HTTPException(400,"Live mode is not active.")
    preview = LIVE_PREVIEWS.pop(req.preview_id, None)
    if not preview or preview["expires"] < time.time(): raise HTTPException(400,"Preview expired. Create a new order preview.")
    required = f"CONFIRM {preview['side']} BTC"
    if req.confirmation.strip().upper() != required: raise HTTPException(400,f"Type exactly: {required}")
    params={"symbol":"BTCUSDT","side":preview["side"],"type":preview["type"],"newOrderRespType":"FULL"}
    if preview["type"]=="LIMIT":
        params.update({"quantity":preview["quantity"],"price":preview["price"],"timeInForce":"GTC"})
    elif preview["side"]=="BUY":
        # Bound a market buy by quote USDT rather than a base quantity, so
        # slippage cannot make the quote spend exceed the reviewed amount.
        quote_amount=_dec(preview["notional"]).quantize(Decimal("0.01"))
        params["quoteOrderQty"]=str(quote_amount)
    else:
        params["quantity"]=preview["quantity"]
    result=await _binance_signed("POST","/api/v3/order",params)
    return {"submitted":True,"exchange":"Binance Spot","order":result,"warning":"Exchange accepted the order. Check its status in Open Orders / Order History."}

@app.get("/api/trading/live/open-orders")
async def live_open_orders():
    return await _binance_signed("GET","/api/v3/openOrders",{"symbol":"BTCUSDT"})

@app.delete("/api/trading/live/order/{order_id}")
async def cancel_live_order(order_id: int):
    return await _binance_signed("DELETE","/api/v3/order",{"symbol":"BTCUSDT","orderId":order_id})

@app.get("/api/trading/live/history")
async def live_order_history(limit:int=50):
    return await _binance_signed("GET","/api/v3/allOrders",{"symbol":"BTCUSDT","limit":max(1,min(limit,100))})


@app.websocket("/ws/market")
async def ws_market(ws:WebSocket):
    await ws.accept(); state.clients.add(ws)
    try:
        await ws.send_text(json.dumps(state.payload()))
        while True: await ws.receive_text()
    except (WebSocketDisconnect,RuntimeError): pass
    finally: state.clients.discard(ws)
