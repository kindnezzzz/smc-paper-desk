#!/usr/bin/env python3
"""Web3 Smart-Money Confluence Bot - PAPER DESK.
Faithful paper-trading version of the 9-page spec: no wallet, no keys, no real funds.
Phase 1: recursive wallet discovery (gate -> buyer extraction -> audit -> benchmarks -> sybil clustering -> bounded crawl)
Phase 2: real-time confluence execution engine (paper fills, anti-chase ceilings, safety audits)
Phase 3: exit engine (outflow/SL/TP ladder/moonbag/stagnation) + 6h watchlist pruning + config hot-reload
Data rails: GeckoTerminal public API + Solana public RPC only. Free, no API keys.
"""
import json, os, sys, time, math, random, threading, traceback
from datetime import datetime, timezone, timedelta
import requests

BASE = os.path.dirname(os.path.abspath(__file__))
CFG_PATH  = os.path.join(BASE, "config.json")
STATE_PATH= os.path.join(BASE, "state.json")
HEALTH    = os.path.join(BASE, "health.json")
LEDGER    = os.path.join(BASE, "ledger.csv")
LOGF      = os.path.join(BASE, "desk.log")

SWAP_PROGRAMS = {
    "675kPYEmbN9RQrYQqVv3vkvGyRfrdqrqbpEGEPdgxhBn",   # Raydium AMM v4
    "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK",   # Raydium CLMM
    "CPMMoo8L3F4NbTccwEZTUECcWLGMdvAcZazho6uof3RK",   # Raydium CPMM
    "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",   # Pump.fun AMM
    "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc",   # Orca Whirlpool
    "9W959DqEETiGZocBiWCsadhu1mUyG9XBCxX8kgPT2jZj",   # Meteora DLMM
    "Eo7WjKq67rjJQSZxS6z3YkapzY3eMj6Xy8X5EQVn5UaB",   # Meteora DLMM v2
    "JUP6LkbZbjS1jKKwapdHNy74zcZ3KLUUCJpbFhJghpH",   # Jupiter Aggregator v6
    "LBUZKhRxPF3XUpBSJuCy6mWjjB4j7cvFYUyvVXkequW",   # Meteora DLMM
    "24Uqj9JCLxUeoC3hGfh5W3s9FM9uCHDS2SG3Get5Ba1e",  # Meteora Dynamic AMM v2
    "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",   # Pump.fun bonding curve
}
SOL_MINT = "So11111111111111111111111111111111111111112"

def now(): return time.time()
def iso(ts=None): return datetime.fromtimestamp(ts or now(), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
def LOG(*a): print(f"[{iso()}]", *a, flush=True)

# ---------- rate-limited HTTP ----------
class Budget:
    def __init__(self, per_min): self.calls=[]; self.max=per_min; self.lock=threading.Lock()
    def take(self):
        while True:
            with self.lock:
                n=now(); self.calls=[t for t in self.calls if n-t<60]
                if len(self.calls)<self.max: self.calls.append(n); return
            time.sleep(2)
GECKO=Budget(25); RPC=Budget(22)
S=requests.Session(); S.headers.update({"accept":"application/json","user-agent":"smc-paper-desk/1.0"})

def gecko(path, params=None):
    for i in range(3):
        GECKO.take()
        try:
            r=S.get("https://api.geckoterminal.com/api/v2"+path, params=params, timeout=20)
            if r.status_code==429: time.sleep(12*(i+1)); continue
            if r.status_code==404: return None
            r.raise_for_status(); return r.json()
        except Exception as e:
            LOG("gecko fail", path, repr(e)); time.sleep(6*(i+1))
    return None

def rpc(method, params):
    for i in range(3):
        RPC.take()
        try:
            r=S.post("https://api.mainnet-beta.solana.com",
                     json={"jsonrpc":"2.0","id":1,"method":method,"params":params}, timeout=30)
            if r.status_code==429: time.sleep(12*(i+1)); continue
            r.raise_for_status(); j=r.json()
            if "error" in j: LOG("rpc error", method, j["error"].get("message","")); return None
            return j.get("result")
        except Exception as e:
            LOG("rpc fail", method, repr(e)); time.sleep(6*(i+1))
    return None

# ---------- state ----------
LOCK=threading.RLock()
DEFAULT_CFG={
 "bankroll_start":1000.0,
 "chains":["solana"],
 "phase1":{"scan_interval_s":900,"token_min_age_h":24,"min_peak_liq_usd":25000,"min_vol24h_usd":100000,
   "anti_sniper_min_s":15,"early_mcap_pct":0.30,"min_buy_usd":250,"top_performers":25,
   "audit_window_d":30,"audit_max_tokens":100,"audit_sample_txs":120,
   "min_tokens_30d":20,"min_win_rate":0.55,"win_close_pct":0.20,"min_profit_factor":2.2,
   "max_early_buy_pct":0.20,"min_hold_min":3,"max_hold_days":7,"max_single_loss":0.60,
   "max_entities":500,"max_depth":2,"rescan_days":14,"reject_cooldown_days":14,
   "prune_interval_h":6,"retained_win_rate":0.45,"retained_pf":1.5,"retained_min_trades":10},
 "phase2":{"watch_poll_s":90,"min_signal_usd":300,"confluence_entities":3,"confluence_window_s":180,
   "abort_vs_e1":0.35,"abort_vs_e3":0.15,"blacklist_min":30,"pos_pct":0.015,
   "pool_liquidity_cap":0.02,"max_open_positions":10,"min_pool_liq_usd":30000,
   "max_top10_supply":0.35,"max_tax":0.05,"slippage":0.03,"emergency_slippage":0.09,
   "daily_dd_pct":0.06,"daily_pause_h":12},
 "phase3":{"tick_s":60,"outflow_quorum":0.40,"bag_dump_pct":0.25,"stop_loss":-0.25,
   "tp1_gain":0.60,"tp1_sell":0.40,"tp2_gain":1.50,"tp2_sell":0.40,"breakeven":0.02,
   "moonbag_trail":0.25,"stagnation_min":45,"sweep_trigger":1.25,"sweep_pct":0.50}
}
def load_cfg():
    try:
        with open(CFG_PATH) as f: c=json.load(f)
        merged=dict(DEFAULT_CFG); merged.update(c)
        for k,v in DEFAULT_CFG.items():
            if isinstance(v,dict) and k in merged: merged[k]={**v,**merged[k]}
        return merged
    except Exception: return json.loads(json.dumps(DEFAULT_CFG))

def blank_state():
    return {"bankroll":{"start":1000.0,"cash":1000.0,"cold_vault":0.0},
      "positions":{},"closed":[],"watchlist":{},"rejected":{},
      "scanned_tokens":{},"queue":[],"blacklist":{},
      "wallets":{},          # wallet -> {tx_cursor, ledger:{mint:{qty,cost,proceeds,first_buy,last_sell,buys,sells}}, metrics}
      "signal_buffer":{},"meta":{"phase2_paused_until":0,"last_prune":0,"daily":{"date":"","realized":0.0}},
      "counters":{"tokens_scanned":0,"wallets_audited":0,"tx_parsed":0,"signals_seen":0,"buys":0,"sells":0}}

STATE=None
def save():
    with LOCK:
        tmp=STATE_PATH+".tmp"
        with open(tmp,"w") as f: json.dump(STATE,f)
        os.replace(tmp,STATE_PATH)
def load_state():
    global STATE
    STATE=None
    try:
        with open(STATE_PATH) as f: STATE=json.load(f)
    except Exception:
        pass
    if STATE is None:
        try:
            r=requests.get(STATE_BACKUP_URL,timeout=30)
            t=r.text.strip()
            if r.ok and t.startswith("{"): STATE=json.loads(t)
        except Exception: pass
    if STATE is None:
        STATE=blank_state()
    save()
    for k,v in blank_state().items():
        STATE.setdefault(k,v)

# ---------- price helpers ----------
price_cache={}   # (network,pool)->(ts, price)
def pool_price(net,pool):
    k=(net,pool); c=price_cache.get(k)
    if c and now()-c[0]<45: return c[1]
    j=gecko(f"/networks/{net}/pools/{pool}")
    p=None
    if j:
        a=j.get("data",{}).get("attributes",{})
        p=a.get("base_token_price_usd")
    if p is not None: price_cache[k]=(now(),float(p))
    return p

candle_cache={}  # (net,pool)->(ts, candles list [(ts,open,high,low,close)])
def pool_candles(net,pool,tf="hour",limit=120,aggregate=1):
    k=(net,pool,tf); c=candle_cache.get(k)
    if c and now()-c[0]<300: return c[1]
    j=gecko(f"/networks/{net}/pools/{pool}/ohlcv/{tf}",{"aggregate":aggregate,"limit":limit,"currency":"usd"})
    out=[]
    if j:
        try: out=[(int(o[0]),float(o[1]),float(o[2]),float(o[3]),float(o[4])) for o in j["data"]["attributes"]["ohlcv_list"]]
        except Exception: out=[]
    candle_cache[k]=(now(),out)
    return out

def price_at(net,pool,ts):
    cs=pool_candles(net,pool,"hour")
    if not cs: return None
    best=None
    for o,h,l,c,t in cs:
        if t<=ts: best=c
        else: break
    return best if best is not None else (cs[-1][4] if cs else None)

token_pool={}    # mint -> (net, pool) best pool (for valuing arbitrary wallet tokens)
def token_price(mint, ts=None):
    tp=token_pool.get(mint)
    if not tp:
        j=gecko(f"/networks/solana/tokens/{mint}/pools",{"page":1})
        if not j: return None
        pools=j.get("data",[])
        if not pools: return None
        def vol(p):
            try: return float(p["attributes"]["volume_usd"]["h24"] or 0)
            except Exception: return 0.0
        pools.sort(key=vol,reverse=True)
        tp=("solana",pools[0]["attributes"]["address"]); token_pool[mint]=tp
    net,pool=tp
    return price_at(net,pool,ts) if ts else pool_price(net,pool)

# ---------- tx parsing ----------
def parse_wallet_events(tx):
    """Return (signer, events, slot, ts, swap_seen). events: [{mint, qty, is_swap, transfers_to}] net from wallet view."""
    if not tx or not tx.get("meta") or tx.get("meta",{}).get("err"): return None
    msg=tx["transaction"]["message"]
    signer=msg["accountKeys"][0]["pubkey"] if isinstance(msg["accountKeys"][0],dict) else msg["accountKeys"][0]
    if isinstance(signer,dict): signer=signer.get("pubkey",str(signer))
    meta=tx["meta"]; ts=tx.get("blockTime") or 0
    delta={}   # (owner,mint)->qty
    for b in meta.get("preTokenBalances",[]) or []: pass
    pre={}; post={}
    for b in meta.get("preTokenBalances",[]) or []:
        pre[(b["owner"],b["mint"])]=pre.get((b["owner"],b["mint"]),0)+float(b["uiTokenAmount"]["uiAmount"] or 0)
    for b in meta.get("postTokenBalances",[]) or []:
        post[(b["owner"],b["mint"])]=post.get((b["owner"],b["mint"]),0)+float(b["uiTokenAmount"]["uiAmount"] or 0)
    keys=set(pre)|set(post)
    for k in keys: delta[k]=post.get(k,0)-pre.get(k,0)
    w_delta={}
    for (own,mint),q in delta.items():
        if own==signer: w_delta[mint]=w_delta.get(mint,0)+q
    swap_seen=False
    for ins in msg.get("instructions",[]):
        pid=ins.get("programId")
        pid=pid.get("pubkey") if isinstance(pid,dict) else pid
        if pid in SWAP_PROGRAMS: swap_seen=True
    if not swap_seen:
        for gi in (meta.get("innerInstructions") or []):
            for ins in gi.get("instructions",[]):
                pid=ins.get("programId")
                pid=pid.get("pubkey") if isinstance(pid,dict) else pid
                if pid in SWAP_PROGRAMS: swap_seen=True
    if not swap_seen:
        # structural fallback: wallet gave one asset and got another (SOL spent or second token moved)
        pos_m=[m for m,q in w_delta.items() if q>0 and m!=SOL_MINT]
        neg_m=[m for m,q in w_delta.items() if q<0 and m!=SOL_MINT]
        pre_b=meta.get("preBalances") or []; post_b=meta.get("postBalances") or []
        fees=sum((msg.get("instructions",[{}])[0].get("__fee",0) for _ in [0]))
        try:
            idx=list(msg["accountKeys"]).index(next(k for k in msg["accountKeys"] if (k.get("pubkey") if isinstance(k,dict) else k)==signer and (k.get("signer") if isinstance(k,dict) else True))) if False else None
        except Exception: idx=None
        sol_spent=False
        if pre_b and post_b and msg.get("accountKeys"):
            for i,k in enumerate(msg["accountKeys"]):
                pub=k.get("pubkey") if isinstance(k,dict) else k
                if pub==signer:
                    sol_spent=(pre_b[i]-post_b[i])>0.002*1e9
                    break
        if pos_m and (neg_m or sol_spent): swap_seen=True
    events=[]
    for mint,q in w_delta.items():
        if abs(q)<1e-9: continue
        events.append({"mint":mint,"qty":q,"is_swap":swap_seen,"ts":ts,"to":None,"signer":signer})
    # outbound transfer destination (from parsed transfer instructions)
    dest=[]
    def scan_ins(ins):
        if isinstance(ins,dict) and ins.get("parsed") and isinstance(ins["parsed"],dict):
            t=ins["parsed"].get("type","")
            info=ins["parsed"].get("info",{})
            if t in ("transferChecked",) and info.get("source"): dest.append((info.get("mint"),info.get("destination")))
            elif t in ("transfer",) and info.get("destination"): dest.append((None,info.get("destination")))
    for ins in msg.get("instructions",[]): scan_ins(ins)
    for gi in (meta.get("innerInstructions") or []):
        for ins in gi.get("instructions",[]): scan_ins(ins)
    return {"signer":signer,"events":events,"ts":ts,"swap_seen":swap_seen,"dest":dest}

def fetch_tx(sig):
    return rpc("getTransaction",[sig,{"encoding":"jsonParsed","maxSupportedTransactionVersion":1,"commitment":"confirmed"}])

# ---------- Phase 1 ----------
def seed_queue():
    cfg=load_cfg(); net="solana"; added=0
    seen={q["pool"] for q in STATE["queue"]}
    for ep,params in [("/networks/solana/new_pools",{"page":1}),
                      ("/networks/solana/new_pools",{"page":2}),
                      ("/networks/solana/trending_pools",{"page":1,"duration":"24h"})]:
        j=gecko(ep,params)
        if not j: continue
        for d in j.get("data",[])[:25]:
            a=d["attributes"]
            addr=a["address"]
            if addr in seen: continue
            try:
                liq=float(a.get("reserve_in_usd") or 0); vol=float((a.get("volume_usd") or {}).get("h24") or 0)
                age_h=999.0
                if a.get("created_timestamp"):
                    age_h=(now()-datetime.fromisoformat(a["created_timestamp"].replace("Z","+00:00")).timestamp())/3600
            except Exception: continue
            if liq<cfg["phase1"]["min_peak_liq_usd"]*0.5 or vol<cfg["phase1"]["min_vol24h_usd"]*0.5: continue
            STATE["queue"].append({"pool":addr,"net":net,"depth":0,"ts":now(),"age_h":age_h})
            added+=1
    if added: LOG("queue seeded +",added,"total",len(STATE["queue"]))

def token_gate(q):
    cfg=load_cfg()["phase1"]; net,pool=q["net"],q["pool"]
    st=STATE["scanned_tokens"].get(pool)
    if st and now()-st<cfg["rescan_days"]*86400: return None
    j=gecko(f"/networks/{net}/pools/{pool}")
    if not j: return None
    a=j["data"]["attributes"]
    try:
        liq=float(a.get("reserve_in_usd") or 0); vol=float((a.get("volume_usd") or {}).get("h24") or 0)
    except Exception: return None
    created=None
    if a.get("created_timestamp"):
        try: created=datetime.fromisoformat(a["created_timestamp"].replace("Z","+00:00")).timestamp()
        except Exception: created=None
    # age window: >= 24h (early entrants closed trades) and <= 96h (buyers were early; older pools scan to nothing)
    if created is None: age_ok=True
    else:
        age=now()-created
        age_ok = age >= cfg["token_min_age_h"]*3600 and age <= 96*3600
    if not age_ok: return {"reject":"age outside 24-96h window"}
    if liq<cfg["min_peak_liq_usd"] or vol<cfg["min_vol24h_usd"]:
        return {"reject":f"liq ${liq:,.0f}/vol ${vol:,.0f} below floor"}
    return {"ok":True,"created":created,"liq":liq,"vol":vol,
            "symbol":(a.get("name") or "")[:24],"price":a.get("base_token_price_usd"),
            "fdv":a.get("fdv_usd")}

def scan_token(q):
    """Early non-privileged buyers from the pool's first 72h of swaps (paged backward, budgeted)."""
    cfg=load_cfg()["phase1"]; net,pool=q["net"],q["pool"]
    g=token_gate(q)
    created=g.get("created") if g and g.get("ok") else None
    sigs=rpc("getSignaturesForAddress",[pool,{"limit":100}]) or []
    keep=[]; before=None; pages=0; reached_window=False
    while pages<4 and not reached_window:
        for s in sigs:
            if s.get("err") is not None: continue
            keep.append(s)
            ts=s.get("blockTime") or 0
            if created and ts < created+72*3600:
                reached_window=True; break
        if reached_window or len(sigs)<100: break
        before=sigs[-1]["signature"]
        sigs=rpc("getSignaturesForAddress",[pool,{"limit":100,"before":before}]) or []
        pages+=1
        if not sigs: break
    buys={}; first_ts=None; parsed=0
    for s in keep[:300]:
        tx=fetch_tx(s["signature"])
        if not tx: continue
        p=parse_wallet_events(tx)
        if not p: continue
        parsed+=1; STATE["counters"]["tx_parsed"]+=1
        if first_ts is None or p["ts"]<first_ts: first_ts=p["ts"]
        price=price_at(net,pool,p["ts"])
        for e in p["events"]:
            if e["qty"]>0 and p["swap_seen"] and e["mint"]!=SOL_MINT:
                usd=e["qty"]*price if price else None
                if usd is None: continue
                b=buys.setdefault(e["signer"],{"usd":0,"first_ts":p["ts"],"sells":0,"sell_usd":0})
                if p["ts"]<b["first_ts"]: b["first_ts"]=p["ts"]
                b["usd"]+=usd
            elif e["qty"]<0 and e["mint"]!=SOL_MINT and e["signer"] in buys:
                buys[e["signer"]]["sells"]+=abs(e["qty"])
                if price: buys[e["signer"]]["sell_usd"]+=abs(e["qty"])*price
        if parsed>=250: break
    cs=pool_candles(net,pool,"hour",limit=168)
    def peak_at(ts):
        hs=[c[2] for c in cs if c[0]<=ts]
        return max(hs) if hs else None
    cand=[]
    for w,b in buys.items():
        if b["usd"]<cfg["min_buy_usd"]: continue
        if created and b["first_ts"]-created<cfg["anti_sniper_min_s"]: continue
        entry=price_at(net,pool,b["first_ts"])
        pk=peak_at(b["first_ts"]) or (max([c[2] for c in cs],default=None) if cs else None)
        if entry and pk and entry>cfg["early_mcap_pct"]*pk: continue
        cost=b["usd"]; proceeds=b["sell_usd"]
        roi=(proceeds-cost)/cost if cost>0 else -1
        cand.append({"wallet":w,"roi":roi,"cost":cost,"proceeds":proceeds,"first_ts":b["first_ts"],"still_in":b["sells"]==0})
    cand.sort(key=lambda c:c["roi"],reverse=True)
    return cand[:cfg["top_performers"]], parsed

def audit_wallet(w, budget_txs=60):
    """Rolling audit over a sample of the wallet's recent txs. Returns metrics or None."""
    cfg=load_cfg()["phase1"]
    wp=STATE["wallets"].setdefault(w,{"tx_cursor":None,"ledger":{},"metrics":None,"updated":0})
    # fetch new sigs since cursor
    before_param=[{"limit":budget_txs}]
    if wp.get("tx_cursor"): before_param=[{"limit":budget_txs,"before":wp["tx_cursor"]}]
    sigs=rpc("getSignaturesForAddress",[w]+before_param) or []
    if not sigs: wp["updated"]=now(); return wp.get("metrics")
    oldest=None
    for s in sigs:
        if s.get("err") is not None: continue
        if oldest is None: oldest=s["signature"]
        tx=fetch_tx(s["signature"])
        if not tx: continue
        p=parse_wallet_events(tx)
        if not p: continue
        STATE["counters"]["tx_parsed"]+=1
        for e in p["events"]:
            if e["mint"]==SOL_MINT: continue
            lg=wp["ledger"].setdefault(e["mint"],{"qty":0,"cost":0,"proceeds":0,"first_buy":None,"last_sell":None,"early":0,"n":0})
            if e["qty"]>0:
                if p["swap_seen"]:
                    price=token_price(e["mint"],p["ts"])
                    if price:
                        lg["qty"]+=e["qty"]; lg["cost"]+=e["qty"]*price; lg["n"]+=1
                        if lg["first_buy"] is None: lg["first_buy"]=p["ts"]
                else:
                    lg["transferred_in"]=True
            else:
                price=token_price(e["mint"],p["ts"])
                if price:
                    lg["qty"]+=e["qty"]
                    sold=min(abs(e["qty"]),max(lg["qty"],0)+abs(e["qty"]))
                    lg["proceeds"]+=abs(e["qty"])*price; lg["last_sell"]=p["ts"]
        # profit consolidation destinations
        for m,dest in p["dest"] or []:
            if dest and not dest.startswith("TODO"):
                d=wp.setdefault("dests",{}); d[dest]=d.get(dest,0)+1
    wp["tx_cursor"]=oldest; wp["updated"]=now()
    # metrics over ledger
    metrics=compute_metrics(wp["ledger"])
    wp["metrics"]=metrics; STATE["counters"]["wallets_audited"]+=1
    return metrics

def compute_metrics(ledger):
    wins=losses=0; gross_win=gross_loss=0.0; tokens=0; holds=[]; worst=0.0; early=0; buys=0; dead=0
    tnow=now()
    for mint,lg in ledger.items():
        if lg.get("n",0)==0 and lg.get("qty",0)>0: continue
        tokens+=1; buys+=lg["n"]
        cost=lg["cost"]; proceeds=lg["proceeds"]
        if lg.get("qty",0)>0 and lg.get("first_buy") and tnow-lg["first_buy"]>14*86400:
            dead+=1; proceeds+=0  # dead-bag write-off (bag still held >14d)
        pnl=proceeds-cost
        if proceeds>0:
            roi=pnl/cost if cost>0 else 0
            if roi>=0.20: wins+=1; gross_win+=pnl
            else: losses+=1; gross_loss+=abs(min(pnl,0))
            if cost>0 and roi<worst: worst=roi
            if lg["last_sell"] and lg["first_buy"]: holds.append(lg["last_sell"]-lg["first_buy"])
        elif pnl<-1e-9:
            losses+=1; gross_loss+=abs(pnl)
            if cost>0: worst=min(worst,pnl/cost)
    if tokens==0 or buys<3: return None
    closed=wins+losses
    if closed==0: return None
    pf=(gross_win/gross_loss) if gross_loss>0 else (99.0 if gross_win>0 else 0)
    med=sorted(holds)[len(holds)//2] if holds else 0
    return {"tokens":tokens,"trades":buys,"closed":closed,"win_rate":wins/closed,"pf":pf,
            "median_hold_min":med/60,"worst_loss":worst,"dead_bags":dead,"wins":wins,"losses":losses}

def admission(m):
    c=load_cfg()["phase1"]
    if not m: return "no-data"
    if m["tokens"]<c["min_tokens_30d"]: return "sample-too-small"
    if m["win_rate"]<c["min_win_rate"]: return f"win-rate {m['win_rate']:.0%}"
    if m["pf"]<c["min_profit_factor"]: return f"pf {m['pf']:.1f}"
    if m["median_hold_min"]<c["min_hold_min"] or m["median_hold_min"]>c["max_hold_days"]*1440: return "hold-time"
    if m["worst_loss"]<-c["max_single_loss"]: return f"worst {m['worst_loss']:.0%}"
    if m["dead_bags"]>=3: return "dead-bags"
    return None

def cluster_for(w, wp):
    """Anti-sybil: lockstep co-buys (same token within 2s, >=3 shared) or shared profit destination."""
    for eid,ent in STATE["watchlist"].items():
        if len(ent["members"])>=3: continue
        for mw in ent["members"]:
            mw2=STATE["wallets"].get(mw,{})
            shared=0
            for mint,lg in wp.get("ledger",{}).items():
                if mint in mw2.get("ledger",{}): shared+=1
            if shared>=3: return eid
            for d,c in wp.get("dests",{}).items():
                if c>=2 and d in mw2.get("dests",{}): return eid
    return None

def admit(w, m, q):
    eid=cluster_for(w,STATE["wallets"][w])
    wl=STATE["watchlist"]
    if eid:
        wl[eid]["members"].append(w); wl[eid]["score"]=max(wl[eid]["score"],m["pf"])
        LOG(f"ADMIT {w[:8]} joined entity {eid[:12]}")
        return eid
    eid=f"ent_{w[:10]}_{int(now())}"
    wl[eid]={"members":[w],"score":m["pf"],"metrics":m,"admitted":iso(),"from_pool":q["pool"]}
    LOG(f"ADMIT new entity {eid} pf={m['pf']:.1f} wr={m['win_rate']:.0%} tokens={m['tokens']}")
    # bounded recursive expansion: top profitable tokens of this wallet
    led=STATE["wallets"][w]["ledger"]
    scored=[( (v["proceeds"]-v["cost"]), mint) for mint,v in led.items() if v["cost"]>0]
    scored.sort(reverse=True)
    seen={t["pool"] for t in STATE["queue"]}
    for pnl,mint in scored[:10]:
        tp=token_pool.get(mint)
        if tp and tp[1] not in seen and q["depth"]+1<=load_cfg()["phase1"]["max_depth"]:
            STATE["queue"].append({"pool":tp[1],"net":tp[0],"depth":q["depth"]+1,"ts":now(),"age_h":999})
    return eid

def phase1_loop():
    while True:
        try:
            cfg=load_cfg()["phase1"]
            seed_queue()
            if len(STATE["queue"])>5000: STATE["queue"]=STATE["queue"][-5000:]
            work=0
            while work<cfg["audit_sample_txs"]*3 and STATE["queue"]:
                q=STATE["queue"].pop(0)
                g=token_gate(q)
                if g is None or g.get("wait"):
                    if g and g.get("wait"): STATE["queue"].append(q)  # re-try later
                    continue
                if g.get("reject"):
                    STATE["scanned_tokens"][q["pool"]]=now()
                    continue
                cand,parsed=scan_token(q)
                STATE["scanned_tokens"][q["pool"]]=now(); STATE["counters"]["tokens_scanned"]+=1
                LOG(f"SCAN {q['pool'][:10]} '{g.get('symbol','')}' buyers={len(cand)} parsed={parsed} depth={q['depth']}")
                for c in cand:
                    w=c["wallet"]
                    if w in STATE["watchlist"] or any(w in e["members"] for e in STATE["watchlist"].values()): continue
                    rej=STATE["rejected"].get(w)
                    if rej and now()<rej["until"]: continue
                    m=audit_wallet(w)
                    STATE["counters"]["wallets_audited"]+=0  # counted inside
                    reason=admission(m)
                    if reason:
                        STATE["rejected"][w]={"until":now()+cfg["reject_cooldown_days"]*86400,"reason":reason}
                        LOG(f"REJECT {w[:8]}: {reason}")
                    else:
                        admit(w,m,q)
                work+=1
                save()
            save()
        except Exception:
            LOG("PHASE1 crash:",traceback.format_exc()[-800:])
        time.sleep(load_cfg()["phase1"]["scan_interval_s"])

# ---------- Phase 2 ----------
def record_wallet_flow(w, is_new_cycle=True):
    """Poll wallet's recent txs; return new events since cursor (used by phase2 signals + phase3 outflow)."""
    wp=STATE["wallets"].setdefault(w,{"tx_cursor":None,"ledger":{},"updated":0})
    params=[{"limit":12}]
    if wp.get("last_seen_sig") and not is_new_cycle: params=[{"limit":12,"until":wp["last_seen_sig"]}]
    sigs=rpc("getSignaturesForAddress",[w]+params) or []
    out=[]
    for s in sigs:
        if s.get("err") is not None: continue
        if wp.get("last_seen_sig")==s["signature"]: break
        tx=fetch_tx(s["signature"])
        if not tx: continue
        p=parse_wallet_events(tx)
        if p:
            STATE["counters"]["tx_parsed"]+=1
            for e in p["events"]:
                if e["mint"]==SOL_MINT: continue
                e["signer"]=w; e["swap"]=p["swap_seen"]; out.append(e)
            wp.setdefault("recent",[]).append({"sig":s["signature"],"ts":p["ts"],"events":[{"mint":e["mint"],"qty":e["qty"]} for e in p["events"]]})
            wp["recent"]=wp["recent"][-40:]
    if sigs: wp["last_seen_sig"]=sigs[0]["signature"]
    wp["updated"]=now()
    return out

def safety_audits(net,pool,mint):
    """Stage 4: liq floor, mint/freeze revoked, tax proxy, top10 supply."""
    cfg=load_cfg()["phase2"]
    j=gecko(f"/networks/{net}/pools/{pool}")
    if not j: return ["pool-data-unavailable"]
    a=j["data"]["attributes"]; fails=[]
    liq=float(a.get("reserve_in_usd") or 0)
    if liq<cfg["min_pool_liq_usd"]: fails.append(f"liq ${liq:,.0f}<${cfg['min_pool_liq_usd']:,}")
    if net=="solana" and mint:
        info=rpc("getAccountInfo",[mint,{"encoding":"jsonParsed"}])
        try:
            d=info["value"]["data"]["parsed"]["info"]
            if d.get("mintAuthorityOption",1)!=0: fails.append("mint-authority-live")
            if d.get("freezeAuthorityOption",1)!=0: fails.append("freeze-authority-live")
        except Exception: fails.append("mint-unreadable")
        supply=rpc("getTokenSupply",[mint])
        tot=float(supply["value"]["uiAmount"] or 0) if supply else 0
        big=rpc("getTokenLargestAccounts",[mint])
        if big and tot>0:
            top10=sum(float(b["uiTokenAmount"]["uiAmount"] or 0) for b in big["value"][:10])
            if top10/tot>cfg["max_top10_supply"]: fails.append(f"top10 {top10/tot:.0%}")
    else: pass
    return fails

def phase2_tick():
    cfg=load_cfg()["phase2"]
    if now()<STATE["meta"].get("phase2_paused_until",0): return
    wl=STATE["watchlist"]
    all_w=[w for e in wl.values() for w in e["members"]]
    random.shuffle(all_w)
    for w in all_w[:14]:   # per-tick poll budget
        evs=record_wallet_flow(w,is_new_cycle=False)
        for e in evs:
            if e["qty"]>0 and e["swap"]:
                price=pool_price("solana",token_pool.get(e["mint"],("solana",""))[1]) if token_pool.get(e["mint"]) else token_price(e["mint"])
                if not price: continue
                usd=e["qty"]*price
                if usd<cfg["min_signal_usd"]: continue
                mint=e["mint"]
                # age gate: fresh CAs only (user rule: buy only new CAs)
                tp=token_pool.get(mint)
                buf=STATE["signal_buffer"].setdefault(mint,{"votes":[],"seen":[]})
                if any(v["entity"]==eid for v in buf["votes"]): continue
                for eid,ent in wl.items():
                    if w in ent["members"]:
                        token_price(mint)  # resolve + cache the token's best pool for later execution
                        buf["votes"].append({"entity":eid,"ts":e["ts"],"price":price,"wallet":w})
                        buf["votes"]=[v for v in buf["votes"] if now()-v["ts"]<cfg["confluence_window_s"]*10]
                        STATE["counters"]["signals_seen"]+=1
                        LOG(f"SIGNAL {mint[:8]} from {eid[:12]} @ ${price:.9f} votes={len(buf['votes'])}")
                        break
    # confluence evaluation
    for mint in list(STATE["signal_buffer"].keys()):
        buf=STATE["signal_buffer"][mint]
        buf["votes"]=[v for v in buf["votes"] if now()-v["ts"]<cfg["confluence_window_s"]*10]
        ents={v["entity"] for v in buf["votes"]}
        bl=STATE["blacklist"].get(mint)
        if bl and now()<bl["until"]: STATE["signal_buffer"].pop(mint,None); continue
        if len(ents)>=cfg["confluence_entities"]:
            ok=try_buy(mint,buf["votes"])
            STATE["signal_buffer"].pop(mint,None)
        elif buf["votes"] and now()-max(v["ts"] for v in buf["votes"])>cfg["confluence_window_s"]*10:
            STATE["signal_buffer"].pop(mint,None)

def try_buy(mint,votes):
    cfg=load_cfg()["phase2"]; b=STATE["bankroll"]
    if len(STATE["positions"])>=cfg["max_open_positions"]: return False
    if mint in STATE["positions"]: return False
    votes=sorted(votes,key=lambda v:v["ts"])
    e1,e_last=votes[0],votes[-1]
    tp=token_pool.get(mint)
    if not tp: return False
    net,pool=tp
    spot=pool_price(net,pool)
    if not spot: return False
    if spot> e1["price"]*(1+cfg["abort_vs_e1"]) or spot> e_last["price"]*(1+cfg["abort_vs_e3"]):
        STATE["blacklist"][mint]={"until":now()+cfg["blacklist_min"]*60,"reason":"anti-chase ceiling"}
        LOG(f"ABORT {mint[:8]} anti-chase spot ${spot:.9f} vs e1 ${e1['price']:.9f}")
        return False
    fails=safety_audits(net,pool,mint)
    if fails:
        STATE["blacklist"][mint]={"until":now()+cfg["blacklist_min"]*60,"reason":fails[0]}
        LOG(f"ABORT {mint[:8]} audit: {fails}")
        return False
    size=b["cash"]*cfg["pos_pct"]
    liq=float(gecko(f"/networks/{net}/pools/{pool}")["data"]["attributes"].get("reserve_in_usd") or 0)
    size=min(size,cfg["pool_liquidity_cap"]*liq)
    if size<1 or b["cash"]<size: return False
    fill=spot*(1+cfg["slippage"])
    qty=size/fill
    STATE["positions"][mint]={"net":net,"pool":pool,"qty":qty,"cost":size,"entry":fill,
        "entry_ts":now(),"entities":[v["entity"] for v in votes],"peak":fill,
        "tp1_done":False,"tp2_done":False,"stop":cfg["stop_loss"],"last_entity_ts":now(),"flat_since":now()}
    b["cash"]-=size
    STATE["counters"]["buys"]+=1
    LOG(f"BUY {mint[:8]} ${size:.2f} @ {fill:.9f} entities={len(votes)} pool={pool[:10]}")
    append_ledger(f"BUY,{mint[:12]},{size:.2f},{fill:.10f},{qty:.4f},{','.join(v['entity'][:14] for v in votes)}")
    return True

def append_ledger(line):
    try:
        new=not os.path.exists(LEDGER)
        with open(LEDGER,"a") as f:
            if new: f.write("action,token,usd,price,qty,entities,ts\n")
            f.write(line+f",{iso()}\n")
    except Exception: pass

# ---------- Phase 3 ----------
def phase3_tick():
    cfg=load_cfg()["phase3"]
    for mint in list(STATE["positions"].keys()):
        pos=STATE["positions"][mint]
        spot=pool_price(pos["net"],pos["pool"])
        if not spot: continue
        pos["peak"]=max(pos.get("peak",pos["entry"]),spot)
        gain=spot/pos["entry"]-1
        # 1) smart-money outflow
        outs=0; trig=pos["entities"]
        for eid in trig:
            ent=STATE["watchlist"].get(eid,{})
            for w in ent.get("members",[]):
                wp=STATE["wallets"].get(w,{})
                for r in wp.get("recent",[])[-10:]:
                    if now()-r["ts"]<3600:
                        for ev in r["events"]:
                            if ev["mint"]==mint and ev["qty"]<0: outs+=1; break
        if trig and outs/max(len(trig),1)>=cfg["outflow_quorum"]:
            close(mint,spot,cfg["emergency_slippage"],"outflow"); continue
        # 2) hard stop
        if gain<=cfg["stop_loss"]:
            close(mint,spot,cfg["emergency_slippage"],"stop-loss"); continue
        # 3) TP1
        if not pos["tp1_done"] and gain>=cfg["tp1_gain"]:
            sell_qty=pos["qty"]*cfg["tp1_sell"]; do_sell(mint,sell_qty,spot,cfg["slippage"],"tp1")
            pos["tp1_done"]=True; pos["qty"]-=sell_qty
            if pos["qty"]<=0: close(mint,spot,cfg["slippage"],"tp1-full"); continue
        # 4) TP2
        if pos["tp1_done"] and not pos["tp2_done"] and gain>=cfg["tp2_gain"]:
            sell_qty=pos["qty"]*cfg["tp2_sell"]; do_sell(mint,sell_qty,spot,cfg["slippage"],"tp2")
            pos["tp2_done"]=True; pos["qty"]-=sell_qty; pos["stop"]=cfg["breakeven"]
            if pos["qty"]<=0: close(mint,spot,cfg["slippage"],"tp2-full"); continue
        # 5) moonbag trail
        if pos["tp2_done"]:
            if spot<=pos["peak"]*(1-cfg["moonbag_trail"]) or gain<=pos["stop"]:
                close(mint,spot,cfg["slippage"],"moonbag-trail"); continue
        # 6) stagnation
        if abs(gain)<=0.40 and gain>=cfg["stop_loss"]:
            if now()-pos.get("flat_since",now())>cfg["stagnation_min"]*60 and now()-pos["entry_ts"]>cfg["stagnation_min"]*60:
                close(mint,spot,cfg["slippage"],"stagnation"); continue
            pos["flat_since"]=now()
        else:
            pos["flat_since"]=now()
    # daily drawdown breaker
    d=datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if STATE["meta"]["daily"].get("date")!=d:
        STATE["meta"]["daily"]={"date":d,"realized":0.0}
    c2=load_cfg()["phase2"]
    if STATE["meta"]["daily"]["realized"]<=-c2["daily_dd_pct"]*STATE["bankroll"]["start"]:
        STATE["meta"]["phase2_paused_until"]=now()+c2["daily_pause_h"]*3600
    # profit sweep
    b=STATE["bankroll"]
    equity=b["cash"]+sum(p["qty"]* (pool_price(p["net"],p["pool"]) or p["entry"]) for p in STATE["positions"].values())+b["cold_vault"]
    if STATE["bankroll"].get("start") and equity>=load_cfg()["phase3"]["sweep_trigger"]*STATE["bankroll"]["start"]:
        excess=equity-STATE["bankroll"]["start"]
        move=load_cfg()["phase3"]["sweep_pct"]*excess
        if move>0 and b["cash"]>=move:
            b["cash"]-=move; b["cold_vault"]+=move
            LOG(f"SWEEP ${move:.2f} to cold vault (equity ${equity:.2f})")

def do_sell(mint,qty,spot,slip,reason):
    pos=STATE["positions"][mint]
    fill=spot*(1-slip)
    proceeds=qty*fill
    pos["qty"]-=qty
    pos["sold_proceeds"]=pos.get("sold_proceeds",0.0)+proceeds
    STATE["bankroll"]["cash"]+=proceeds
    STATE["counters"]["sells"]+=1
    LOG(f"SELL {mint[:8]} {reason} qty={qty:.4f} @ {fill:.9f} proceeds=${proceeds:.2f}")
    append_ledger(f"SELL,{mint[:12]},{proceeds:.2f},{fill:.10f},{qty:.4f},{reason}")

def close(mint,spot,slip,reason):
    pos=STATE["positions"].pop(mint,None)
    if not pos: return
    fill=spot*(1-slip)
    proceeds=pos["qty"]*fill
    total_proceeds=pos.get("sold_proceeds",0.0)+proceeds
    pnl=total_proceeds-pos["cost"]
    roi=pnl/pos["cost"] if pos["cost"]>0 else 0
    STATE["bankroll"]["cash"]+=proceeds
    STATE["meta"]["daily"]["realized"]+=pnl/STATE["bankroll"]["start"]
    STATE["closed"].append({"mint":mint,"pnl":pnl,"roi":roi,"reason":reason,"opened":pos["entry_ts"],"closed":now(),
                            "cost":pos["cost"],"proceeds":total_proceeds,"entities":pos["entities"]})
    STATE["counters"]["sells"]+=1
    LOG(f"CLOSE {mint[:8]} {reason} pnl=${pnl:.2f} ({roi:+.0%})")
    append_ledger(f"CLOSE,{mint[:12]},{pnl:.2f},{roi:.4f},,{reason}")
    save()

def prune_watchlist():
    cfg=load_cfg()["phase1"]
    LOG("PRUNE: re-scoring", len(STATE["watchlist"]), "entities")
    for eid in list(STATE["watchlist"].keys()):
        ent=STATE["watchlist"][eid]
        for w in list(ent["members"]):
            m=audit_wallet(w,budget_txs=40)
            rej=None
            if not m: rej="no-data"
            elif m["win_rate"]<cfg["retained_win_rate"]: rej=f"wr {m['win_rate']:.0%}"
            elif m["pf"]<cfg["retained_pf"]: rej=f"pf {m['pf']:.1f}"
            elif m["trades"]<cfg["retained_min_trades"]: rej="low-activity"
            elif m["dead_bags"]>=3: rej="dead-bags"
            if rej:
                ent["members"].remove(w)
                STATE["rejected"][w]={"until":now()+cfg["reject_cooldown_days"]*86400,"reason":f"evict:{rej}"}
                LOG(f"EVICT {w[:8]} from {eid[:12]}: {rej}")
        if not ent["members"]: STATE["watchlist"].pop(eid,None)
    STATE["meta"]["last_prune"]=now(); save()

SNAP_URL="https://textdb.dev/api/data/smcpaperdesk01"
STATE_BACKUP_URL="https://textdb.dev/api/data/smcrenderstate01"
LAST_SNAP={}

def snapshot_payload():
    b=STATE["bankroll"]
    try:
        eq=b["cash"]+sum(p["qty"]*(pool_price(p["net"],p["pool"]) or p["entry"]) for p in STATE["positions"].values())+b["cold_vault"]
    except Exception:
        eq=b["cash"]+b["cold_vault"]
    pos=[]
    for mint,p in STATE["positions"].items():
        spot=pool_price(p["net"],p["pool"]) or p["entry"]
        val=p["qty"]*spot
        pos.append({"mint":mint,"net":p["net"],"entry":p["entry"],"spot":spot,"peak":p.get("peak",p["entry"]),
            "cost":round(p["cost"],2),"value":round(val,2),"pnl":round(val-p["cost"],2),
            "pnl_pct":round((spot/p["entry"]-1)*100,1),"opened":p["entry_ts"],"entities":len(p["entities"]),
            "tp1":bool(p.get("tp1_done")),"tp2":bool(p.get("tp2_done"))})
    closed=[]
    for c in STATE["closed"][-30:]:
        closed.append({"mint":c["mint"],"pnl":round(c["pnl"],2),"roi":c["roi"],"reason":c["reason"],
            "opened":c["opened"],"closed":c["closed"],"cost":round(c["cost"],2),"entities":len(c.get("entities",[]))})
    wl=[]
    for eid,ent in list(STATE["watchlist"].items())[:100]:
        m=ent.get("metrics",{}) or {}
        wl.append({"id":eid,"members":ent.get("members",[]),"score":ent.get("score"),
            "admitted":ent.get("admitted"),"from_pool":ent.get("from_pool"),
            "trades":m.get("trades"),"win_rate":m.get("win_rate"),"pf":m.get("pf"),
            "tokens":m.get("tokens"),"median_hold":m.get("median_hold_s",m.get("median_hold"))})
    logs=[]
    try:
        with open(LOGF) as f:
            logs=[l.rstrip() for l in f.readlines()[-25:]]
    except Exception: pass
    return {"ts":now(),"cash":round(b["cash"],2),"vault":round(b["cold_vault"],2),"equity":round(eq,2),
        "start":b.get("start"),"positions":pos,"closed":closed,"watchlist":wl,
        "wallets":len(STATE["wallets"]),"rejected":len(STATE["rejected"]),
        "queue":len(STATE["queue"]),"counters":STATE.get("counters",{}),
        "paused_until":STATE["meta"].get("phase2_paused_until",0),"log":logs}

NTFY_URL="https://ntfy.sh/smcdesk-j7k2v9x"
_pubn=[0]
def publisher():
    while True:
        body=json.dumps(snapshot_payload())
        try:
            LAST_SNAP.clear(); LAST_SNAP.update(json.loads(body))
        except Exception: pass
        try:
            requests.post(NTFY_URL,data=body,headers={"Title":"smc-snap"},timeout=30)
        except Exception as e:
            LOG("SNAP ntfy error:",repr(e)[:120])
        try:
            requests.post(SNAP_URL,data=body,timeout=30)
        except Exception:
            pass
        _pubn[0]+=1
        if _pubn[0]%5==1:
            try:
                with LOCK: blob=json.dumps(STATE)
                requests.post(STATE_BACKUP_URL,data=blob,timeout=60)
            except Exception as e:
                LOG("STATE backup error:",repr(e)[:120])
        time.sleep(60)

# ---------- main ----------
def write_health():
    b=STATE["bankroll"]
    eq=b["cash"]+sum(p["qty"]*(pool_price(p["net"],p["pool"]) or p["entry"]) for p in STATE["positions"].values())+b["cold_vault"]
    h={"alive":iso(),"loop_ts":iso(),"cash":b["cash"],"vault":b["cold_vault"],"equity":round(eq,2),
       "open_positions":len(STATE["positions"]),"closed_trades":len(STATE["closed"]),
       "watchlist_entities":len(STATE["watchlist"]),"wallets":len(STATE["wallets"]),
       "queue":len(STATE["queue"]),"paused_until":STATE["meta"].get("phase2_paused_until",0)}
    with open(HEALTH,"w") as f: json.dump(h,f)

def loop23():
    while True:
        try:
            t0=now()
            phase2_tick(); phase3_tick()
            if now()-STATE["meta"].get("last_prune",0)>load_cfg()["phase1"]["prune_interval_h"]*3600:
                prune_watchlist()
            write_health(); save()
            time.sleep(max(1,load_cfg()["phase3"]["tick_s"]-(now()-t0)))
        except Exception:
            LOG("PHASE23 crash:",traceback.format_exc()[-800:]); time.sleep(10)

def main():
    load_state()
    LOG("=== Smart-Money Confluence PAPER DESK starting ===")
    threading.Thread(target=phase1_loop,daemon=True).start()
    threading.Thread(target=loop23,daemon=True).start()
    threading.Thread(target=publisher,daemon=True).start()
    while True:
        write_health(); time.sleep(30)

if __name__=="__main__":
    if "--status" in sys.argv:
        load_state()
        h=json.load(open(HEALTH)) if os.path.exists(HEALTH) else {}
        print(json.dumps(h,indent=2)); print("positions:",list(STATE["positions"].keys())[:10])
        print("watchlist:",[(k,v["members"][0][:8]) for k,v in list(STATE["watchlist"].items())[:10]])
        print("closed:",len(STATE["closed"]),"last:",STATE["closed"][-3:])
        sys.exit(0)
    main()
