import asyncio, time
from datetime import datetime, timezone
from typing import Any
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse

app = FastAPI(title="A-share Quant V4", version="4.0.0")
BASE = "https://push2.eastmoney.com"
HIS = "https://push2his.eastmoney.com"
_cache = {"at": 0, "payload": None}
CACHE_SECONDS = 180

async def get_json(client, url, params):
    r = await client.get(url, params=params, headers={"Referer":"https://quote.eastmoney.com/"})
    r.raise_for_status()
    return r.json()

async def get_universe(client):
    # Main-board A shares only: Shanghai 60xxxx and Shenzhen 00xxxx.
    # API filters include SH main board + SZ main board; code prefix is checked again.
    rows, page = [], 1
    while page <= 50:
        data = await get_json(client, f"{BASE}/api/qt/clist/get", {
            "pn": page, "pz": 100, "po": 1, "np": 1,
            "ut":"bd1d9ddb04089700cf9c27f6f7426281",
            "fltt":2, "invt":2,
            "fid":"f6",
            "fs":"m:0+t:6,m:1+t:2",
            "fields":"f12,f14,f2,f3,f5,f6,f7,f8,f9,f10,f15,f16,f17,f18,f20,f21"
        })
        diff = ((data or {}).get("data") or {}).get("diff") or []
        if not diff: break
        rows.extend(diff)
        if len(diff) < 100: break
        page += 1
    out = []
    for x in rows:
        code = str(x.get("f12",""))
        name = str(x.get("f14",""))
        if not (code.startswith("6") or code.startswith("0")): continue
        if "ST" in name.upper() or "退" in name: continue
        price = x.get("f2")
        amount = x.get("f6")
        if isinstance(price,(int,float)) and price > 0 and isinstance(amount,(int,float)):
            out.append({"code":code,"name":name,"price":price,"pct":x.get("f3"),"amount":amount,
                        "turnover":x.get("f8"),"volume_ratio":x.get("f10")})
    return sorted(out, key=lambda z:z["amount"] or 0, reverse=True)

async def get_klines(client, code):
    secid = ("1." if code.startswith("6") else "0.") + code
    data = await get_json(client, f"{HIS}/api/qt/stock/kline/get", {
        "secid":secid, "klt":101, "fqt":1, "lmt":120, "end":"20500101",
        "fields1":"f1,f2,f3,f4,f5,f6",
        "fields2":"f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61"
    })
    kl = ((data or {}).get("data") or {}).get("klines") or []
    out=[]
    for line in kl:
        p=line.split(",")
        if len(p)<11: continue
        try:
            out.append({"date":p[0],"open":float(p[1]),"close":float(p[2]),
                        "high":float(p[3]),"low":float(p[4]),"volume":float(p[5]),
                        "amount":float(p[6]),"pct":float(p[8]),"turnover":float(p[10])})
        except (ValueError, TypeError): pass
    return out

def avg(xs): return sum(xs)/len(xs) if xs else 0
def calc_score(stock, bars):
    if len(bars)<60: return None
    closes=[b["close"] for b in bars]
    vols=[b["volume"] for b in bars]
    last=closes[-1]
    ma5,ma20,ma60=avg(closes[-5:]),avg(closes[-20:]),avg(closes[-60:])
    # EMA/MACD
    def ema(vals, n):
        a=2/(n+1); e=vals[0]
        for v in vals[1:]: e=a*v+(1-a)*e
        return e
    ema12,ema26=ema(closes,12),ema(closes,26)
    macd=ema12-ema26
    trend=30 if last>ma20>ma60 else 22 if last>ma20 else 10 if last>ma60 else 0
    momentum=15 if macd>0 and closes[-1]>closes[-6] else 8 if macd>0 else 2
    vr=avg(vols[-5:])/(avg(vols[-20:-5]) or 1)
    volume=15 if 1.0<=vr<=2.5 else 10 if vr<1 else 4 if vr<=4 else 0
    amount20=avg([b["amount"] for b in bars[-20:]])
    liquidity=20 if amount20>=2e8 else 15 if amount20>=1e8 else 8 if amount20>=5e7 else 0
    rets=[abs(b["pct"]) for b in bars[-20:]]
    vol=avg(rets)
    risk=20 if vol<=2 else 15 if vol<=3 else 8 if vol<=4 else 0
    score=trend+momentum+volume+liquidity+risk
    return {**stock,"score":score,"ma20":round(ma20,2),"ma60":round(ma60,2),
            "macd":round(macd,4),"volume_ratio_5_20":round(vr,2),
            "avg_amount_20":round(amount20),"avg_abs_change_20":round(vol,2),
            "risk":"较低" if risk>=15 else "中等" if risk>=8 else "较高",
            "asof":bars[-1]["date"]}

@app.get("/api/health")
def health():
    return {"status":"ok","version":"4.0.0","server_time":datetime.now(timezone.utc).isoformat()}

@app.get("/api/screen")
async def screen(limit:int=10, scan:int=120):
    now=time.time()
    if _cache["payload"] and now-_cache["at"]<CACHE_SECONDS:
        return _cache["payload"]
    timeout=httpx.Timeout(12.0, connect=8.0)
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            universe=await get_universe(client)
            candidates=[s for s in universe if (s["amount"] or 0)>=5e7][:max(30,min(scan,200))]
            sem=asyncio.Semaphore(4)
            async def one(s):
                async with sem:
                    try:
                        bars=await get_klines(client,s["code"])
                        return calc_score(s,bars)
                    except Exception: return None
            results=await asyncio.gather(*(one(s) for s in candidates))
        valid=sorted([x for x in results if x],key=lambda x:x["score"],reverse=True)
        payload={"status":"ok","source":"东方财富网页行情接口（非商业SLA开放API）",
                 "updated_at":datetime.now(timezone.utc).isoformat(),
                 "universe_count":len(universe),"scanned_count":len(candidates),
                 "valid_count":len(valid),"results":valid[:max(1,min(limit,20))],
                 "notice":"数据可能延迟或受接口限流影响；评分仅供研究，不构成买卖建议。"}
        _cache.update(at=now,payload=payload)
        return payload
    except Exception as e:
        raise HTTPException(502,detail=f"行情源暂不可用或触发限制：{type(e).__name__}。请稍后重试。")

app.mount("/static",StaticFiles(directory="static"),name="static")
@app.get("/")
def index(): return FileResponse("static/index.html")
