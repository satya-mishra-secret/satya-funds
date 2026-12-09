#!/usr/bin/env python3
"""
rankings.py  (v6)  —  WHOLE-UNIVERSE Indian mutual-fund ranking engine
                      + TIER-0 NEXT-ALPHA LENS (NAV-only, no new data feeds).

v6 adds, on top of v5 (all computed from the same free AMFI/mfapi NAV history):
  * FACTOR TILT (returns-based style analysis): each equity fund's monthly
    excess-over-market return is regressed on the excess returns of Nifty
    factor-index proxies (Momentum / Value / Quality / Low-Vol / Alpha) to infer
    which factor the fund actually rides. -> metrics-level "factor".
    NOTE: this is RETURNS-BASED INFERENCE, not holdings-based. It says what the
    fund has *behaved* like, not what it holds. Honest by construction.
  * FACTOR REGIME: which factor is leading now (trailing 1y/6m/3m of each proxy)
    -> top-level "factor_regime". Leadership rotates by factor, so this flags the
    prevailing regime, not a permanent winner.
  * NEXT-ALPHA LENS per fund -> "lens":
      - mean_reversion / bounce-back flag: strong long-term record (top tercile
        rolling-5y) that has gone soft in the last 12m (mean reversion edge).
      - persistent_laggard flag: bottom-quartile on BOTH rolling-5y and 5y CAGR
        (the asymmetry edge -> weed, do not chase last year's winner).
      - rides_regime flag: fund's inferred factor tilt == current factor leader.
      - a plain-English "reasons" checklist for each flag (auditable, no magic).
  The headline category "score"/"rank" is UNCHANGED; the lens is additive context.

v5: 20 categories, sparkline, percentiles, trailing returns, Sharpe.
v2: runtime universe auto-discovery from mfapi.in; data-sanity gate; tie-aware
    percentile.

Only Python standard library. Runs on GitHub Actions / Colab / local.
"""
import json, sys, time, datetime as dt
from urllib.request import urlopen, Request
from urllib.error import URLError
from concurrent.futures import ThreadPoolExecutor

MFAPI_LIST = "https://api.mfapi.in/mf"
MFAPI_ONE  = "https://api.mfapi.in/mf/%s"
RF         = 0.065     # risk-free proxy for Sortino
WORKERS    = 8         # parallel NAV fetches (I/O-bound; safe for free API)
TIMEOUT    = 15        # seconds per request (fail fast, do not hang)
TRIES      = 2         # attempts per request
TRIM_DAYS  = 2600      # keep ~7 yrs of NAV for 5-yr metrics (speeds compute)
STALE_DAYS = 45        # if latest NAV older than this -> merged/dead scheme, exclude
PER_CAT_CAP= 50        # deep-score up to N per category (no serious fund sits below top 50)
MIN_REG_M  = 18        # min overlapping months for a factor-tilt regression to be trusted

# category -> (must contain ALL of, must contain NONE of)   [lower-case name match]
CATEGORIES = {
  # --- specific multi-word buckets FIRST (first full match wins) ---
  "Large & Mid Cap":     (["large","mid"],          ["index","nifty","small","flexi","fof","fund of fund"]),
  "Equity Savings":      (["equity","saving"],      ["index","nifty","fof","fund of fund"]),
  "Balanced Advantage":  (["balanced advantage"],   ["fof","fund of fund"]),
  "Dynamic Asset Alloc": (["dynamic asset"],        ["fof","fund of fund"]),
  "Aggressive Hybrid":   (["aggressive hybrid"],    ["fof","fund of fund"]),
  "Flexi Cap":           (["flexi cap"],            ["index","nifty","fof","fund of fund"]),
  "Multi Cap":           (["multi cap"],            ["index","nifty","fof","fund of fund"]),
  "Focused":             (["focused"],              ["index","nifty","fof","fund of fund"]),
  "Contra":              (["contra"],               ["index","nifty","fof","fund of fund"]),
  "Value":               (["value"],                ["index","nifty","20","50","fof","fund of fund"]),
  "ELSS":                (["elss"],                 ["index","fof","fund of fund"]),
  # --- plain-cap buckets ---
  "Large Cap":           (["large cap"],            ["mid","large & mid","large and mid","index","nifty"]),
  "Mid Cap":             (["mid cap"],              ["large","index","nifty","150","fof","fund of fund"]),
  "Small Cap":           (["small cap"],            ["index","nifty","250","fof","fund of fund"]),
  # --- hybrid / cash / debt ---
  "Arbitrage":           (["arbitrage"],            ["fof","fund of fund"]),
  "Liquid":              (["liquid"],               ["fof","fund of fund","etf"]),
  # --- index buckets (specific before generic nifty 50) ---
  "Index Nifty Next 50": (["next 50"],              ["fof","fund of fund","momentum","value","quality","alpha","low vol","esg"]),
  "Index Nifty 100":     (["nifty 100"],            ["next","fof","fund of fund","momentum","value","quality","alpha","low vol","equal","esg"]),
  "Index Nifty 500":     (["nifty 500"],            ["fof","fund of fund","momentum","value","quality","alpha","low vol","equal","esg","multicap","multi cap"]),
  "Index Nifty 50":      (["nifty 50"],             ["next","equal","midcap","smallcap","bank","fof","500","100","value","momentum","quality","alpha","low vol","esg","20"]),
}
EXCLUDE_PLANWORDS = ["idcw","dividend","payout","reinvest","bonus","regular"]

# ------------------------------------------------------------------
# FACTOR PROXIES for returns-based style analysis (Tier-0 next-alpha lens).
# All NSE single-factor indices are "Nifty ..."; we proxy each with the
# longest-history Direct-Growth INDEX FUND tracking it, discovered at runtime.
# These add a handful of extra NAV fetches; no new data source, no API keys.
# ------------------------------------------------------------------
FACTOR_PROXIES = {
  "Momentum": (["nifty","momentum"], ["fof","fund of fund","etf"]),
  "Value":    (["nifty","value"],    ["fof","fund of fund","etf","discovery"]),
  "Quality":  (["nifty","quality"],  ["fof","fund of fund","etf"]),
  "Low Vol":  (["nifty","low vol"],  ["fof","fund of fund","etf"]),
  "Alpha":    (["nifty","alpha"],    ["fof","fund of fund","etf","low"]),
}
# broad-market baseline the factor excess is measured against
MARKET_PROXY = (["nifty","500"], ["momentum","value","quality","alpha","low","equal",
                                   "fof","fund of fund","etf","multicap","multi cap","next"])
EQUITY_SKIP = ("Index", "Arbitrage", "Liquid")   # cats that get NO factor tilt (style is known/NA)

# module-level handles the parallel workers read (threads share globals)
_FEX = {}      # {factor: {(y,m): factor_excess_return}}
_MKT = {}      # {(y,m): market_return}

def is_factor_cat(cat):
    return not any(k in cat for k in EQUITY_SKIP)

# ------------------------------------------------------------------
# LAYER 2 (manual truth): subscription-status override list.
# "Is this fund open to fresh money?" is NOT in any free machine-readable feed,
# so it is maintained BY HAND here. Any fund NOT listed defaults to "open".
# Values: "closed" (no fresh money), "sip_only" (SIP ok, no lump-sum), "lump_ok".
# When you hear a fund restricted/reopened (it's always fund news), add/edit a line
# and bump STATUS_CHECKED to today's date -> the dashboard tracks that date and
# nags you if it goes stale.
# ------------------------------------------------------------------
STATUS_CHECKED = "2026-07-19"          # <-- update this whenever you review the list
STATUS_OVERRIDES = {
    "nippon india small cap": "sip_only",   # closed to lump-sum since Jul 2023 (verified)
    # "sbi small cap":        "sip_only",    # <- confirm & uncomment if restricted
    # "axis small cap":       "sip_only",    # <- confirm & uncomment if restricted
    # "<fund name substring>":"closed",       # <- add new restrictions here
}
def status_for(name):
    n=(name or "").lower()
    for key,val in STATUS_OVERRIDES.items():
        if key in n: return val
    return "open"

def norm(s):
    # normalise so "Mid-Cap" == "mid cap", collapse spaces
    return " ".join(s.lower().replace("-"," ").replace("&"," & ").split())

def get_json(url, timeout=TIMEOUT, tries=TRIES):
    last=None
    for _ in range(tries):
        try:
            req=Request(url, headers={"User-Agent":"rankings.py/6"})
            with urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode())
        except Exception as e:
            last=e; time.sleep(0.4)
    raise last

# ---------- discovery ----------
def discover():
    allschemes = get_json(MFAPI_LIST)
    buckets = {c: [] for c in CATEGORIES}
    for s in allschemes:
        name = (s.get("schemeName") or ""); low = norm(name)
        if "direct" not in low or "growth" not in low: continue
        if any(w in low for w in EXCLUDE_PLANWORDS): continue
        for cat,(inc,exc) in CATEGORIES.items():
            if all(k in low for k in inc) and not any(k in low for k in exc):
                buckets[cat].append((str(s.get("schemeCode")), name.split(" - ")[0].strip()))
                break
    return buckets, len(allschemes), allschemes

def _discover_matches(allschemes, inc, exc, cap=4):
    out=[]
    for s in allschemes:
        name=(s.get("schemeName") or ""); low=norm(name)
        if "direct" not in low or "growth" not in low: continue
        if any(w in low for w in EXCLUDE_PLANWORDS): continue
        if all(k in low for k in inc) and not any(k in low for k in exc):
            out.append((str(s.get("schemeCode")), name.split(" - ")[0].strip()))
        if len(out)>=cap: break
    return out

# ---------- NAV + metrics ----------
def fetch_nav(code):
    j = get_json(MFAPI_ONE % code)
    out=[]
    for row in j.get("data", []):
        try:
            out.append((dt.datetime.strptime(row["date"],"%d-%m-%Y").date(), float(row["nav"])))
        except Exception: pass
    out.sort(key=lambda x:x[0])
    if out:                                   # keep only recent history -> faster metrics
        cutoff=out[-1][0]-dt.timedelta(days=TRIM_DAYS)
        trimmed=[x for x in out if x[0]>=cutoff]
        if len(trimmed)>=250: out=trimmed
    return out

def nav_before(series, target):
    lo,hi,res=0,len(series)-1,None
    while lo<=hi:
        m=(lo+hi)//2
        if series[m][0]<=target: res=series[m][1]; lo=m+1
        else: hi=m-1
    return res
def cagr(series, yrs):
    if not series: return None
    ed,ev=series[-1]; sv=nav_before(series, ed-dt.timedelta(days=int(365.25*yrs)))
    return None if (not sv or sv<=0) else (ev/sv)**(1/yrs)-1
def rolling(series, wy, step=30):
    if len(series)<2: return []
    ed=series[-1][0]; w=dt.timedelta(days=int(365.25*wy)); res=[]; cur=series[0][0]+w
    while cur<=ed:
        v0=nav_before(series,cur-w); v1=nav_before(series,cur)
        if v0 and v1 and v0>0: res.append((v1/v0)**(1/wy)-1)
        cur+=dt.timedelta(days=step)
    return res
def monthly(series):
    bm={}
    for d,v in series: bm[(d.year,d.month)]=v
    ks=sorted(bm); return [bm[ks[i]]/bm[ks[i-1]]-1 for i in range(1,len(ks)) if bm[ks[i-1]]>0]
def monthly_navmap(series):
    bm={}
    for d,v in series: bm[(d.year,d.month)]=v   # series sorted asc -> last NAV in month wins
    return bm
def monthly_rets_map(series):
    bm=monthly_navmap(series); ks=sorted(bm); out={}
    for i in range(1,len(ks)):
        if bm[ks[i-1]]>0: out[ks[i]]=bm[ks[i]]/bm[ks[i-1]]-1
    return out
def stdev(xs):
    if len(xs)<2: return None
    m=sum(xs)/len(xs); return (sum((x-m)**2 for x in xs)/(len(xs)-1))**0.5
def sortino(series):
    mr=monthly(series)
    if len(mr)<12: return None
    ann=(1+sum(mr)/len(mr))**12-1; downs=[min(0,r-RF/12) for r in mr]
    dd=(sum(d*d for d in downs)/len(downs))**0.5*(12**0.5)
    return None if dd==0 else (ann-RF)/dd
def maxdd(series):
    peak,md=-1,0
    for _,v in series:
        peak=max(peak,v)
        if peak>0: md=min(md,v/peak-1)
    return md
def vol(series):
    s=stdev(monthly(series)); return None if s is None else s*(12**0.5)
def ret_abs(series, days):
    if not series: return None
    ed,ev=series[-1]; sv=nav_before(series, ed-dt.timedelta(days=days))
    return None if (not sv or sv<=0) else ev/sv-1
def trailing(series):
    return {"1m":ret_abs(series,30),"3m":ret_abs(series,91),"6m":ret_abs(series,182),
            "1y":cagr(series,1),"2y":cagr(series,2),"3y":cagr(series,3),
            "5y":cagr(series,5),"7y":cagr(series,7),"10y":cagr(series,10)}
def metrics(series):
    r5=rolling(series,5)
    return {"cagr_3y":cagr(series,3),"cagr_5y":cagr(series,5),
      "roll5_min":(min(r5) if r5 else None),"roll5_avg":(sum(r5)/len(r5) if r5 else None),
      "roll5_pos_pct":(sum(1 for r in r5 if r>0)/len(r5) if r5 else None),
      "volatility":vol(series),"sortino":sortino(series),"max_drawdown":maxdd(series),
      "history_days":(series[-1][0]-series[0][0]).days if len(series)>1 else 0,
      "sharpe":(lambda c5,v:((c5-RF)/v) if (c5 is not None and v) else None)(cagr(series,5),vol(series)),
      "trailing":trailing(series)}

# ---------- factor-tilt (returns-based style analysis) ----------
def beta_corr(y_map, x_map):
    """OLS beta of y on x and their correlation, over common months. NAV-only."""
    common=sorted(set(y_map)&set(x_map))
    if len(common)<MIN_REG_M: return None,None
    xs=[x_map[k] for k in common]; ys=[y_map[k] for k in common]
    n=len(xs); mx=sum(xs)/n; my=sum(ys)/n
    sxx=sum((x-mx)**2 for x in xs)
    if sxx<=0: return None,None
    sxy=sum((xs[i]-mx)*(ys[i]-my) for i in range(n))
    syy=sum((y-my)**2 for y in ys)
    beta=sxy/sxx
    corr=(sxy/((sxx*syy)**0.5)) if syy>0 else None
    return beta, corr

def excess_map(ret_map, mkt_map):
    return {k: ret_map[k]-mkt_map[k] for k in ret_map if k in mkt_map}

def fund_tilt(series):
    """Infer factor tilt: regress fund excess-over-market on each factor's excess.
    Reads module globals _FEX (factor excess maps) and _MKT (market returns)."""
    if not _FEX or not _MKT: return None
    fex=excess_map(monthly_rets_map(series), _MKT)
    if len(fex)<MIN_REG_M: return None
    betas={}; corrs={}
    for fac,xmap in _FEX.items():
        b,c=beta_corr(fex, xmap)
        if b is not None:
            betas[fac]=round(b,2); corrs[fac]=(round(c,2) if c is not None else None)
    if not betas: return None
    # dominant = largest positive beta that is also meaningfully correlated
    cand=[(f,betas[f]) for f in betas if betas[f]>0.15 and (corrs.get(f) or 0)>=0.30]
    dom=max(cand,key=lambda x:x[1])[0] if cand else "Blend"
    return {"betas":betas,"corr":corrs,"dominant":dom}

def factor_regime(fac_series):
    """Which factor leads now. Ranked by trailing 1y of each proxy."""
    rows=[]
    for fac,s in fac_series.items():
        rows.append({"factor":fac,
                     "r3m":_r(ret_abs(s,91)),"r6m":_r(ret_abs(s,182)),
                     "r1y":_r(cagr(s,1)),"r3y":_r(cagr(s,3))})
    ranked=sorted([r for r in rows if r["r1y"] is not None],
                  key=lambda r:r["r1y"], reverse=True)
    leader=ranked[0]["factor"] if ranked else None
    return leader, ranked
def _r(x,n=4): return None if x is None else round(x,n)

# ---------- sanity gate ----------
def data_ok(cat, m):
    if m["history_days"] < 400: return False, "insufficient history"
    c5=m["cagr_5y"]
    if "Arbitrage" in cat:
        if m["max_drawdown"] is not None and m["max_drawdown"] < -0.06: return False,"drawdown too deep for arbitrage (bad plan?)"
        if m["volatility"] is not None and m["volatility"] > 0.06: return False,"volatility too high for arbitrage (bad plan?)"
        if c5 is not None and c5 < 0.02: return False,"return too low for arbitrage (IDCW plan?)"
    elif "Index" in cat:
        if m["volatility"] is not None and m["volatility"] < 0.05: return False,"volatility ~0 (IDCW/bad series?)"
        if c5 is not None and c5 < 0: return False,"negative 5y (bad series?)"
    elif "Liquid" in cat:
        if c5 is not None and c5 < 0.03: return False,"return too low (IDCW/bad series?)"
        if m["volatility"] is not None and m["volatility"] > 0.04: return False,"volatility too high for a liquid fund"
    else:
        if c5 is not None and c5 < 0: return False,"negative 5y for equity (IDCW/bad series?)"
    return True, ""

# ---------- scoring (tie-aware percentile) ----------
def pct_rank(val, arr, higher=True):
    vals=[x for x in arr if x is not None]
    if val is None or len(vals)<2: return 0.5
    worse=sum(1 for x in vals if (x<val)==higher); ties=sum(1 for x in vals if x==val)
    return (worse+0.5*ties)/len(vals)
def rag(p): return "na" if p is None else ("green" if p>=0.66 else ("amber" if p>=0.33 else "red"))
WEIGHTS={"roll5_avg":.20,"roll5_min":.15,"roll5_pos_pct":.10,"sortino":.20,"max_drawdown":.15,"cagr_5y":.12,"volatility":.08}
def score(funds, regime_leader=None):
    def col(k): return [f["metrics"].get(k) for f in funds]
    for f in funds:
        m=f["metrics"]; comp=w=0.0; f["rag"]={}
        f["pctl"]={}
        for k,wt in WEIGHTS.items():
            p=pct_rank(m.get(k), col(k), higher=(k!="volatility"))
            f["rag"][k]=rag(p); f["pctl"][k]=round(p,3); comp+=wt*p; w+=wt
        f["score"]=round(100*comp/w,1) if w else None
    funds.sort(key=lambda f:(f["score"] is not None, f["score"] or 0), reverse=True)
    for i,f in enumerate(funds): f["rank"]=i+1
    add_lens(funds, regime_leader)
    return funds

def add_lens(funds, regime_leader):
    """Tier-0 next-alpha lens: additive flags + plain-English reasons. No new score."""
    tr1=[(f["metrics"].get("trailing") or {}).get("1y") for f in funds]
    for f in funds:
        p=f.get("pctl",{}); m=f["metrics"]
        lt=p.get("roll5_avg",0.5)                                   # long-term strength pctl
        rc=pct_rank((m.get("trailing") or {}).get("1y"), tr1, higher=True)  # recent (1y) pctl
        cons=p.get("roll5_pos_pct",0.5); downs=p.get("sortino",0.5)
        mean_rev = lt>=0.66 and rc<=0.50
        laggard  = p.get("roll5_avg",1)<=0.25 and p.get("cagr_5y",1)<=0.25
        reasons=[]; flags=[]
        if mean_rev:
            flags.append("bounceback")
            reasons.append("Strong long-term record (top third on rolling-5y) but soft last 12m — mean-reversion / bounce-back candidate.")
        if laggard:
            flags.append("laggard")
            reasons.append("Bottom quartile on BOTH rolling-5y and 5y CAGR — persistent laggard; candidate to weed, not to hold hoping for a turnaround.")
        if cons>=0.66:
            reasons.append("Positive in %d%% of rolling-5y windows — top-third consistency."%round((m.get("roll5_pos_pct") or 0)*100))
        if downs>=0.66:
            reasons.append("Top-third downside protection (Sortino) — losses cushioned better than peers.")
        rides=False
        fac=f.get("factor")
        if fac and fac.get("dominant") not in (None,"Blend"):
            d=fac["dominant"]
            reasons.append("Returns-based tilt: %s (β=%.2f vs market excess) — behaves like a %s fund."%(d,fac["betas"].get(d,0.0),d.lower()))
            if regime_leader and d==regime_leader:
                rides=True; flags.append("regime")
                reasons.append("Its %s tilt matches the current factor leader — riding the prevailing regime (regimes rotate; not a permanent edge)."%d)
        f["lens"]={"flags":flags,"reasons":reasons,
                   "longterm_pctl":round(lt,2),"recent_pctl":round(rc,2),
                   "mean_reversion":mean_rev,"persistent_laggard":laggard,"rides_regime":rides}

def spark_series(series, n=24, yrs=5):
    """Downsampled growth curve rebased to 100 over the last `yrs` years (for a UI sparkline)."""
    if not series: return []
    ed=series[-1][0]; start=ed-dt.timedelta(days=int(365.25*yrs))
    pts=[(d,v) for d,v in series if d>=start] or list(series)
    if len(pts)<2: return []
    base=pts[0][1]
    if not base: return []
    step=max(1,len(pts)//n); samp=pts[::step]
    if samp[-1]!=pts[-1]: samp.append(pts[-1])
    return [round(100.0*v/base,1) for _,v in samp]

def _fetch_one(item):
    cat,code,name=item
    try:
        s=fetch_nav(code)
        if len(s)<250: return (cat,None,name,"short")
        if (dt.date.today()-s[-1][0]).days > STALE_DAYS:
            return (cat,None,name,"stale NAV (merged/renamed/dead scheme)")
        m=metrics(s); ok,why=data_ok(cat,m)
        rec={"code":code,"name":name,"metrics":m,"status":status_for(name),"spark":spark_series(s)}
        rec["factor"]=fund_tilt(s) if is_factor_cat(cat) else None
        return (cat,(rec if ok else None),name,("" if ok else why))
    except Exception as e:
        return (cat,None,name,str(e)[:60])

# ---------- factor proxy loading ----------
def _best_proxy(cands):
    best=None
    for code,name in cands:
        try:
            s=fetch_nav(code)
            if len(s)<250: continue
            if (dt.date.today()-s[-1][0]).days>STALE_DAYS: continue
            hd=(s[-1][0]-s[0][0]).days
            if best is None or hd>best[0]: best=(hd,s,name,code)
        except Exception: continue
    return best  # (history_days, series, name, code) or None

def load_factor_proxies(allschemes):
    fac_series={}; fac_names={}
    for fac,(inc,exc) in FACTOR_PROXIES.items():
        b=_best_proxy(_discover_matches(allschemes,inc,exc))
        if b: fac_series[fac]=b[1]; fac_names[fac]=b[2]
    mb=_best_proxy(_discover_matches(allschemes,*MARKET_PROXY))
    mkt_series=mb[1] if mb else None; mkt_name=mb[2] if mb else None
    return fac_series, fac_names, mkt_series, mkt_name

def build():
    global _FEX,_MKT
    t0=time.time()
    buckets, total, allschemes = discover()

    # ---- Tier-0: load factor proxies, build excess maps, read the regime ----
    fac_series, fac_names, mkt_series, mkt_name = load_factor_proxies(allschemes)
    regime_leader, regime_rows = (None, [])
    if mkt_series and fac_series:
        _MKT = monthly_rets_map(mkt_series)
        _FEX = {f: excess_map(monthly_rets_map(s), _MKT) for f,s in fac_series.items()}
        regime_leader, regime_rows = factor_regime(fac_series)
        print("factor proxies: %s | market=%s | regime leader=%s"
              %(", ".join("%s<%s>"%(f,fac_names[f]) for f in fac_series), mkt_name, regime_leader),
              file=sys.stderr)
    else:
        print("WARN: factor/market proxy not found -> lens runs without factor tilt",file=sys.stderr)

    tasks=[]; discovered={}
    for cat, funds in buckets.items():
        seen=set(); cand=[]
        for code,name in funds:
            if code in seen: continue
            seen.add(code); cand.append((cat,code,name))
        discovered[cat]=len(cand)
        tasks += cand[:PER_CAT_CAP]
    print("discovered %d categories, %d funds to fetch (parallel x%d)"%(len(buckets),len(tasks),WORKERS),file=sys.stderr)

    results={c:[] for c in buckets}; flagged={c:[] for c in buckets}
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for cat,rec,name,why in ex.map(_fetch_one, tasks):
            if rec is not None: results[cat].append(rec)
            elif why not in ("short",""): flagged[cat].append({"name":name,"why":why})

    out={"generated":dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC"),
         "universe_entries_scanned":total,
         "status_checked":STATUS_CHECKED,
         "source":"mfapi.in / AMFI open NAV data; whole-universe auto-discovery; metrics by rankings.py v6 (broadened categories + sparkline + percentiles + trailing returns + Sharpe + Tier-0 next-alpha lens: returns-based factor tilt, factor regime, mean-reversion + persistent-laggard flags)",
         "stale_after_days":90,
         "factor_regime":{
            "as_of":dt.date.today().isoformat(),
            "leader":regime_leader,
            "ranked":regime_rows,
            "proxies":fac_names,
            "market_proxy":mkt_name,
            "method":"Returns-based (NAV-only) style inference: each fund's monthly excess-over-market return regressed on each Nifty factor-index proxy's excess. Behaviour, not holdings. Leadership rotates by regime."
         },
         "categories":{},"meta":{}}
    for cat in buckets:
        sc=score(results[cat], regime_leader)
        out["categories"][cat]=sc
        out["meta"][cat]={"discovered":discovered[cat],"scored":len(sc),
                          "flagged":len(flagged[cat]),"flagged_detail":flagged[cat][:8]}
        print("%-16s discovered=%d scored=%d flagged=%d"%(cat,discovered[cat],len(sc),len(flagged[cat])),file=sys.stderr)
    with open("rankings.json","w") as f: json.dump(out,f,indent=1,default=str)
    print("done in %.1fs; scanned %d entries; regime leader=%s"%(time.time()-t0,total,regime_leader))

if __name__=="__main__": build()
