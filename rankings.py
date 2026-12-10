#!/usr/bin/env python3
"""
rankings.py  (v11) —  WHOLE-UNIVERSE Indian mutual-fund ranking engine

v11: keeps each fund's FULL NAV history (metrics now use a ~12-year window so rolling-5y spans
the fund's life incl. the 2020 crash); records true inception, nav_asof and age_years per fund;
exposes roll5_from / roll5_to / roll5_n so the UI can say which windows a rolling figure covers;
and pulls Kuvera's risk label (SEBI riskometer) + manager when present. Fund "star ratings" are
proprietary and NOT in any free feed, so they are deliberately not sourced.

                      + TIER-0 NEXT-ALPHA LENS (NAV-only)
                      + TIER-1 COST & CAPACITY (free expense-ratio + AUM)
                      + POINT-IN-TIME BACKTEST (`python rankings.py backtest`)
                      + PER-CATEGORY CONFIDENCE (backtest.json "by_category").

v10 fix: Kuvera reports AUM in units of Rs 10 lakh, so AUM showed 10x too high (SBI Contra
was Rs 4.4 lakh cr instead of ~Rs 44,443 cr). AUM is now divided by 10 -> Rs crore, with a
sanity ceiling. Capacity ranking was unaffected (it is a within-category rank), only the
displayed rupee figure was wrong.

v9 adds, to the backtest: a per-category confidence verdict (strong / moderate / weak /
untested) based on how much the lens's top-quartile beat its cohort IN THAT CATEGORY.
Written to backtest.json under "by_category" so the engine's merged Decision Surface can
badge each sleeve and mute the lens where history shows no edge.

v8 adds:
  * BACKTEST (`python rankings.py backtest` -> backtest.json + console table): a strict
    point-in-time test of whether the lens predicts forward returns out of sample. At each
    past date it ranks funds using only NAV up to that date, then measures the forward
    3-year return of the top-quartile / bounce-back / laggard buckets vs the cohort median.
    Honest about survivorship bias (dead funds absent -> read the SPREAD, not the level).
  * PERSISTENCE made rigorous: a "persistent laggard" now needs to be below the category
    median at 1y, 3y AND 5y and bottom-quartile on rolling-5y (weak at every horizon over
    4y+, not one bad year) -- was just bottom-quartile on two 5y measures.
  * BOUNCE-BACK is now COST-GATED: a cheap fund in a slump is flagged a higher-quality
    bounce-back; an expensive one is down-weighted (its lag may be the fee, not a dip).
  * Fixes a latent bug in pct_rank for the "lower-is-better" direction (affected volatility
    and now cost) that could push a percentile above 1.0.

v7 adds, on top of v6 (still free, no API keys):
  * EXPENSE RATIO (TER) + AUM per fund -> "expense_ratio", "aum".
    Source join: AMFI's free NAVAll.txt gives {AMFI scheme code -> ISIN}; the ISIN
    is then looked up on Kuvera's free, no-auth API (captnemo mirror as fallback).
    mfapi scheme codes ARE AMFI codes, so the join is exact. Fully OPTIONAL
    (ENRICH_COST) and DEGRADES GRACEFULLY: if a source is down or a field is
    missing, the value stays null and the Tier-0 lens is unaffected. The extractor
    is tolerant of field-name variants and validates ranges (no guessed numbers).
  * COST RANK within category -> "cost_pctl" (lower TER = better); cost is one of
    the few robust predictors of future net return.
  * CAPACITY WATCH for Small/Mid Cap -> "aum_pctl" + a lens flag when a fund's AUM
    sits in the top fifth of its category (a very large small/mid-cap fund can
    struggle to deploy into smaller stocks). RELATIVE within category -> no
    invented rupee threshold.
  NOTE: on the FIRST GitHub Actions run, check the stderr "cost/AUM enriched"
  line + sample; if Kuvera changed a field name, widen the key lists in
  _extract_cost (nothing is fabricated in the meantime, values just show blank).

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
TRIM_DAYS  = 4380      # keep ~12 yrs of NAV for metrics (so rolling-5y windows span the fund's life, incl. 2020)
STALE_DAYS = 45        # if latest NAV older than this -> merged/dead scheme, exclude
PER_CAT_CAP= 50        # deep-score up to N per category (no serious fund sits below top 50)
MIN_REG_M  = 18        # min overlapping months for a factor-tilt regression to be trusted

# --- Tier-1: cost (expense ratio) + capacity (AUM). Free, no API key. ---
ENRICH_COST  = True    # set False to skip Tier-1 entirely (reverts to pure Tier-0)
AMFI_NAVALL  = "https://www.amfiindia.com/spages/NAVAll.txt"          # free: code <-> ISIN
KUVERA_ONE   = "https://api.kuvera.in/mf/api/v5/fund_schemes/%s.json" # free, no auth: by ISIN
KUVERA_MIRROR= "https://mf.captnemo.in/kuvera/%s"                     # free mirror fallback
COST_WORKERS = 8       # parallel cost lookups
CAP_CATS     = ("Small Cap", "Mid Cap")   # categories where large AUM is a capacity drag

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

# ------------------------------------------------------------------
# BENCHMARK PROXIES for ALPHA (benchmark-relative excess return).
# SEBI (circular 04-Jan-2018, eff 01-Feb-2018) mandates performance be measured
# vs the TOTAL RETURN variant (TRI) of each category's Tier-1 index. Pure TRI
# series aren't free in bulk, but a low-cost INDEX FUND's direct-plan NAV tracks
# its TRI benchmark minus only its ~0.2-0.3% fee + tracking error -> we use that
# as the proxy (same free AMFI/mfapi feed). Both fund & proxy NAV are NET of fees,
# so the excess is the alpha the investor actually keeps. Measured alpha is thus
# CONSERVATIVE (slightly understated by the proxy's own fee). Discovered at runtime.
# ------------------------------------------------------------------
BENCHMARK_PROXIES = {
  "Smallcap250": (["nifty","250","small"], ["fof","fund of fund","etf","momentum","value","quality","alpha","low","equal","esg","100"]),
  "Midcap150":   (["nifty","150","mid"],   ["fof","fund of fund","etf","momentum","value","quality","alpha","low","equal","esg","250","small","large"]),
  "Nifty100":    (["nifty","100"],         ["next","fof","fund of fund","etf","momentum","value","quality","alpha","low","equal","esg","200","midcap","smallcap","bank"]),
  "Nifty500":    (["nifty","500"],         ["momentum","value","quality","alpha","low","equal","fof","fund of fund","etf","multicap","multi cap","next","esg"]),
}
# which benchmark proxy each equity category is measured against (Tier-1, approx where noted)
BENCH_FOR_CAT = {
  "Small Cap":"Smallcap250", "Mid Cap":"Midcap150", "Large Cap":"Nifty100",
  "Large & Mid Cap":"Nifty500",   # true Tier-1 is NIFTY LargeMidcap 250; Nifty 500 used as practical proxy
  "Flexi Cap":"Nifty500", "Focused":"Nifty500", "Contra":"Nifty500", "Value":"Nifty500", "ELSS":"Nifty500",
  "Multi Cap":"Nifty500",         # true Tier-1 is Nifty500 Multicap 50:25:25; Nifty 500 used as practical proxy
}
ALPHA_WY = 3   # rolling window (years) for excess; index-fund proxies mostly start ~2019 so 3y keeps enough windows
_BENCH = {}      # {key: benchmark proxy NAV series}
_BENCHNAME = {}  # {key: benchmark proxy fund name}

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
    # Returns the FULL sorted NAV history (so we can read true inception and give the backtest
    # maximum history). Callers trim with _trim() for the metric window.
    j = get_json(MFAPI_ONE % code)
    out=[]
    for row in j.get("data", []):
        try:
            out.append((dt.datetime.strptime(row["date"],"%d-%m-%Y").date(), float(row["nav"])))
        except Exception: pass
    out.sort(key=lambda x:x[0])
    return out

def _trim(series):                            # keep the recent window for metric compute
    if not series: return series
    cutoff=series[-1][0]-dt.timedelta(days=TRIM_DAYS)
    t=[x for x in series if x[0]>=cutoff]
    return t if len(t)>=250 else series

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
      "roll5_n":len(r5),
      "roll5_from":(series[0][0].isoformat() if series else None),   # windows reach back to here
      "roll5_to":(series[-1][0].isoformat() if series else None),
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

# ---------- Tier-1: cost (expense ratio) + capacity (AUM) ----------
def amfi_isin_map():
    """Build {AMFI scheme code -> growth ISIN} from AMFI's free NAVAll.txt.
    Format per line: Code;ISIN-Growth/Payout;ISIN-Reinvest;Name;NAV;Date (semicolon)."""
    try:
        req=Request(AMFI_NAVALL, headers={"User-Agent":"rankings.py/7"})
        with urlopen(req, timeout=30) as r:
            txt=r.read().decode("utf-8","ignore")
    except Exception as e:
        print("AMFI NAVAll fetch failed -> cost/AUM skipped:",str(e)[:80],file=sys.stderr)
        return {}
    out={}
    for line in txt.splitlines():
        parts=line.split(";")
        if len(parts)<6: continue
        code=parts[0].strip()
        if not code.isdigit(): continue
        isin=(parts[1].strip() or parts[2].strip()).upper()
        if isin.startswith("INF"): out[code]=isin
    return out

def _num(x):
    try:
        if x is None: return None
        if isinstance(x,(int,float)): return float(x)
        s=str(x).replace(",","").replace("%","").strip()
        return float(s) if s not in ("","-","NA","N/A","null","None") else None
    except Exception:
        return None

def _extract_meta(obj):
    """Risk label (Kuvera's SEBI riskometer, e.g. 'Moderate Risk'), manager & start date, when present.
    These are informational only; absent -> None (never fabricated). 'star rating' is proprietary and
    not in any free feed, so it is deliberately NOT sourced here."""
    if isinstance(obj,list): obj=(obj[0] if obj else {})
    if not isinstance(obj,dict): return {}
    def pick(keys):
        for k in keys:
            v=obj.get(k)
            if v not in (None,"","NA","N/A"): return v
        return None
    return {"risk_label":pick(["crisil_rating","riskometer","risk_rating","risk"]),
            "manager":pick(["fund_manager","manager","fund_managers"]),
            "kuvera_start":pick(["start_date","inception_date","launch_date"])}

def _extract_cost(obj):
    """Pull (expense_ratio %, aum crore) from a Kuvera-style record. Tolerant of key
    names + validated ranges, so a changed/odd field yields None (never a fake number)."""
    if isinstance(obj,list): obj=(obj[0] if obj else {})
    if not isinstance(obj,dict): return None,None
    er=None
    for k in ("expense_ratio","expenseRatio","ter","expense","total_expense_ratio"):
        if k in obj:
            v=_num(obj[k])
            if v is not None: er=v; break
    aum=None; aum_in_cr=False
    for k in ("aum_in_crores","aum_cr","aum","AUM","fund_aum","total_aum","fundAum"):
        if k in obj:
            v=_num(obj[k])
            if v is not None:
                aum=v; aum_in_cr=k in ("aum_in_crores","aum_cr"); break
    if er is not None and not (0.0 < er < 4.0): er=None       # TER sanity: 0-4%
    # Kuvera reports AUM in units of Rs 10 lakh (= 0.1 crore), so divide by 10 for Rs crore.
    # Verified: SBI Contra returns 444431 -> 44,443 cr (matches Value Research / mstock / tickertape).
    # A field already named "*_in_crores" is left as-is. The weekly log prints a sample so a
    # future unit change is caught by eye rather than silently mis-scaling.
    if aum is not None:
        if not aum_in_cr: aum = aum/10.0
        if not (0 < aum < 200000): aum=None    # no single Indian scheme exceeds ~Rs 1.2 lakh cr
    return er, aum

def fetch_cost(isin):
    for url in (KUVERA_ONE % isin, KUVERA_MIRROR % isin):
        try:
            j=get_json(url, timeout=12, tries=1)
            er,aum=_extract_cost(j); meta=_extract_meta(j)
            if er is not None or aum is not None or meta.get("risk_label"): return er,aum,meta
        except Exception:
            continue
    return None,None,{}

def enrich_cost(results, isin_map):
    """Attach expense_ratio + aum to every scored fund (best-effort, parallel)."""
    recs=[r for cat in results for r in results[cat]]
    def work(r):
        isin=isin_map.get(str(r.get("code")))
        if not isin: return (r,None,None,{},None)
        er,aum,meta=fetch_cost(isin)
        return (r,er,aum,meta,isin)
    got=0
    with ThreadPoolExecutor(max_workers=COST_WORKERS) as ex:
        for r,er,aum,meta,isin in ex.map(work, recs):
            r["isin"]=isin; r["expense_ratio"]=er; r["aum"]=aum
            if meta.get("risk_label"): r["risk_label"]=meta["risk_label"]
            if meta.get("manager"):    r["manager"]=meta["manager"]
            if er is not None or aum is not None: got+=1
    print("cost/AUM enriched: %d/%d scored funds carry TER or AUM"%(got,len(recs)),file=sys.stderr)
    for s in [r for r in recs if r.get("expense_ratio") is not None][:3]:
        print("  sample -> %-40s TER=%s  AUM(cr)=%s"%(s["name"][:40],s.get("expense_ratio"),s.get("aum")),file=sys.stderr)
    return got

def _fmtcr(v):
    if v is None: return "—"
    try: return ("%.0f"%v) if v>=100 else ("%.1f"%v)
    except Exception: return str(v)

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
    # fraction of peers this value beats, +half credit for ties -> always in [0,1]
    worse=sum(1 for x in vals if (x<val if higher else x>val))
    ties=sum(1 for x in vals if x==val)
    return (worse+0.5*ties)/len(vals)
def rag(p): return "na" if p is None else ("green" if p>=0.66 else ("amber" if p>=0.33 else "red"))
WEIGHTS={"roll5_avg":.20,"roll5_min":.15,"roll5_pos_pct":.10,"sortino":.20,"max_drawdown":.15,"cagr_5y":.12,"volatility":.08}
def score(funds, regime_leader=None, cat=""):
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
    add_lens(funds, regime_leader, cat)
    return funds

def _median(a):
    v=sorted(x for x in a if x is not None); n=len(v)
    if n==0: return None
    return v[n//2] if n%2 else (v[n//2-1]+v[n//2])/2.0

def add_lens(funds, regime_leader, cat=""):
    """Tier-0 lens (+ Tier-1 cost/capacity): additive flags + reasons. No new score."""
    def tcol(k): return [((f["metrics"].get("trailing") or {}).get(k)) for f in funds]
    tr1=tcol("1y"); tr3=tcol("3y"); tr5=tcol("5y")
    med1=_median(tr1); med3=_median(tr3); med5=_median(tr5)
    terv=[f.get("expense_ratio") for f in funds]; hasTER=any(x is not None for x in terv)
    aumv=[f.get("aum") for f in funds];           hasAUM=any(x is not None for x in aumv)
    below=lambda v,med:(v is not None and med is not None and v<med)
    for f in funds:
        p=f.get("pctl",{}); m=f["metrics"]; tr=(m.get("trailing") or {})
        lt=p.get("roll5_avg",0.5)                                   # long-term strength pctl
        rc=pct_rank(tr.get("1y"), tr1, higher=True)                 # recent (1y) pctl
        cons=p.get("roll5_pos_pct",0.5); downs=p.get("sortino",0.5)
        er=f.get("expense_ratio"); cost_pctl=None
        if hasTER and er is not None: cost_pctl=round(pct_rank(er, terv, higher=False),2)
        reasons=[]; flags=[]
        # --- mean reversion / bounce-back (cost-gated: cheap lag > expensive lag) ---
        mean_rev = lt>=0.66 and rc<=0.50
        if mean_rev:
            flags.append("bounceback")
            reasons.append("Strong long-term record (top third on rolling-5y) but soft last 12m — mean-reversion / bounce-back candidate.")
            if cost_pctl is not None and cost_pctl>=0.50:
                reasons.append("...and it is cheap (TER %.2f%%), so the recent lag is more likely a temporary dip than a permanent fee drag — a higher-quality bounce-back."%er)
            elif cost_pctl is not None and cost_pctl<=0.33:
                reasons.append("...but it is expensive (TER %.2f%%); some of the lag may be the fee, not a temporary dip, so treat the bounce-back as weaker (gross skill persists, net returns are eroded by cost)."%er)
        # --- persistent laggard: weak across EVERY horizon, not one bad year ---
        hw=sum(1 for v,md in ((tr.get("1y"),med1),(tr.get("3y"),med3),(tr.get("5y"),med5)) if below(v,md))
        has4y=(m.get("history_days",0)>=1460)
        laggard = has4y and hw>=3 and p.get("roll5_avg",1)<=0.25
        if laggard:
            flags.append("laggard")
            reasons.append("Below the category median at 1y, 3y AND 5y, and bottom quartile on rolling-5y consistency — a persistent laggard (weak at every horizon over 4y+, not one bad year). Candidate to weed, not to hold for a turnaround.")
        if cons>=0.66:
            reasons.append("Positive in %d%% of rolling-5y windows — top-third consistency."%round((m.get("roll5_pos_pct") or 0)*100))
        if downs>=0.66:
            reasons.append("Top-third downside protection (Sortino) — losses cushioned better than peers.")
        # --- factor tilt / regime ---
        rides=False; fac=f.get("factor")
        if fac and fac.get("dominant") not in (None,"Blend"):
            d=fac["dominant"]
            reasons.append("Returns-based tilt: %s (β=%.2f vs market excess) — behaves like a %s fund."%(d,fac["betas"].get(d,0.0),d.lower()))
            if regime_leader and d==regime_leader:
                rides=True; flags.append("regime")
                reasons.append("Its %s tilt matches the current factor leader — riding the prevailing regime (regimes rotate; not a permanent edge)."%d)
        # --- Tier-1: cost + capacity flags ---
        if cost_pctl is not None:
            if cost_pctl>=0.66:
                flags.append("lowcost"); reasons.append("Low cost — expense ratio %.2f%% is among the cheapest third of its category; cost is one of the few reliable predictors of future net return."%er)
            elif cost_pctl<=0.33:
                flags.append("highcost"); reasons.append("High cost — expense ratio %.2f%% is among the priciest third; the fee is a direct, compounding drag on net return."%er)
        aum_pctl=None; cap_watch=False; au=f.get("aum")
        if hasAUM and au is not None and cat in CAP_CATS:
            aum_pctl=round(pct_rank(au, aumv, higher=True),2)
            if aum_pctl>=0.80:
                cap_watch=True; flags.append("capacity"); reasons.append("Large for its category — AUM ₹%s cr is in the top fifth of %s funds; very large small/mid-cap funds can struggle to deploy into smaller stocks (capacity drag). Cross-check its subscription status too: AMCs often cap or close a fund once capacity bites."%(_fmtcr(au),cat))
        if cost_pctl is not None: f["cost_pctl"]=cost_pctl
        if aum_pctl is not None:  f["aum_pctl"]=aum_pctl
        f["lens"]={"flags":flags,"reasons":reasons,
                   "longterm_pctl":round(lt,2),"recent_pctl":round(rc,2),
                   "mean_reversion":mean_rev,"persistent_laggard":laggard,"rides_regime":rides,
                   "capacity_watch":cap_watch,"horizons_weak":hw}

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
        full=fetch_nav(code)
        if len(full)<250: return (cat,None,name,"short")
        if (dt.date.today()-full[-1][0]).days > STALE_DAYS:
            return (cat,None,name,"stale NAV (merged/renamed/dead scheme)")
        inception=full[0][0]; asof=full[-1][0]
        s=_trim(full)
        m=metrics(s); ok,why=data_ok(cat,m)
        rec={"code":code,"name":name,"metrics":m,"status":status_for(name),"spark":spark_series(s),
             "inception":inception.isoformat(),"nav_asof":asof.isoformat(),
             "age_years":round((asof-inception).days/365.25,1)}
        rec["factor"]=fund_tilt(s) if is_factor_cat(cat) else None
        # benchmark-relative alpha (rolling excess vs Tier-1 index-fund proxy); try 3y then 1y window
        bkey=BENCH_FOR_CAT.get(cat)
        al=None
        if bkey and bkey in _BENCH:
            for wy in (ALPHA_WY,1):
                al=rolling_excess(s,_BENCH[bkey],wy=wy)
                if al: break
            if al: al["bench"]=_BENCHNAME.get(bkey,bkey)
        rec["alpha"]=al
        return (cat,(rec if ok else None),name,("" if ok else why))
    except Exception as e:
        return (cat,None,name,str(e)[:60])

# ---------- factor proxy loading ----------
def _best_proxy(cands):
    best=None
    for code,name in cands:
        try:
            s=_trim(fetch_nav(code))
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

# ---------- benchmark-relative ALPHA (rolling excess) ----------
def rolling_excess(fund, bench, wy=ALPHA_WY, step=30):
    """Avg rolling wy-year excess return (fund minus benchmark proxy) over their COMMON window.
    Both NAV are net of fees -> investor-experienced alpha (conservative: proxy carries its own ~0.25% fee)."""
    if not fund or not bench: return None
    w=dt.timedelta(days=int(365.25*wy))
    ed=min(fund[-1][0], bench[-1][0])
    cs=max(fund[0][0], bench[0][0])          # common start of overlap
    start=cs+w
    if start>ed: return None                 # not enough overlap for one full window
    diffs=[]; cur=start
    while cur<=ed:
        fv0=nav_before(fund,cur-w); fv1=nav_before(fund,cur)
        bv0=nav_before(bench,cur-w); bv1=nav_before(bench,cur)
        if fv0 and fv1 and bv0 and bv1 and fv0>0 and bv0>0:
            diffs.append(((fv1/fv0)**(1/wy)-1)-((bv1/bv0)**(1/wy)-1))
        cur+=dt.timedelta(days=step)
    if not diffs: return None
    # secondary: raw excess CAGR since common start
    raw=None; yrs=max(0.5,(ed-cs).days/365.25)
    f1=nav_before(fund,ed); f0=nav_before(fund,cs); b1=nav_before(bench,ed); b0=nav_before(bench,cs)
    if f0 and f0>0 and b0 and b0>0:
        raw=((f1/f0)**(1/yrs)-1)-((b1/b0)**(1/yrs)-1)
    return {"roll_excess_avg":_r(sum(diffs)/len(diffs)),
            "roll_excess_pos_pct":_r(sum(1 for d in diffs if d>0)/len(diffs)),
            "n":len(diffs), "wy":wy,
            "from":start.isoformat(), "to":ed.isoformat(),
            "raw_excess_cagr":_r(raw), "common_years":round(yrs,1)}

def load_benchmark_proxies(allschemes):
    bs={}; bn={}
    for key,(inc,exc) in BENCHMARK_PROXIES.items():
        b=_best_proxy(_discover_matches(allschemes,inc,exc))
        if b: bs[key]=b[1]; bn[key]=b[2]
    return bs, bn

def build():
    global _FEX,_MKT,_BENCH,_BENCHNAME
    t0=time.time()
    buckets, total, allschemes = discover()

    # ---- benchmark proxies for alpha (rolling excess vs Tier-1 index-fund NAV) ----
    _BENCH,_BENCHNAME = load_benchmark_proxies(allschemes)
    if _BENCH:
        print("benchmark proxies: %s"%(", ".join("%s<%s>"%(k,_BENCHNAME[k]) for k in _BENCH)),file=sys.stderr)
    else:
        print("WARN: no benchmark proxy found -> alpha skipped",file=sys.stderr)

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

    # ---- Tier-1: enrich with expense ratio + AUM (free; graceful if unavailable) ----
    cost_got=0
    if ENRICH_COST:
        isin_map=amfi_isin_map()
        print("AMFI ISIN map: %d codes"%len(isin_map),file=sys.stderr)
        if isin_map: cost_got=enrich_cost(results, isin_map)

    out={"generated":dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC"),
         "universe_entries_scanned":total,
         "status_checked":STATUS_CHECKED,
         "source":"mfapi.in / AMFI open NAV data + Kuvera (free) for expense ratio & AUM; whole-universe auto-discovery; metrics by rankings.py v12 (categories + sparkline + percentiles + trailing + Sharpe + Tier-0 next-alpha lens: factor tilt/regime, mean-reversion, laggard-weeder + Tier-1 cost rank & capacity watch + benchmark-relative ALPHA: rolling excess vs SEBI Tier-1 index-fund proxy)",
         "cost_enriched":cost_got,
         "stale_after_days":90,
         "factor_regime":{
            "as_of":dt.date.today().isoformat(),
            "leader":regime_leader,
            "ranked":regime_rows,
            "proxies":fac_names,
            "market_proxy":mkt_name,
            "method":"Returns-based (NAV-only) style inference: each fund's monthly excess-over-market return regressed on each Nifty factor-index proxy's excess. Behaviour, not holdings. Leadership rotates by regime."
         },
         "benchmarks":{
            "proxies":_BENCHNAME,
            "cat_map":BENCH_FOR_CAT,
            "window_years":ALPHA_WY,
            "metric":"alpha = avg rolling %dy excess return (fund minus Tier-1 benchmark proxy)"%ALPHA_WY,
            "method":"SEBI (04-Jan-2018, eff 01-Feb-2018) mandates benchmarking to the Total Return (TRI) variant of each category's Tier-1 index. Pure TRI isn't free in bulk, so each benchmark is proxied by a low-cost index fund's direct-plan NAV from the same free AMFI/mfapi feed. Fund & proxy are both NET of fees -> this is investor-experienced excess.",
            "caveat":"CONSERVATIVE: the proxy trails the pure TRI by the index fund's own ~0.2-0.3% fee + tracking error, so real alpha is slightly higher. Index funds for Smallcap250/Midcap150/Nifty500 mostly start ~2019, so the excess window is limited. Large & Mid and Multi Cap use Nifty 500 as a practical proxy for their exact Tier-1 index."
         },
         "categories":{},"meta":{}}
    for cat in buckets:
        sc=score(results[cat], regime_leader, cat)
        out["categories"][cat]=sc
        out["meta"][cat]={"discovered":discovered[cat],"scored":len(sc),
                          "flagged":len(flagged[cat]),"flagged_detail":flagged[cat][:8]}
        print("%-16s discovered=%d scored=%d flagged=%d"%(cat,discovered[cat],len(sc),len(flagged[cat])),file=sys.stderr)
    with open("rankings.json","w") as f: json.dump(out,f,indent=1,default=str)
    print("done in %.1fs; scanned %d entries; regime leader=%s"%(time.time()-t0,total,regime_leader))

# ================= POINT-IN-TIME BACKTEST =================
# "Does the lens actually predict forward returns, out of sample?"
# At each past date T we rank a category's funds using ONLY NAV <= T (no look-ahead),
# then measure each fund's forward BT_FWD_YEARS return from NAV AFTER T. We report the
# forward return of the top-quartile / bounce-back / laggard buckets vs the cohort median.
# HONEST LIMIT: mfapi lists only SURVIVING schemes, so dead/merged funds are missing ->
# every bucket is biased upward. Read the SPREAD between buckets, not the absolute level.
BT_CATS       = ["Large Cap","Large & Mid Cap","Flexi Cap","Multi Cap","Mid Cap",
                 "Small Cap","Focused","Value","ELSS"]
BT_FWD_YEARS  = 3        # forward holding window each signal is scored on
BT_STEP_DAYS  = 182      # re-evaluate every ~6 months
BT_MIN_HIST   = 2000     # a fund needs ~5.5y history AS OF date T to enter the cohort
BT_MIN_COHORT = 8        # need >= this many funds in a category at T to rank
BT_CAP        = 80       # cap funds fetched per category

def _asof(series, T):           return [p for p in series if p[0] <= T]
def _fwd_ret(series, T, yrs):
    v0=nav_before(series, T); v1=nav_before(series, T+dt.timedelta(days=int(365.25*yrs)))
    return None if (not v0 or not v1 or v0<=0) else (v1/v0)**(1.0/yrs)-1.0
def _asof_metrics(sa):
    r5=rolling(sa,5)
    return {"roll5_avg":(sum(r5)/len(r5) if r5 else None),
            "roll5_min":(min(r5) if r5 else None),
            "roll5_pos_pct":(sum(1 for r in r5 if r>0)/len(r5) if r5 else None),
            "sortino":sortino(sa),"max_drawdown":maxdd(sa),"volatility":vol(sa),
            "cagr_5y":cagr(sa,5),"cagr_1y":cagr(sa,1)}

def backtest():
    import collections, statistics
    t0=time.time(); buckets,total,allschemes=discover()
    tasks=[]
    for cat in BT_CATS:
        seen=set(); n=0
        for code,name in buckets.get(cat,[]):
            if code in seen: continue
            seen.add(code); tasks.append((cat,code,name)); n+=1
            if n>=BT_CAP: break
    print("backtest: fetching %d funds over %d categories..."%(len(tasks),len(BT_CATS)),file=sys.stderr)
    data={c:[] for c in BT_CATS}
    def fetch(it):
        cat,code,name=it
        try: return (cat,code,name,fetch_nav(code))
        except Exception: return (cat,code,name,None)
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        for cat,code,name,s in ex.map(fetch, tasks):
            if s and len(s)>=500: data[cat].append((code,name,s))

    today=dt.date.today(); last_eval=today-dt.timedelta(days=int(365.25*BT_FWD_YEARS))
    stop=today-dt.timedelta(days=int(365.25*(BT_FWD_YEARS+8)))
    rel=collections.defaultdict(list); absr=collections.defaultdict(list)
    hit=collections.defaultdict(lambda:[0,0]); n_evals=0
    cat_tq=collections.defaultdict(list)   # per-category top-quartile excess (for confidence badges)
    for cat in BT_CATS:
        funds=data.get(cat,[])
        if len(funds)<BT_MIN_COHORT: continue
        T=last_eval
        while T>=stop:
            cohort=[]
            for code,name,s in funds:
                sa=_asof(s,T)
                if len(sa)<250 or sa[-1][0] < T-dt.timedelta(days=45): continue
                if (sa[-1][0]-sa[0][0]).days < BT_MIN_HIST: continue
                fwd=_fwd_ret(s,T,BT_FWD_YEARS)
                if fwd is None: continue
                cohort.append((code,name,sa,fwd))
            if len(cohort)>=BT_MIN_COHORT:
                n_evals+=1
                ms=[_asof_metrics(c[2]) for c in cohort]
                def colm(k): return [mm.get(k) for mm in ms]
                scores=[]
                for mm in ms:
                    comp=w=0.0
                    for k,wt in WEIGHTS.items():
                        comp+=wt*pct_rank(mm.get(k), colm(k), higher=(k!="volatility")); w+=wt
                    scores.append(comp/w if w else 0.0)
                order=sorted(range(len(cohort)), key=lambda i:scores[i], reverse=True)
                qn=max(1,len(cohort)//4); q1=set(order[:qn]); q4=set(order[-qn:])
                fwds=[c[3] for c in cohort]; med_fwd=statistics.median(fwds)
                ra=colm("roll5_avg"); r1=colm("cagr_1y")
                for i,c in enumerate(cohort):
                    exc=c[3]-med_fwd
                    def rec(b):
                        rel[b].append(exc); absr[b].append(c[3]); hit[b][1]+=1; hit[b][0]+=(1 if exc>0 else 0)
                    rec("All funds")
                    if i in q1: rec("Top quartile (lens score)"); cat_tq[cat].append(exc)
                    if i in q4: rec("Bottom quartile (lens score)")
                    lt=pct_rank(ms[i].get("roll5_avg"), ra, higher=True)
                    recent=pct_rank(ms[i].get("cagr_1y"), r1, higher=True)
                    if lt>=0.66 and recent<=0.50: rec("Bounce-back fitters")
                    if lt<=0.25: rec("Persistent laggards (as-of proxy)")
            T-=dt.timedelta(days=BT_STEP_DAYS)

    def summ(b):
        xs=rel[b]
        if not xs: return None
        bt,tt=hit[b]
        return {"n":len(xs),"mean_excess_vs_cohort_pct":round(100*sum(xs)/len(xs),2),
                "median_excess_pct":round(100*statistics.median(xs),2),
                "mean_abs_fwd_pct":round(100*sum(absr[b])/len(absr[b]),2),
                "pct_beating_cohort_median":round(100*bt/tt,1) if tt else None}
    order_b=["Top quartile (lens score)","Bounce-back fitters","All funds",
             "Bottom quartile (lens score)","Persistent laggards (as-of proxy)"]
    # per-category confidence: how much the lens's top-quartile beat the cohort in THAT category
    by_cat={}
    for cat in BT_CATS:
        xs=cat_tq.get(cat,[])
        if len(xs)<10:
            by_cat[cat]={"verdict":"untested","edge_pct":None,"n":len(xs)}
        else:
            e=round(100*sum(xs)/len(xs),2)
            v=("strong" if e>1.0 else ("moderate" if e>0.3 else "weak"))
            by_cat[cat]={"verdict":v,"edge_pct":e,"n":len(xs)}
    out={"generated":dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC"),
         "params":{"fwd_years":BT_FWD_YEARS,"step_days":BT_STEP_DAYS,"min_history_days":BT_MIN_HIST,
                   "categories":BT_CATS,"eval_points":n_evals},
         "method":("Point-in-time: at each date T, rank each category's funds using ONLY NAV<=T, "
                   "then measure the forward %d-year return (NAV>T). Excess = a fund's forward return "
                   "minus its cohort's median that same period, which strips out market timing and "
                   "isolates selection.")%BT_FWD_YEARS,
         "survivorship_caveat":("mfapi lists only surviving schemes, so dead/merged funds are absent. "
                   "This biases EVERY bucket upward; read the SPREAD between buckets, not absolute levels."),
         "results":{b:summ(b) for b in order_b if summ(b)},
         "by_category":by_cat}
    with open("backtest.json","w") as f: json.dump(out,f,indent=1,default=str)
    print("\n=== NEXT-ALPHA BACKTEST  (fwd=%dy, %d eval points) ==="%(BT_FWD_YEARS,n_evals))
    print("%-34s %6s %15s %11s %14s"%("bucket","n","excess vs coh%","abs fwd%","%beat median"))
    for b in order_b:
        s=summ(b)
        if s: print("%-34s %6d %15.2f %11.2f %13.1f%%"%(b,s["n"],s["mean_excess_vs_cohort_pct"],s["mean_abs_fwd_pct"],s["pct_beating_cohort_median"]))
    print("\nPer-category confidence (top-quartile edge vs cohort):")
    for cat in BT_CATS:
        bc=by_cat.get(cat,{}); print("  %-18s %-9s %s"%(cat,bc.get("verdict","?"),(("%+.2f%%"%bc["edge_pct"]) if bc.get("edge_pct") is not None else "(too few points)")))
    print("\nRead the SPREAD: Top-quartile & Bounce-back should sit ABOVE 'All funds';")
    print("Bottom-quartile & Laggards BELOW it. Survivorship lifts every row equally.")
    print("Wrote backtest.json in %.1fs."%(time.time()-t0)); return out

if __name__=="__main__":
    if len(sys.argv)>1 and sys.argv[1]=="backtest": backtest()
    else: build()
