"""
YieldWise synthetic data generator.

Creates a realistic Karnataka farming dataset for the big data pipeline:

  districts.csv, crops.csv, products.csv           small master tables
  farmers.csv                                       50,000 farmers
  weather.csv                                       daily rain/temperature/soil moisture per district
  mandi_prices/part-*.csv                           daily APMC prices per district and crop (~0.8M rows)
  advisory_requests/part-*.csv                      crop-advisor requests (~2M rows)  <- main fact table
  harvests/part-*.csv                               harvest outcomes reported back (~0.4M rows)
  orders/part-*.csv                                 advisory product orders (~60k rows)
  _manifest.json                                    row counts + every dirty row injected
  _truth/farmer_personas.csv                        hidden personas (only used to check K-Means)

Patterns built in on purpose (Spark should find them again):
  * ~3x growth in requests, request peaks 1 month before each sowing season
  * farmers use the app at 6-8 am and 7-9 pm; kiosks only in office hours
  * 2025 monsoon drought in North Karnataka (rain 62% of normal) -> rainfed yields fall
  * growing the recommended crop gives +10% yield
  * onion price spike Sep-Dec 2025 (2.4x), tomato spike every Jun-Jul (1.9x)
  * organic products gain share over time
  * ~0.4% dirty advisory rows and ~0.4% dirty harvest rows

Standard library only.  Usage:
  python data_generator.py                       # 2M requests, 50k farmers, seed 42
  python data_generator.py --rows 200000 --farmers 5000   # quick test
"""
import argparse
import bisect
import csv
import json
import math
import os
import random
import time
import zlib
from datetime import date, datetime, timedelta
from multiprocessing import Pool

from domain import (CHANNELS, CROP, CROP_FAILURE_RATE, CROP_NAMES, CROP_TREND, MARKET_SHARE,
                    PERSONA_LIFETIME_DAYS, DISTRICT, DISTRICT_ALIASES, DISTRICT_NAMES,
                    DISTRICTS, END_DATE, FOLLOW_ADVICE_UPLIFT, IRRIGATION_TYPES, LANGUAGES,
                    MONTHS, PERSONAS, PRICE_INFLATION_PER_YEAR, PRICE_SPIKES, PRODUCTS,
                    RAIN_FACTOR, START_DATE, crops_for, season_of)

N_DAYS = (END_DATE - START_DATE).days + 1
DAYS = [START_DATE + timedelta(days=i) for i in range(N_DAYS)]
PARTS = 8

# dirty-row rates (share of advisory rows)
DIRTY_REQ = {
    "duplicate": 0.0011, "missing_farmer": 0.0006, "missing_area": 0.00055,
    "negative_area": 0.00055, "area_over_100ha": 0.0005, "broken_timestamp": 0.00055,
    "district_alias_or_casing": 0.0006, "crop_casing": 0.0006,
}
DIRTY_HARV = {"duplicate": 0.001, "yield_outlier": 0.002, "missing_price": 0.0012}


def wchoice(rng, items, weights):
    return rng.choices(items, weights=weights, k=1)[0]


# ---------------------------------------------------------------------------
# Prices: one deterministic index per crop and day, shared by mandi + harvests
# ---------------------------------------------------------------------------
def build_price_index():
    idx = {}
    for name, c in CROP.items():
        main_sow = c["sow"][0]
        harvest_month = (main_sow - 1 + round(c["days"] / 30)) % 12 + 1
        lean_month = (harvest_month + 5) % 12 + 1
        series = []
        for d in DAYS:
            t_years = (d - START_DATE).days / 365.25
            infl = (1 + PRICE_INFLATION_PER_YEAR + CROP_TREND.get(name, 0.0)) ** t_years
            amp = 0.06 if c["group"] in ("plantation",) else 0.12
            seas = 1 + amp * math.cos(2 * math.pi * (d.month - lean_month) / 12)
            spike = 1.0
            for crop, s, p, e, mult in PRICE_SPIKES:
                if crop == name and s <= d <= e:
                    if d <= p:
                        f = (d - s).days / max(1, (p - s).days)
                    else:
                        f = 1 - (d - p).days / max(1, (e - p).days)
                    spike = max(spike, 1 + (mult - 1) * f)
            series.append(c["price"] * infl * seas * spike)
        idx[name] = series
    return idx


def district_basis(district, crop):
    r = random.Random(zlib.crc32(f"{district}|{crop}".encode()))
    return r.uniform(0.95, 1.05)


# ---------------------------------------------------------------------------
# Weather (daily) and monsoon rain ratio per district-year
# ---------------------------------------------------------------------------
MONSOON_SHARE = {6: 0.22, 7: 0.31, 8: 0.27, 9: 0.20}
TMAX = {"North": [31, 34, 37, 39, 39, 33, 30, 29, 30, 31, 30, 30],
        "Central": [30, 33, 35, 36, 35, 30, 28, 28, 29, 29, 28, 28],
        "South": [28, 31, 33, 34, 33, 29, 28, 28, 28, 28, 27, 27],
        "Malnad": [29, 31, 33, 33, 31, 26, 24, 24, 26, 28, 28, 28],
        "Coastal": [32, 32, 33, 33, 33, 29, 28, 28, 29, 31, 33, 33]}


def generate_weather(out, seed):
    rng = random.Random(seed + 777)
    rain_ratio = {}
    rows = 0
    with open(os.path.join(out, "weather.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["date", "district", "rainfall_mm", "tmax_c", "tmin_c", "soil_moisture_pct"])
        for name in DISTRICT_NAMES:
            info = DISTRICT[name]
            region, normal = info["region"], info["normal_rain"]
            moisture = 18.0
            monsoon_sum = {}
            month_factor = {}
            for d in DAYS:
                m = d.month
                if m in MONSOON_SHARE:
                    if (d.year, m) not in month_factor:
                        month_factor[(d.year, m)] = RAIN_FACTOR[d.year][region] * rng.uniform(0.93, 1.07)
                    month_total = normal * MONSOON_SHARE[m] * month_factor[(d.year, m)]
                elif m in (10, 11):
                    month_total = normal * (0.22 if region == "South" else 0.10) + 40
                elif m in (4, 5):
                    month_total = normal * 0.05 + 35
                else:
                    month_total = 6
                days_in_month = 30
                p_rain = min(0.9, 0.15 + month_total / 400)
                rain = 0.0
                if rng.random() < p_rain:
                    rain = rng.expovariate(1.0) * month_total / (days_in_month * p_rain)
                rain = round(rain, 1)
                if m in MONSOON_SHARE:
                    monsoon_sum[(d.year,)] = monsoon_sum.get((d.year,), 0) + rain
                tmax = TMAX[region][m - 1] + rng.gauss(0, 1.3) - min(4, rain / 15)
                tmin = tmax - rng.uniform(8, 13)
                moisture = max(5.0, min(48.0, moisture * 0.94 + rain * 0.55 + 0.4))
                w.writerow([d.isoformat(), name, rain, round(tmax, 1), round(tmin, 1),
                            round(moisture + rng.gauss(0, 0.8), 1)])
                rows += 1
            for y in (2024, 2025, 2026):
                rain_ratio[(name, y)] = monsoon_sum.get((y,), 0) / normal
    return rows, rain_ratio


def generate_mandi(args):
    out, seed, price_index, part, n_parts = args
    rng = random.Random(seed + 991 + part)
    rows = 0
    my_districts = DISTRICT_NAMES[part::n_parts]
    path = os.path.join(out, "mandi_prices", f"part-{part:05d}.csv")
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["date", "district", "market", "crop", "min_price", "max_price",
                     "modal_price", "arrivals_tonnes"])
        for dist in my_districts:
            region = DISTRICT[dist]["region"]
            for crop in CROP_NAMES:
                if not crops_for_any_month(dist, crop):
                    continue
                basis = district_basis(dist, crop)
                walk = 0.0
                base_arr = rng.uniform(20, 300) * (3 if CROP[crop]["group"] == "horti" else 1)
                series = price_index[crop]
                for i, d in enumerate(DAYS):
                    if d.weekday() == 6:          # APMC markets closed on Sunday
                        continue
                    walk = walk * 0.9 + rng.gauss(0, 0.02)
                    modal = series[i] * basis * (1 + walk)
                    lo = modal * rng.uniform(0.82, 0.93)
                    hi = modal * rng.uniform(1.06, 1.18)
                    # arrivals high when price low (harvest glut)
                    arr = base_arr * (series[0] / series[i]) ** 1.5 * rng.uniform(0.6, 1.4)
                    w.writerow([d.isoformat(), dist, f"{dist} APMC", crop,
                                round(lo), round(hi), round(modal), round(arr, 1)])
                    rows += 1
    return rows


def crops_for_any_month(dist, crop):
    return any(crop in crops_for(dist, m) for m in range(1, 13))


# ---------------------------------------------------------------------------
# Farmers
# ---------------------------------------------------------------------------
def generate_farmers(out, n, seed):
    rng = random.Random(seed)
    persona_names = list(PERSONAS)
    persona_w = [PERSONAS[p]["share"] for p in persona_names]
    dist_w = [DISTRICT[d]["weight"] for d in DISTRICT_NAMES]
    # sign-ups grow over time: density ~ 1 + 1.5 t
    signup_cum, acc = [], 0.0
    for i in range(N_DAYS):
        acc += 1 + 1.5 * i / N_DAYS
        signup_cum.append(acc)
    farmers = []
    for i in range(n):
        fid = f"F{i + 1:06d}"
        persona = wchoice(rng, persona_names, persona_w)
        p = PERSONAS[persona]
        dist = wchoice(rng, DISTRICT_NAMES, dist_w)
        region = DISTRICT[dist]["region"]
        if persona == "horticulture" and region == "North" and rng.random() < 0.4:
            dist = wchoice(rng, ["Kolar", "Chikkaballapura", "Bengaluru Rural", "Mysuru", "Hassan"],
                           [3, 3, 2, 2, 2])
        if persona == "commercial_cash" and region in ("Coastal",) and rng.random() < 0.7:
            dist = wchoice(rng, ["Raichur", "Ballari", "Haveri", "Dharwad"], [1, 1, 1, 1])
        day = bisect.bisect_left(signup_cum, rng.random() * acc)
        # the first 35% of farmers existed before launch -> sign up in first 60 days
        if i < int(n * 0.35):
            day = rng.randint(0, 59)
        land = max(0.2, min(20.0, p["land"] * math.exp(rng.gauss(0, 0.5))))
        irr_prob = min(0.98, p["irrigated"] * (0.6 + DISTRICT[dist]["irrigated"]))
        if rng.random() < irr_prob:
            if persona == "horticulture":
                irrigation = wchoice(rng, ["Drip", "Borewell"], [0.6, 0.4])
            elif DISTRICT[dist]["irrigated"] >= 0.45:
                irrigation = wchoice(rng, ["Canal", "Borewell"], [0.65, 0.35])
            else:
                irrigation = wchoice(rng, ["Borewell", "Canal", "Drip"], [0.7, 0.2, 0.1])
        else:
            irrigation = "Rainfed"
        farmers.append(dict(
            farmer_id=fid, district=dist, signup_date=DAYS[min(day, N_DAYS - 1)].isoformat(),
            land_ha=round(land, 2), irrigation=irrigation,
            language=wchoice(rng, [l for l, _ in LANGUAGES], [w for _, w in LANGUAGES]),
            gender=wchoice(rng, ["Male", "Female"], [0.78, 0.22]),
            age_group=wchoice(rng, ["18-30", "31-45", "46-60", "60+"], [0.18, 0.38, 0.32, 0.12]),
            persona=persona, activity=math.exp(rng.gauss(0, 0.55)), signup_idx=min(day, N_DAYS - 1),
        ))
        fm = farmers[-1]
        life = int(rng.expovariate(1 / PERSONA_LIFETIME_DAYS[persona])) + 45
        fm["end_idx"] = min(N_DAYS - 1, fm["signup_idx"] + life)
    os.makedirs(os.path.join(out, "_truth"), exist_ok=True)
    with open(os.path.join(out, "farmers.csv"), "w", newline="") as f:
        w = csv.writer(f)
        cols = ["farmer_id", "district", "signup_date", "land_ha", "irrigation", "language",
                "gender", "age_group"]
        w.writerow(cols)
        for fm in farmers:
            w.writerow([fm[c] for c in cols])
    with open(os.path.join(out, "_truth", "farmer_personas.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["farmer_id", "persona"])
        for fm in farmers:
            w.writerow([fm["farmer_id"], fm["persona"]])
    return farmers


# ---------------------------------------------------------------------------
# Request day weights per persona (requests come 0-2 months before sowing)
# ---------------------------------------------------------------------------
def persona_day_cumulative():
    out = {}
    for pname, p in PERSONAS.items():
        month_w = [0.15] * 13
        for crop, c in CROP.items():
            gw = p["groups"].get(c["group"], 0)
            if not gw:
                continue
            for s in c["sow"]:
                for lead, share in ((0, 0.45), (1, 0.42), (2, 0.13)):
                    m = (s - 1 - lead) % 12 + 1
                    month_w[m] += gw * share
        tot = sum(month_w[1:])
        month_w = [x / tot * 12 for x in month_w]
        cum, acc = [], 0.0
        for i, d in enumerate(DAYS):
            growth = 1 + 0.25 * i / N_DAYS
            wk = 1.12 if d.weekday() == 6 else 1.0
            acc += growth * month_w[d.month] * wk
            cum.append(acc)
        out[pname] = cum
    return out


def advisor_candidates():
    """Pre-computed base scores for (district, sow month, irrigated?)."""
    cache = {}
    for dist in DISTRICT_NAMES:
        soil = DISTRICT[dist]["soil"]
        for m in range(1, 13):
            cands = crops_for(dist, m) or crops_for(dist, m % 12 + 1)
            for irrigated in (True, False):
                lst = []
                for crop in cands:
                    c = CROP[crop]
                    suit = c["suit"][soil]
                    penalty = 1.0
                    if not irrigated:
                        penalty = {"High": 0.45, "Medium": 0.78, "Low": 1.0}[c["water"]]
                    exp_yield = c["yield_kg"] * suit * penalty
                    profit = exp_yield / 100 * c["price"] - c["cost"] * (0.85 if not irrigated else 1)
                    score = math.sqrt(max(2000.0, profit)) * suit ** 2 * MARKET_SHARE[crop] ** 0.6
                    lst.append((crop, score, exp_yield, profit))
                cache[(dist, m, irrigated)] = lst
    return cache


# ---------------------------------------------------------------------------
# Worker: requests + harvests + orders for one slice of farmers
# ---------------------------------------------------------------------------
def fmt_ts(d, hour, minute, second):
    return f"{d.isoformat()} {hour:02d}:{minute:02d}:{second:02d}"


def worker(args):
    (part, farmers, out, seed, scale, day_cum, cands, rain_ratio, price_index) = args
    rng = random.Random(seed * 1000 + part)
    dirty = {k: 0 for k in DIRTY_REQ}
    dirty_h = {k: 0 for k in DIRTY_HARV}
    n_req = n_harv = n_ord = 0
    order_p = 60000 / 2_000_000
    prod_ids = [p[0] for p in PRODUCTS]
    prod_price = {p[0]: p[4] for p in PRODUCTS}
    organic = {p[0] for p in PRODUCTS if p[5]}

    fr = open(os.path.join(out, "advisory_requests", f"part-{part:05d}.csv"), "w", newline="")
    fh = open(os.path.join(out, "harvests", f"part-{part:05d}.csv"), "w", newline="")
    fo = open(os.path.join(out, "orders", f"part-{part:05d}.csv"), "w", newline="")
    wr, wh, wo = csv.writer(fr), csv.writer(fh), csv.writer(fo)
    wr.writerow(["request_id", "farmer_id", "request_ts", "district", "sowing_month",
                 "field_area_ha", "recommended_crop", "alternative_1", "alternative_2",
                 "predicted_yield_kg_ha", "predicted_profit_ha", "channel", "language"])
    wh.writerow(["harvest_id", "request_id", "farmer_id", "district", "crop", "recommended_crop",
                 "followed_advice", "season", "sowing_date", "harvest_date", "area_ha", "irrigation",
                 "yield_kg_ha", "price_per_quintal", "revenue", "cost", "profit"])
    wo.writerow(["order_id", "farmer_id", "district", "product_id", "quantity", "unit_price",
                 "amount", "order_ts", "channel"])
    req_seq = part * 10_000_000
    harv_seq = part * 10_000_000
    ord_seq = part * 1_000_000
    chan_names = [c for c, _ in CHANNELS]
    chan_w = [w for _, w in CHANNELS]

    for fm in farmers:
        p = PERSONAS[fm["persona"]]
        cum = day_cum[fm["persona"]]
        s = fm["signup_idx"]
        lo = cum[s - 1] if s > 0 else 0.0
        hi = cum[fm["end_idx"]]
        frac = (hi - lo) / cum[-1]
        lam = p["requests"] * fm["activity"] * frac * scale
        # Poisson via normal approx for big lambda
        n = max(0, int(round(rng.gauss(lam, math.sqrt(lam))))) if lam > 30 else _poisson(rng, lam)
        irrigated = fm["irrigation"] != "Rainfed"
        reported = set()
        dist = fm["district"]
        soil = DISTRICT[dist]["soil"]
        for _ in range(n):
            di = bisect.bisect_left(cum, lo + rng.random() * (hi - lo))
            di = min(di, N_DAYS - 1)
            d = DAYS[di]
            channel = wchoice(rng, chan_names, chan_w)
            if channel == "Kiosk":
                hour = rng.randint(9, 16)
            else:
                r = rng.random()
                if r < 0.45:
                    hour = int(min(23, max(0, rng.gauss(7, 1.0))))
                elif r < 0.85:
                    hour = int(min(23, max(0, rng.gauss(20, 1.2))))
                else:
                    hour = rng.randint(9, 18)
            ts = fmt_ts(d, hour, rng.randint(0, 59), rng.randint(0, 59))
            sow = (d.month - 1 + wchoice(rng, (0, 1, 2), (0.4, 0.45, 0.15))) % 12 + 1
            area = round(max(0.1, fm["land_ha"] * rng.uniform(0.4, 1.0)), 1)
            # --- the advisor engine: score candidates with some noise
            scored = [(c, sc * math.exp(rng.gauss(0, 0.3)), y, pr)
                      for c, sc, y, pr in cands[(dist, sow, irrigated)]]
            scored.sort(key=lambda x: -x[1])
            top = scored[0]
            alt1 = scored[1][0] if len(scored) > 1 else ""
            alt2 = scored[2][0] if len(scored) > 2 else ""
            req_seq += 1
            rid = f"R{req_seq:09d}"
            row = [rid, fm["farmer_id"], ts, dist, sow, area, top[0], alt1, alt2,
                   round(top[2]), round(top[3]), channel, fm["language"]]

            # ---- dirty rows
            r = rng.random()
            acc = 0.0
            kind = None
            for k, rate in DIRTY_REQ.items():
                acc += rate
                if r < acc:
                    kind = k
                    break
            if kind == "missing_farmer":
                row[1] = ""
            elif kind == "missing_area":
                row[5] = ""
            elif kind == "negative_area":
                row[5] = -round(rng.uniform(0.5, 5), 1)
            elif kind == "area_over_100ha":
                row[5] = round(rng.uniform(150, 900), 1)
            elif kind == "broken_timestamp":
                row[2] = wchoice(rng, ["N/A", f"{d.year}-13-{rng.randint(32, 40)} 25:61:00",
                                       "00/00/0000", ""], [1, 1, 1, 1])
            elif kind == "district_alias_or_casing":
                aliases = [a for a, real in DISTRICT_ALIASES.items() if real == dist]
                if aliases and rng.random() < 0.6:
                    row[3] = wchoice(rng, [aliases[0], aliases[0].upper(), aliases[0].title()], [1, 1, 1])
                else:
                    row[3] = wchoice(rng, [dist.upper(), dist.lower(), " " + dist + " "], [1, 1, 1])
            elif kind == "crop_casing":
                row[6] = wchoice(rng, [top[0].upper(), top[0].lower()], [1, 1])
            if kind:
                dirty[kind] += 1
            wr.writerow(row)
            n_req += 1
            if kind == "duplicate":
                wr.writerow(row)
                n_req += 1

            # ---- product order
            if rng.random() < order_p * (1.4 if fm["persona"] in ("horticulture", "commercial_cash") else 0.8):
                t = di / N_DAYS
                organic_share = 0.28 + 0.27 * t
                pool = [x for x in prod_ids if (x in organic) == (rng.random() < organic_share)]
                pid = rng.choice(pool or prod_ids)
                qty = rng.randint(1, 6 if fm["persona"] == "horticulture" else 4)
                od = DAYS[min(N_DAYS - 1, di + rng.randint(0, 9))]
                ord_seq += 1
                wo.writerow([f"O{ord_seq:08d}", fm["farmer_id"], dist, pid, qty, prod_price[pid],
                             qty * prod_price[pid],
                             fmt_ts(od, rng.randint(6, 22), rng.randint(0, 59), rng.randint(0, 59)),
                             wchoice(rng, ["App", "Web"], [0.6, 0.4])])
                n_ord += 1

            # ---- harvest outcome (35% of requests are followed up, max one per farmer per season)
            if rng.random() >= 0.35:
                continue
            if rng.random() < p["follow"]:
                grown = top[0]
            else:
                opts = [c for c, *_ in scored]
                weights = [p["groups"].get(CROP[c]["group"], 0.05) for c in opts]
                grown = wchoice(rng, opts, weights)
            c = CROP[grown]
            year = d.year if sow >= d.month else d.year + 1
            sow_date = date(year, sow, rng.randint(1, 20))
            harvest_date = sow_date + timedelta(days=c["days"] + rng.randint(-7, 10))
            if harvest_date > END_DATE:
                continue
            season = season_of(sow)
            # a farmer reports at most one harvest per season (other requests were what-if checks)
            skey = (sow_date.year if sow_date.month >= 4 else sow_date.year - 1, season)
            if skey in reported:
                continue
            reported.add(skey)
            rr = rain_ratio.get((dist, sow_date.year if season == "Kharif" else
                                 (sow_date.year if sow_date.month >= 10 else sow_date.year - 1)), 1.0)
            if sow_date.year < 2024 or (season != "Kharif" and sow_date.month < 10 and sow_date.year == 2024):
                rr = 1.0
            if season == "Kharif":
                rf = min(1.15, 0.45 + 0.55 * rr) if not irrigated else 0.88 + 0.12 * min(rr, 1.2)
            else:
                rf = min(1.08, 0.72 + 0.28 * rr) if not irrigated else 1.0
            pen = 1.0 if irrigated else {"High": 0.55, "Medium": 0.80, "Low": 1.0}[c["water"]]
            followed = grown == top[0]
            y = (c["yield_kg"] * c["suit"][soil] * pen * rf * p["skill"] *
                 (FOLLOW_ADVICE_UPLIFT if followed else 1.0) * math.exp(rng.gauss(0, 0.22)))
            if rng.random() < CROP_FAILURE_RATE["Irrigated" if irrigated else "Rainfed"]:
                y *= rng.uniform(0.15, 0.5)          # pest attack, flood or hail
            hi_idx = (harvest_date - START_DATE).days
            price = price_index[grown][hi_idx] * district_basis(dist, grown) * math.exp(rng.gauss(0, 0.10))
            infl = (1 + PRICE_INFLATION_PER_YEAR) ** (hi_idx / 365.25)
            cost_ha = c["cost"] * infl * rng.uniform(0.9, 1.12) * (0.85 if not irrigated else 1.0)
            revenue = y / 100 * price * area
            cost = cost_ha * area
            harv_seq += 1
            hrow = [f"H{harv_seq:09d}", rid, fm["farmer_id"], dist, grown, top[0],
                    "true" if followed else "false", season, sow_date.isoformat(),
                    harvest_date.isoformat(), area, fm["irrigation"], round(y), round(price),
                    round(revenue), round(cost), round(revenue - cost)]
            r = rng.random()
            hk = None
            if r < DIRTY_HARV["yield_outlier"]:
                hk = "yield_outlier"
                hrow[12] = round(y * rng.uniform(5, 12))
            elif r < DIRTY_HARV["yield_outlier"] + DIRTY_HARV["missing_price"]:
                hk = "missing_price"
                hrow[13] = ""
            elif r < sum(DIRTY_HARV.values()):
                hk = "duplicate"
            if hk:
                dirty_h[hk] += 1
            wh.writerow(hrow)
            n_harv += 1
            if hk == "duplicate":
                wh.writerow(hrow)
                n_harv += 1
    fr.close(); fh.close(); fo.close()
    return dict(requests=n_req, harvests=n_harv, orders=n_ord, dirty=dirty, dirty_h=dirty_h)


def _poisson(rng, lam):
    if lam <= 0:
        return 0
    L, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= L:
            return k
        k += 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=2_000_000, help="target advisory requests")
    ap.add_argument("--farmers", type=int, default=50_000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 2)
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"))
    a = ap.parse_args()

    t0 = time.time()
    random.seed(a.seed)
    for sub in ("advisory_requests", "harvests", "orders", "mandi_prices"):
        os.makedirs(os.path.join(a.out, sub), exist_ok=True)
        for f in os.listdir(os.path.join(a.out, sub)):
            os.remove(os.path.join(a.out, sub, f))

    # masters
    with open(os.path.join(a.out, "districts.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["district", "lat", "lon", "region", "soil", "irrigated_share", "normal_monsoon_mm"])
        for d in DISTRICTS:
            w.writerow([d[0], d[1], d[2], d[3], d[4], d[5], d[7]])
    with open(os.path.join(a.out, "crops.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["crop", "base_yield_kg_ha", "base_price_q", "cost_ha", "water", "sowing_months",
                    "duration_days", "crop_group"])
        for n, c in CROP.items():
            w.writerow([n, c["yield_kg"], c["price"], c["cost"], c["water"],
                        "|".join(str(m) for m in c["sow"]), c["days"], c["group"]])
    with open(os.path.join(a.out, "products.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["product_id", "name", "image", "unit", "price", "organic"])
        for p in PRODUCTS:
            w.writerow([p[0], p[1], p[2], p[3], p[4], str(p[5]).lower()])

    print(f"[gen] weather ...")
    n_weather, rain_ratio = generate_weather(a.out, a.seed)
    print(f"[gen] price index ...")
    price_index = build_price_index()
    print(f"[gen] farmers ...")
    farmers = generate_farmers(a.out, a.farmers, a.seed)
    day_cum = persona_day_cumulative()
    cands = advisor_candidates()

    # scale so the expected number of requests hits --rows
    expected = 0.0
    for fm in farmers:
        cum = day_cum[fm["persona"]]
        s = fm["signup_idx"]
        frac = (cum[fm["end_idx"]] - (cum[s - 1] if s else 0)) / cum[-1]
        expected += PERSONAS[fm["persona"]]["requests"] * fm["activity"] * frac
    scale = a.rows / expected

    chunks = [farmers[i::PARTS] for i in range(PARTS)]
    jobs = [(i, chunks[i], a.out, a.seed, scale, day_cum, cands, rain_ratio, price_index)
            for i in range(PARTS)]
    mandi_jobs = [(a.out, a.seed, price_index, i, 4) for i in range(4)]
    print(f"[gen] requests/harvests/orders + mandi prices with {a.workers} workers ...")
    with Pool(a.workers) as pool:
        mandi_async = pool.map_async(generate_mandi, mandi_jobs)
        results = pool.map(worker, jobs)
        mandi_rows = sum(mandi_async.get())

    dirty = {k: sum(r["dirty"][k] for r in results) for k in DIRTY_REQ}
    dirty_h = {k: sum(r["dirty_h"][k] for r in results) for k in DIRTY_HARV}
    manifest = dict(
        generated_at=datetime.now().isoformat(timespec="seconds"), seed=a.seed,
        period=[START_DATE.isoformat(), END_DATE.isoformat()], days=N_DAYS,
        rows=dict(districts=len(DISTRICTS), crops=len(CROP), products=len(PRODUCTS),
                  farmers=len(farmers), weather=n_weather, mandi_prices=mandi_rows,
                  advisory_requests=sum(r["requests"] for r in results),
                  harvests=sum(r["harvests"] for r in results),
                  orders=sum(r["orders"] for r in results)),
        dirty_advisory_requests=dirty, dirty_harvests=dirty_h,
        monsoon_rain_ratio={f"{k[0]}|{k[1]}": round(v, 3) for k, v in rain_ratio.items()},
        seconds=round(time.time() - t0, 1),
    )
    with open(os.path.join(a.out, "_manifest.json"), "w") as f:
        json.dump(manifest, f, indent=2)
    print(json.dumps(manifest["rows"], indent=2))
    print("dirty requests:", dirty)
    print("dirty harvests:", dirty_h)
    print(f"[gen] done in {manifest['seconds']} s -> {a.out}")


if __name__ == "__main__":
    main()
