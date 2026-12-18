"""
YieldWise domain model: Karnataka districts, crops, crop calendar, products and
the hidden farmer personas used by the synthetic data generator.

Everything the generator and the Spark jobs need to agree on lives here, so the
patterns built into the data can be checked against what Spark finds.
"""
from datetime import date

START_DATE = date(2024, 1, 1)
END_DATE = date(2026, 11, 30)          # inclusive -> 1,065 days

# ---------------------------------------------------------------------------
# 30 Karnataka districts: (name, lat, lon, region, soil, irrigated share,
#                          farmer weight, Jun-Sep normal rainfall in mm)
# Regions: North (dry, black soil), Central, South (red soil), Malnad (hilly,
# wet), Coastal (very wet).
# ---------------------------------------------------------------------------
DISTRICTS = [
    ("Bagalkote",        16.18, 75.70, "North",   "Black Cotton Soil", 0.38, 1.1, 420),
    ("Ballari",          15.14, 76.92, "North",   "Black Cotton Soil", 0.45, 1.1, 410),
    ("Belagavi",         15.85, 74.50, "North",   "Black Cotton Soil", 0.40, 1.6, 600),
    ("Bengaluru Rural",  13.28, 77.54, "South",   "Red Sandy Loam",    0.30, 0.6, 520),
    ("Bengaluru Urban",  12.97, 77.59, "South",   "Red Sandy Loam",    0.35, 0.4, 540),
    ("Bidar",            17.91, 77.52, "North",   "Black Cotton Soil", 0.15, 1.0, 700),
    ("Chamarajanagara",  11.92, 76.94, "South",   "Red Sandy Loam",    0.28, 0.6, 330),
    ("Chikkaballapura",  13.43, 77.73, "South",   "Red Sandy Loam",    0.25, 0.7, 450),
    ("Chikkamagaluru",   13.32, 75.77, "Malnad",  "Laterite Soil",     0.25, 0.8, 1500),
    ("Chitradurga",      14.23, 76.40, "Central", "Mixed Red-Black",   0.22, 1.0, 380),
    ("Dakshina Kannada", 12.87, 74.88, "Coastal", "Laterite Soil",     0.40, 0.6, 3300),
    ("Davanagere",       14.46, 75.92, "Central", "Mixed Red-Black",   0.45, 1.0, 520),
    ("Dharwad",          15.46, 75.01, "North",   "Black Cotton Soil", 0.20, 0.9, 560),
    ("Gadag",            15.43, 75.63, "North",   "Black Cotton Soil", 0.15, 0.8, 380),
    ("Hassan",           13.00, 76.10, "Malnad",  "Red Sandy Loam",    0.30, 1.1, 650),
    ("Haveri",           14.79, 75.40, "North",   "Black Cotton Soil", 0.25, 1.0, 600),
    ("Kalaburagi",       17.33, 76.83, "North",   "Black Cotton Soil", 0.15, 1.4, 620),
    ("Kodagu",           12.42, 75.74, "Malnad",  "Laterite Soil",     0.20, 0.5, 2300),
    ("Kolar",            13.14, 78.13, "South",   "Red Sandy Loam",    0.30, 0.8, 430),
    ("Koppal",           15.35, 76.15, "North",   "Black Cotton Soil", 0.35, 0.9, 400),
    ("Mandya",           12.52, 76.90, "South",   "Red Sandy Loam",    0.60, 1.1, 420),
    ("Mysuru",           12.30, 76.64, "South",   "Red Sandy Loam",    0.40, 1.3, 450),
    ("Raichur",          16.20, 77.36, "North",   "Black Cotton Soil", 0.50, 1.2, 440),
    ("Ramanagara",       12.72, 77.28, "South",   "Red Sandy Loam",    0.25, 0.6, 450),
    ("Shivamogga",       13.93, 75.57, "Malnad",  "Laterite Soil",     0.45, 1.0, 1400),
    ("Tumakuru",         13.34, 77.10, "South",   "Red Sandy Loam",    0.22, 1.5, 420),
    ("Udupi",            13.34, 74.75, "Coastal", "Laterite Soil",     0.35, 0.5, 3500),
    ("Uttara Kannada",   14.80, 74.13, "Coastal", "Laterite Soil",     0.30, 0.6, 2600),
    ("Vijayapura",       16.83, 75.71, "North",   "Black Cotton Soil", 0.25, 1.3, 420),
    ("Yadgir",           16.77, 77.14, "North",   "Black Cotton Soil", 0.30, 0.8, 560),
]
DISTRICT_NAMES = [d[0] for d in DISTRICTS]
DISTRICT = {d[0]: dict(lat=d[1], lon=d[2], region=d[3], soil=d[4], irrigated=d[5],
                       weight=d[6], normal_rain=d[7]) for d in DISTRICTS}

# Old / alternate spellings that show up in dirty rows and must be mapped back.
DISTRICT_ALIASES = {
    "belgaum": "Belagavi", "mysore": "Mysuru", "gulbarga": "Kalaburagi",
    "bijapur": "Vijayapura", "shimoga": "Shivamogga", "bellary": "Ballari",
    "chikmagalur": "Chikkamagaluru", "tumkur": "Tumakuru", "bagalkot": "Bagalkote",
    "bangalore rural": "Bengaluru Rural", "bangalore urban": "Bengaluru Urban",
    "chamarajanagar": "Chamarajanagara", "hubli-dharwad": "Dharwad",
}

# Monsoon (Jun-Sep) rainfall as a share of normal, by region and year.
# 2025 is a deliberate drought year for North Karnataka.
RAIN_FACTOR = {
    2024: {"North": 1.06, "Central": 1.02, "South": 1.08, "Malnad": 0.98, "Coastal": 1.00},
    2025: {"North": 0.62, "Central": 0.78, "South": 0.94, "Malnad": 0.92, "Coastal": 0.97},
    2026: {"North": 1.10, "Central": 1.05, "South": 0.98, "Malnad": 1.18, "Coastal": 1.21},
}

# ---------------------------------------------------------------------------
# 25 crops.  yield = kg per hectare under good conditions, price = Rs per
# quintal (Jan 2024), cost = Rs per hectare, water = High/Medium/Low,
# sow = sowing months, days = crop duration, group = for personas/segments,
# suit = suitability by soil.
# ---------------------------------------------------------------------------
_SOILS = ["Black Cotton Soil", "Red Sandy Loam", "Mixed Red-Black", "Laterite Soil"]


def _suit(black, red, mixed, laterite):
    return dict(zip(_SOILS, (black, red, mixed, laterite)))


CROPS = {
    # name:               yield  price  cost    water     sow months          days group     suitability (black, red, mixed, laterite)
    "Rice (Paddy)":       (5200, 2300,  58000, "High",   [6, 7, 1],          130, "grain",  _suit(0.85, 0.95, 0.90, 1.00)),
    "Maize":              (5800, 2100,  46000, "Medium", [5, 6, 7, 1],       110, "grain",  _suit(0.95, 1.00, 1.00, 0.80)),
    "Ragi (Finger Millet)": (2300, 3850, 24000, "Low",   [6, 7, 8],          115, "millet", _suit(0.70, 1.00, 0.90, 0.80)),
    "Jowar (Sorghum)":    (1900, 3300,  22000, "Low",    [6, 7, 10],         110, "millet", _suit(1.00, 0.80, 0.95, 0.60)),
    "Bajra (Pearl Millet)": (1600, 2600, 18000, "Low",   [6, 7],             90,  "millet", _suit(0.95, 0.85, 0.95, 0.50)),
    "Tur (Red Gram)":     (950,  7500,  30000, "Low",    [6, 7],             170, "pulse",  _suit(1.00, 0.85, 0.95, 0.60)),
    "Green Gram":         (750,  8600,  22000, "Low",    [6, 7, 2],          70,  "pulse",  _suit(1.00, 0.85, 0.95, 0.60)),
    "Bengal Gram (Chana)": (1050, 5600, 28000, "Low",    [10, 11],           110, "pulse",  _suit(1.00, 0.70, 0.90, 0.40)),
    "Horse Gram":         (650,  4500,  15000, "Low",    [8, 9, 10],         100, "pulse",  _suit(0.85, 1.00, 0.90, 0.70)),
    "Groundnut":          (1900, 6800,  45000, "Medium", [6, 7, 1, 2],       110, "oilseed", _suit(0.85, 1.00, 0.95, 0.70)),
    "Soybean":            (1900, 4900,  32000, "Medium", [6, 7],             100, "oilseed", _suit(1.00, 0.80, 0.95, 0.60)),
    "Sunflower":          (1450, 7200,  30000, "Medium", [6, 7, 10, 1],      95,  "oilseed", _suit(1.00, 0.90, 1.00, 0.60)),
    "Safflower":          (1050, 5800,  20000, "Low",    [10, 11],           130, "oilseed", _suit(1.00, 0.60, 0.85, 0.40)),
    "Mustard":            (1150, 5700,  22000, "Low",    [10, 11],           110, "oilseed", _suit(0.90, 0.80, 0.90, 0.50)),
    "Cotton":             (2300, 7100,  62000, "Medium", [5, 6, 7],          170, "cash",   _suit(1.00, 0.70, 0.90, 0.40)),
    "Sugarcane":          (98000, 340,  155000, "High",  [1, 2, 7],          360, "grain",  _suit(1.00, 0.95, 1.00, 0.70)),
    "Wheat":              (3000, 2400,  36000, "Medium", [10, 11],           120, "grain",  _suit(1.00, 0.70, 0.90, 0.40)),
    "Chilli (Dry)":       (2600, 14000, 115000, "Medium", [6, 7, 8],         160, "cash",   _suit(1.00, 0.85, 0.95, 0.50)),
    "Turmeric":           (6200, 9000,  190000, "High",  [5, 6],             250, "cash",   _suit(0.85, 1.00, 0.95, 0.90)),
    "Onion":              (19000, 1800, 140000, "Medium", [6, 7, 10, 1],      120, "horti",  _suit(1.00, 0.90, 1.00, 0.50)),
    "Tomato":             (32000, 1200, 125000, "Medium", [1, 2, 6, 7, 9, 10], 110, "horti", _suit(0.85, 1.00, 0.95, 0.70)),
    "Potato":             (21000, 1500, 115000, "Medium", [6, 10, 11],       100, "horti",  _suit(0.60, 1.00, 0.85, 0.80)),
    "Banana":             (42000, 1500, 220000, "High",  [2, 3, 6, 7],       330, "horti",  _suit(0.85, 0.95, 0.95, 1.00)),
    "Arecanut":           (2600, 42000, 260000, "High",  [6, 7],             365, "plantation", _suit(0.40, 0.80, 0.70, 1.00)),
    "Coffee":             (1100, 28000, 120000, "Medium", [6, 7],            365, "plantation", _suit(0.20, 0.70, 0.50, 1.00)),
}
CROP_NAMES = list(CROPS)
CROP = {n: dict(yield_kg=v[0], price=v[1], cost=v[2], water=v[3], sow=v[4],
                days=v[5], group=v[6], suit=v[7]) for n, v in CROPS.items()}

# Crops that only make sense in some regions (plantations are hill/coastal).
REGION_ONLY = {
    "Arecanut": {"Malnad", "Coastal", "Central"},
    "Coffee": {"Malnad"},
    "Wheat": {"North", "Central"},
    "Safflower": {"North", "Central"},
    "Chilli (Dry)": {"North", "Central", "South"},
}

MONTHS = ["January", "February", "March", "April", "May", "June", "July",
          "August", "September", "October", "November", "December"]
MON3 = [m[:3] for m in MONTHS]


def season_of(sow_month):
    """Karnataka cropping seasons by sowing month."""
    if sow_month in (5, 6, 7, 8, 9):
        return "Kharif"
    if sow_month in (10, 11, 12):
        return "Rabi"
    return "Summer"


def crops_for(district, sow_month):
    """Crops that can be sown in this district in this month."""
    region = DISTRICT[district]["region"]
    out = []
    for name, c in CROP.items():
        if sow_month not in c["sow"]:
            continue
        if name in REGION_ONLY and region not in REGION_ONLY[name]:
            continue
        out.append(name)
    return out


# ---------------------------------------------------------------------------
# Advisory products sold in the app (images 1-10 in the website).
# (id, name, image, unit, price per unit in Rs, organic?)
# ---------------------------------------------------------------------------
PRODUCTS = [
    ("P01", "NPK 19:19:19 (IFFCO)",       "1.jpg",  "1 kg",   400, False),
    ("P02", "NPK 20:20:20",               "2.jpg",  "250 g",  249, False),
    ("P03", "Plant Booster Liquid",       "3.jpg",  "50 ml",  379, False),
    ("P04", "DAP Plus",                   "4.jpg",  "1 kg",   450, False),
    ("P05", "Vermicompost",               "6.jpg",  "1 kg",   350, True),
    ("P06", "Plant Growth Promoter",      "7.jpg",  "500 ml", 300, False),
    ("P07", "Bone Meal Fertilizer",       "8.jpg",  "1 kg",   200, True),
    ("P08", "Mustard Cake",               "9.jpg",  "1 kg",   260, True),
    ("P09", "Fish Amino Acid",            "10.jpg", "500 ml", 300, True),
]

# ---------------------------------------------------------------------------
# Hidden farmer personas (the K-Means step should find these again).
# share, land median ha, irrigated probability, preferred crop groups,
# advice-follow rate, requests over the whole period, skill (yield multiplier)
# ---------------------------------------------------------------------------
PERSONAS = {
    "rainfed_smallholder": dict(share=0.42, land=1.1, irrigated=0.10,
                                groups={"millet": 4, "pulse": 4, "oilseed": 2, "grain": 0.5},
                                follow=0.45, requests=25, skill=0.92),
    "irrigated_grain":     dict(share=0.23, land=2.6, irrigated=0.90,
                                groups={"grain": 6, "oilseed": 1, "pulse": 0.5},
                                follow=0.55, requests=35, skill=1.00),
    "commercial_cash":     dict(share=0.22, land=4.5, irrigated=0.70,
                                groups={"cash": 5, "oilseed": 2, "grain": 1.5, "horti": 0.5},
                                follow=0.68, requests=55, skill=1.06),
    "horticulture":        dict(share=0.13, land=1.6, irrigated=0.95,
                                groups={"horti": 6, "plantation": 1.5, "cash": 0.5},
                                follow=0.60, requests=80, skill=1.03),
}

CHANNELS = [("App", 0.52), ("Web", 0.33), ("Kiosk", 0.15)]
LANGUAGES = [("Kannada", 0.71), ("English", 0.24), ("Hindi", 0.05)]
IRRIGATION_TYPES = ["Rainfed", "Borewell", "Canal", "Drip"]

# Price spikes built into the mandi data (crop, start, peak, end, peak multiplier)
PRICE_SPIKES = [
    ("Onion",  date(2025, 9, 1),  date(2025, 10, 20), date(2025, 12, 10), 2.4),
    ("Tomato", date(2024, 6, 1),  date(2024, 7, 10),  date(2024, 8, 10),  1.9),
    ("Tomato", date(2025, 6, 1),  date(2025, 7, 10),  date(2025, 8, 10),  1.9),
    ("Tomato", date(2026, 6, 1),  date(2026, 7, 10),  date(2026, 8, 10),  1.9),
    ("Tur (Red Gram)", date(2025, 11, 1), date(2026, 1, 15), date(2026, 3, 1), 1.35),
]
PRICE_INFLATION_PER_YEAR = 0.05
FOLLOW_ADVICE_UPLIFT = 1.10        # yield gain when the farmer grew the recommended crop

# Approximate share of Karnataka's cropped area.  The advisor engine weights its
# recommendations by this so it does not send every farmer to the same high-value crop
# (which would crash that crop's price).
MARKET_SHARE = {
    "Rice (Paddy)": 12, "Maize": 9, "Ragi (Finger Millet)": 8, "Jowar (Sorghum)": 7,
    "Bajra (Pearl Millet)": 2, "Tur (Red Gram)": 13, "Green Gram": 4, "Bengal Gram (Chana)": 8,
    "Horse Gram": 2, "Groundnut": 4, "Soybean": 3, "Sunflower": 3, "Safflower": 0.6, "Mustard": 0.4,
    "Cotton": 7, "Sugarcane": 5, "Wheat": 1.5, "Chilli (Dry)": 2.5, "Turmeric": 0.4, "Onion": 2.5,
    "Tomato": 1.0, "Potato": 0.5, "Banana": 1.2, "Arecanut": 4, "Coffee": 2,
}

# Extra yearly price trend on top of general inflation (structural demand changes)
CROP_TREND = {
    "Ragi (Finger Millet)": 0.07, "Jowar (Sorghum)": 0.06, "Bajra (Pearl Millet)": 0.05,
    "Tur (Red Gram)": 0.04, "Maize": 0.03, "Coffee": 0.09, "Green Gram": 0.02,
    "Cotton": -0.04, "Soybean": -0.05, "Arecanut": -0.06, "Sugarcane": -0.01, "Potato": -0.03,
}

# Farmers stop using the app after a while (mean days of use by persona)
PERSONA_LIFETIME_DAYS = {"rainfed_smallholder": 650, "irrigated_grain": 850,
                         "commercial_cash": 1100, "horticulture": 1300}
CROP_FAILURE_RATE = {"Rainfed": 0.07, "Irrigated": 0.03}   # pest, flood or hail -> yield x0.15-0.5
