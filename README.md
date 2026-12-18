# YIELD WISE – AI Crop Advisor for Karnataka

A web app that recommends the best crop for a farmer's district, sowing month and field size, with
expected yield, profit, investment, ROI and a farming calendar, plus an advisory products shop.

**Big Data Analytics layer (`bda/`):** an Apache Spark pipeline that generates and analyses 2 million
crop-advisor requests, harvest reports, mandi prices and weather; trains K-Means and Random Forest
models; streams live soil-sensor data; and feeds both the analytics dashboard and the crop advisor.
See [`bda/README.md`](bda/README.md) for how to run it and the full results.

| Page | What it does |
|---|---|
| `index.html` | Login / sign-up, dashboard, **AI Crop Advisor** (all 30 districts × 12 months, from Spark harvest analytics), Advisory Products |
| `analytics.html` | Big data dashboard: cleaning report, demand trends, district map, crop profit and risk, 2025 drought, mandi price spikes, farmer segments, yield model, products, live sensors |
| `bda/` | Data generator, PySpark batch job, Structured Streaming, Hive scripts, Hadoop scripts |

Run locally: open `index.html` in a browser, or `python -m http.server 8765` in this folder and go to
`http://localhost:8765`. Charts and the map load Chart.js and Leaflet from a CDN, so they need internet.

All analytics figures come from synthetic data generated for a course project; they are not real farmers or prices.
