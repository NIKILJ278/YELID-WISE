-- YieldWise HiveQL analysis queries (10)
USE yieldwise;

-- Q1  Requests per year and season (partition pruning on year)
SELECT year,
       CASE WHEN sowing_month BETWEEN 5 AND 9 THEN 'Kharif'
            WHEN sowing_month BETWEEN 10 AND 12 THEN 'Rabi' ELSE 'Summer' END AS season,
       COUNT(*) AS requests
FROM advisory_requests
GROUP BY year, CASE WHEN sowing_month BETWEEN 5 AND 9 THEN 'Kharif'
                    WHEN sowing_month BETWEEN 10 AND 12 THEN 'Rabi' ELSE 'Summer' END
ORDER BY year, season;

-- Q2  Most recommended crop in every district (window function)
SELECT district, recommended_crop, n FROM (
  SELECT district, recommended_crop, COUNT(*) AS n,
         ROW_NUMBER() OVER (PARTITION BY district ORDER BY COUNT(*) DESC) AS rn
  FROM advisory_requests GROUP BY district, recommended_crop) t
WHERE rn = 1 ORDER BY n DESC;

-- Q3  Rainfed vs irrigated profit per hectare by season
SELECT season, CASE WHEN irrigation = 'Rainfed' THEN 'Rainfed' ELSE 'Irrigated' END AS water,
       COUNT(*) AS harvests, ROUND(AVG(profit_ha), 0) AS avg_profit_ha
FROM harvest_fact GROUP BY season, CASE WHEN irrigation = 'Rainfed' THEN 'Rainfed' ELSE 'Irrigated' END
ORDER BY season, water;

-- Q4  Does following the advice help? (same crop, followed vs not)
SELECT crop, followed_yield, other_yield,
       ROUND(100 * (followed_yield / other_yield - 1), 1) AS uplift_pct, harvests
FROM v_advice_uplift WHERE harvests > 1000 ORDER BY uplift_pct DESC LIMIT 10;

-- Q5  Kharif 2025 drought: rainfed yield change vs 2024 by district
SELECT district, region,
       ROUND(MAX(CASE WHEN hyear = 2024 THEN yield_ratio END), 3) AS y2024,
       ROUND(MAX(CASE WHEN hyear = 2025 THEN yield_ratio END), 3) AS y2025,
       ROUND(100 * (MAX(CASE WHEN hyear = 2025 THEN yield_ratio END) /
                    MAX(CASE WHEN hyear = 2024 THEN yield_ratio END) - 1), 1) AS change_pct
FROM v_district_season WHERE season = 'Kharif'
GROUP BY district, region ORDER BY change_pct LIMIT 10;

-- Q6  Running total of production per crop through the year 2025 (cumulative window)
SELECT crop, harvest_month, tonnes,
       ROUND(SUM(tonnes) OVER (PARTITION BY crop ORDER BY harvest_month), 1) AS cumulative_tonnes
FROM (SELECT crop, month(harvest_date) AS harvest_month,
             ROUND(SUM(yield_kg_ha * area_ha) / 1000, 1) AS tonnes
      FROM harvest_fact WHERE hyear = 2025 AND crop IN ('Ragi (Finger Millet)', 'Tur (Red Gram)', 'Onion')
      GROUP BY crop, month(harvest_date)) t
ORDER BY crop, harvest_month;

-- Q7  Product revenue and organic share
SELECT p.name, p.organic, COUNT(*) AS orders, SUM(o.quantity) AS units, SUM(o.amount) AS revenue
FROM orders o JOIN products p ON o.product_id = p.product_id
GROUP BY p.name, p.organic ORDER BY revenue DESC;

-- Q8  Language and channel mix (who uses what)
SELECT language, channel, COUNT(*) AS requests,
       ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY language), 1) AS pct_within_language
FROM advisory_requests GROUP BY language, channel ORDER BY language, requests DESC;

-- Q9  Bucket sampling: 1 of 8 buckets of the ORC fact table (Hive only)
SELECT COUNT(*) AS sampled_rows, ROUND(AVG(profit_ha), 0) AS avg_profit_ha
FROM harvest_fact TABLESAMPLE (BUCKET 1 OUT OF 8 ON farmer_id);

-- Q10 Block sampling: about 1 percent of the requests
SELECT channel, COUNT(*) AS sampled FROM advisory_requests TABLESAMPLE (1 PERCENT) GROUP BY channel;
