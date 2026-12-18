-- YieldWise Hive schema
-- ${RAW}  = landing zone (HDFS /yieldwise/raw or local bda/data)
-- ${LAKE} = clean zone  (HDFS /yieldwise/lake or local bda/lake)
-- On a cluster run with: beeline -u jdbc:hive2://... --hivevar RAW=/yieldwise/raw --hivevar LAKE=/yieldwise/lake -f 01_create_tables.hql

CREATE DATABASE IF NOT EXISTS yieldwise COMMENT 'YieldWise crop advisory big data';
USE yieldwise;

-- ---------------------------------------------------------------- landing zone: external CSV tables
DROP TABLE IF EXISTS raw_advisory_requests;
CREATE EXTERNAL TABLE raw_advisory_requests (
  request_id STRING, farmer_id STRING, request_ts STRING, district STRING, sowing_month STRING,
  field_area_ha STRING, recommended_crop STRING, alternative_1 STRING, alternative_2 STRING,
  predicted_yield_kg_ha STRING, predicted_profit_ha STRING, channel STRING, language STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${RAW}/advisory_requests'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS farmers;
CREATE EXTERNAL TABLE farmers (
  farmer_id STRING, district STRING, signup_date DATE, land_ha DOUBLE, irrigation STRING,
  language STRING, gender STRING, age_group STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${RAW}/farmers'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS districts;
CREATE EXTERNAL TABLE districts (
  district STRING, lat DOUBLE, lon DOUBLE, region STRING, soil STRING, irrigated_share DOUBLE,
  normal_monsoon_mm INT)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${RAW}/districts'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS products;
CREATE EXTERNAL TABLE products (
  product_id STRING, name STRING, image STRING, unit STRING, price INT, organic BOOLEAN)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${RAW}/products'
TBLPROPERTIES ('skip.header.line.count'='1');

DROP TABLE IF EXISTS orders;
CREATE EXTERNAL TABLE orders (
  order_id STRING, farmer_id STRING, district STRING, product_id STRING, quantity INT,
  unit_price INT, amount INT, order_ts TIMESTAMP, channel STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${RAW}/orders'
TBLPROPERTIES ('skip.header.line.count'='1');

-- ---------------------------------------------------------------- clean zone: Parquet written by Spark
DROP TABLE IF EXISTS advisory_requests;
CREATE EXTERNAL TABLE advisory_requests (
  request_id STRING, farmer_id STRING, request_ts TIMESTAMP, district STRING, sowing_month INT,
  field_area_ha DOUBLE, recommended_crop STRING, alternative_1 STRING, alternative_2 STRING,
  predicted_yield_kg_ha DOUBLE, predicted_profit_ha DOUBLE, channel STRING, language STRING)
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
LOCATION '${LAKE}/clean/advisory_requests';
MSCK REPAIR TABLE advisory_requests;

DROP TABLE IF EXISTS harvests_parquet;
CREATE EXTERNAL TABLE harvests_parquet (
  district STRING, harvest_id STRING, request_id STRING, farmer_id STRING, crop STRING,
  recommended_crop STRING, season STRING, sowing_date DATE, harvest_date DATE, area_ha DOUBLE,
  irrigation STRING, yield_kg_ha DOUBLE, revenue DOUBLE, cost DOUBLE, profit DOUBLE,
  base_yield_kg_ha INT, price DOUBLE, price_imputed BOOLEAN, profit_ha DOUBLE, yield_ratio DOUBLE,
  followed BOOLEAN, rain_year INT)
PARTITIONED BY (hyear INT)
STORED AS PARQUET
LOCATION '${LAKE}/clean/harvests';
MSCK REPAIR TABLE harvests_parquet;

-- ---------------------------------------------------------------- curated zone: ORC, partitioned + bucketed
DROP TABLE IF EXISTS harvest_fact;
CREATE TABLE harvest_fact (
  harvest_id STRING, farmer_id STRING, district STRING, crop STRING, season STRING,
  irrigation STRING, followed BOOLEAN, area_ha DOUBLE, yield_kg_ha DOUBLE, yield_ratio DOUBLE,
  price DOUBLE, profit DOUBLE, profit_ha DOUBLE, harvest_date DATE)
PARTITIONED BY (hyear INT)
CLUSTERED BY (farmer_id) INTO 8 BUCKETS
STORED AS ORC
TBLPROPERTIES ('orc.compress'='ZLIB');

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.enforce.bucketing=true;

INSERT OVERWRITE TABLE harvest_fact PARTITION (hyear)
SELECT harvest_id, farmer_id, district, crop, season, irrigation, followed, area_ha, yield_kg_ha,
       yield_ratio, price, profit, profit_ha, harvest_date, hyear
FROM harvests_parquet;

-- ---------------------------------------------------------------- views
CREATE OR REPLACE VIEW v_district_season AS
SELECT h.district, d.region, h.season, h.hyear, COUNT(*) AS harvests,
       ROUND(AVG(h.profit_ha), 0) AS avg_profit_ha, ROUND(AVG(h.yield_ratio), 3) AS yield_ratio
FROM harvest_fact h JOIN districts d ON h.district = d.district
GROUP BY h.district, d.region, h.season, h.hyear;

CREATE OR REPLACE VIEW v_advice_uplift AS
SELECT crop,
       ROUND(AVG(CASE WHEN followed THEN yield_ratio END), 3)     AS followed_yield,
       ROUND(AVG(CASE WHEN NOT followed THEN yield_ratio END), 3) AS other_yield,
       COUNT(*) AS harvests
FROM harvest_fact GROUP BY crop;
