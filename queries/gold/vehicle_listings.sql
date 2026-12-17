WITH row_num AS (
        SELECT *, ROW_NUMBER() OVER(PARTITION BY vin ORDER BY retrieval_date ASC) AS rn
        FROM {CATALOG}.{SOURCE_SCHEMA}.denver_vehicle_listings
    ),
    last_row AS (
        SELECT vin, MAX(rn) AS most_recent_rn
        FROM row_num
        GROUP BY 1
    ),
    listing_periods AS (
        SELECT
            vin
            ,listing_id
            ,MIN(retrieval_date) AS listing_start
            ,MAX(retrieval_date) AS listing_end
            ,DATEDIFF(MAX(retrieval_date), MIN(retrieval_date)) + 1 AS days_on_market
        FROM row_num
        GROUP BY 1, 2
    ),
    listing_rollup AS (
        SELECT
            vin
            ,SUM(days_on_market) AS total_days_on_market
            ,AVG(days_on_market) AS avg_days_on_market_per_listing
        FROM listing_periods
        GROUP BY 1
    ),
    -- resolve to one vehicle_id per VIN: most recent wins
    best_vehicle AS (
        SELECT rn.vin, rn.vehicle_id
        FROM row_num AS rn
        INNER JOIN last_row AS lr
            ON rn.vin = lr.vin AND rn.rn = lr.most_recent_rn
    ),
    calculated AS (
        SELECT 
            rn.vin
            ,bv.vehicle_id AS last_vehicle_id
            ,MAX(CASE WHEN rn.rn = lr.most_recent_rn THEN rn.dealer_id END) AS last_dealer_id
            ,COUNT(DISTINCT rn.listing_id) AS number_of_listings
            ,MIN(rn.first_seen) AS first_seen_date
            ,MAX(rn.retrieval_date) AS last_seen_date
            ,CASE WHEN MAX(rn.retrieval_date) = CURRENT_DATE() THEN 'T' ELSE 'F' END AS is_currently_listed
            ,MAX(CASE WHEN rn.rn = 1 THEN rn.list_price END) AS first_listing_price
            ,MAX(CASE WHEN rn.rn = lr.most_recent_rn THEN rn.list_price END) AS last_listing_price
            ,MAX(CASE WHEN rn.rn = 1 THEN rn.list_price END)  -- first listing price
                -
            MAX(CASE WHEN rn.rn = lr.most_recent_rn THEN rn.list_price END) -- last listing price
                AS price_change
            ,MIN(rn.list_price) AS min_list_price
            ,MAX(rn.list_price) AS max_list_price
            ,ROUND(AVG(rn.list_price),2) AS avg_list_price
            ,MEDIAN(rn.list_price) AS median_list_price
            ,COUNT(DISTINCT rn.dealer_id) AS number_of_dealers
            ,MAX(CASE WHEN rn.rn = 1 THEN rn.mileage END) AS first_listing_mileage
            ,MAX(CASE WHEN rn.rn = lr.most_recent_rn THEN rn.mileage END) AS last_listing_mileage
        FROM row_num AS rn
        INNER JOIN last_row AS lr 
            ON rn.vin = lr.vin
        INNER JOIN best_vehicle AS bv 
            ON rn.vin = bv.vin
        GROUP BY rn.vin, bv.vehicle_id
    )
SELECT 
    c.vin
    ,c.last_vehicle_id
    ,c.last_dealer_id
    ,c.number_of_listings
    ,c.first_seen_date
    ,c.last_seen_date
    ,c.is_currently_listed
    ,c.first_listing_price
    ,c.last_listing_price
    ,c.price_change
    ,c.min_list_price
    ,c.max_list_price
    ,c.avg_list_price
    ,c.median_list_price
    ,c.number_of_dealers
    ,c.first_listing_mileage
    ,c.last_listing_mileage
    ,lr2.total_days_on_market
    ,lr2.avg_days_on_market_per_listing
FROM calculated AS c
INNER JOIN listing_rollup AS lr2
    ON c.vin = lr2.vin
-- << INCREMENTAL >> --
LEFT JOIN
  {CATALOG}.{TARGET_SCHEMA}.vehicle_history AS tvh
  ON c.vin = tvh.vin
WHERE
  (
    tvh.vin IS NULL
    OR c.last_seen_date >= current_date() - INTERVAL '{incrementalInterval}' DAYS
  )