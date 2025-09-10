# -*- coding: utf-8 -*-
# Centralización de SQL para STG/CORE/GOLD/QA (listings & reviews)

# ---------- LISTINGS (tabular) ----------

CREATE_STG_LISTINGS = """
create schema if not exists STG;
create or replace table STG.LISTINGS (
  id number, name string, host_id number, host_name string,
  neighbourhood_group string, neighbourhood string,
  latitude float, longitude float, room_type string,
  price float, minimum_nights number, number_of_reviews number,
  last_review date, reviews_per_month float,
  calculated_host_listings_count number, availability_365 number
);
"""

# Si usás COPY INTO desde un stage, reemplazá esta sentencia NOOP por tu COPY real.
LOAD_STG_LISTINGS_NOOP = "select 1;"

CREATE_CORE_DIMS = """
create schema if not exists CORE;

create or replace table CORE.DIM_DISTRICT as
select distinct
  neighbourhood_group as district_key,
  neighbourhood_group as district_name
from STG.LISTINGS
where neighbourhood_group is not null;

create or replace table CORE.DIM_NEIGHBOURHOOD as
select distinct
  neighbourhood_group as district_key,
  neighbourhood_group || '|' || neighbourhood as neighbourhood_key,
  neighbourhood
from STG.LISTINGS
where neighbourhood is not null;

create or replace table CORE.DIM_ROOM_TYPE as
select distinct
  room_type as room_type_key,
  room_type
from STG.LISTINGS
where room_type is not null;
"""

MERGE_CORE_FACT_LISTINGS = """
create or replace table CORE.FACT_LISTINGS_SNAPSHOT (
  listing_id number,
  host_key string,
  district_key string,
  neighbourhood_key string,
  room_type_key string,
  price float,
  availability_365 number,
  snapshot_date date
);

merge into CORE.FACT_LISTINGS_SNAPSHOT t
using (
  select
    id as listing_id,
    host_id::string as host_key,
    neighbourhood_group as district_key,
    neighbourhood_group || '|' || neighbourhood as neighbourhood_key,
    room_type as room_type_key,
    price::float as price,
    availability_365::number as availability_365,
    current_date() as snapshot_date
  from STG.LISTINGS
  where price >= 0 and availability_365 between 0 and 365
) s
on t.listing_id = s.listing_id
when matched then update set
  host_key = s.host_key,
  district_key = s.district_key,
  neighbourhood_key = s.neighbourhood_key,
  room_type_key = s.room_type_key,
  price = s.price,
  availability_365 = s.availability_365,
  snapshot_date = s.snapshot_date
when not matched then insert (
  listing_id, host_key, district_key, neighbourhood_key, room_type_key,
  price, availability_365, snapshot_date
) values (
  s.listing_id, s.host_key, s.district_key, s.neighbourhood_key, s.room_type_key,
  s.price, s.availability_365, s.snapshot_date
);
"""

CREATE_GOLD_MARTS_LISTINGS = """
create schema if not exists GOLD;

create or replace table GOLD.MART_PRICE_BY_AREA as
select d.district_name, n.neighbourhood,
       count(*) as listings, avg(f.price) as avg_price
from CORE.FACT_LISTINGS_SNAPSHOT f
join CORE.DIM_NEIGHBOURHOOD n on f.neighbourhood_key = n.neighbourhood_key
join CORE.DIM_DISTRICT d on n.district_key = d.district_key
group by 1,2;

create or replace table GOLD.MART_ROOMTYPE_SUPPLY_REVENUE as
select room_type_key as room_type,
       count(*) as listings,
       avg(price) as avg_price,
       sum(price * (365 - availability_365)) as revenue_est_total
from CORE.FACT_LISTINGS_SNAPSHOT
group by 1;

create or replace table GOLD.MART_AVAILABILITY_STATS as
select
  district_key,
  avg(availability_365) as avg_availability,
  min(availability_365) as min_availability,
  max(availability_365) as max_availability
from CORE.FACT_LISTINGS_SNAPSHOT
group by 1;
"""

CREATE_QA_COUNTS_LISTINGS = """
create schema if not exists QA;
create or replace view QA.COUNTS as
select 'STG.LISTINGS' as object_name, count(*) as row_count from STG.LISTINGS
union all
select 'CORE.FACT_LISTINGS_SNAPSHOT', count(*) from CORE.FACT_LISTINGS_SNAPSHOT
union all
select 'GOLD.MART_PRICE_BY_AREA', count(*) from GOLD.MART_PRICE_BY_AREA
union all
select 'GOLD.MART_ROOMTYPE_SUPPLY_REVENUE', count(*) from GOLD.MART_ROOMTYPE_SUPPLY_REVENUE
union all
select 'GOLD.MART_AVAILABILITY_STATS', count(*) from GOLD.MART_AVAILABILITY_STATS;
"""

# ---------- REVIEWS (JSON) ----------

CREATE_REVIEWS_STAGE_AND_RAW = """
use schema STG;
create or replace file format STG.JSON_STD type = json strip_outer_array = true;
create or replace stage STG.REVIEWS_STAGE file_format = STG.JSON_STD;
create or replace table STG.REVIEWS_RAW (payload variant);
"""

COPY_REVIEWS_RAW_FROM_STAGE = """
copy into STG.REVIEWS_RAW
from @STG.REVIEWS_STAGE
file_format = (format_name = STG.JSON_STD)
on_error = 'CONTINUE';
"""

CREATE_STG_REVIEWS_TABULAR = """
create or replace table STG.REVIEWS as
select
  try_to_number( to_varchar(payload:"listing_id") )  as listing_id,
  try_to_date(   to_varchar(payload:"review_date") ) as review_date,
  try_to_number( to_varchar(payload:"reviewer_id") ) as reviewer_id
from STG.REVIEWS_RAW
where payload:"listing_id" is not null;
"""

CREATE_CORE_FACT_REVIEWS_MONTHLY = """
create or replace table CORE.FACT_REVIEWS_MONTHLY as
select
  listing_id,
  date_trunc(month, review_date) as month,
  count(*) as reviews_count
from STG.REVIEWS
group by 1,2;
"""

CREATE_GOLD_MART_REVIEWS = """
create or replace table GOLD.MART_REVIEWS_BY_DISTRICT_MONTH as
select
  d.district_name,
  fr.month,
  sum(fr.reviews_count) as total_reviews
from CORE.FACT_REVIEWS_MONTHLY fr
join CORE.FACT_LISTINGS_SNAPSHOT f on fr.listing_id = f.listing_id
join CORE.DIM_NEIGHBOURHOOD n on f.neighbourhood_key = n.neighbourhood_key
join CORE.DIM_DISTRICT d on n.district_key = d.district_key
group by 1,2
order by 2,1;
"""

CREATE_QA_COUNTS_REVIEWS = """
create schema if not exists QA;
create or replace view QA.COUNTS_REVIEWS as
select 'STG.REVIEWS' as object_name, count(*) as row_count from STG.REVIEWS
union all
select 'CORE.FACT_REVIEWS_MONTHLY', count(*) from CORE.FACT_REVIEWS_MONTHLY
union all
select 'GOLD.MART_REVIEWS_BY_DISTRICT_MONTH', count(*) from GOLD.MART_REVIEWS_BY_DISTRICT_MONTH;
"""
