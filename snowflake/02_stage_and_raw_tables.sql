-- S3 storage integration, external stage and RAW landing tables.
--
-- After creating the integration, run DESC INTEGRATION and add the returned
-- STORAGE_AWS_IAM_USER_ARN / STORAGE_AWS_EXTERNAL_ID to the trust policy of
-- the IAM role below.

use role accountadmin;

create storage integration if not exists s3_tlc_landing
    type = external_stage
    storage_provider = 's3'
    enabled = true
    storage_aws_role_arn = 'arn:aws:iam::<aws_account_id>:role/snowflake-tlc-landing'
    storage_allowed_locations = ('s3://<your-bucket>/raw/');

grant usage on integration s3_tlc_landing to role loader;

use role loader;
use schema raw.tlc;

create file format if not exists parquet_ff
    type = parquet
    use_logical_type = true;

create stage if not exists landing_stage
    storage_integration = s3_tlc_landing
    url = 's3://<your-bucket>/raw/'
    file_format = parquet_ff;

-- column names match the parquet files so COPY can use MATCH_BY_COLUMN_NAME
create table if not exists trips (
    trip_id                number(38,0),
    vendor_id              number(5,0),
    pickup_at              timestamp_ntz,
    dropoff_at             timestamp_ntz,
    passenger_count        number(5,0),
    trip_distance          number(9,2),
    rate_code_id           number(5,0),
    store_and_fwd_flag     varchar(1),
    pu_location_id         number(10,0),
    do_location_id         number(10,0),
    payment_type           number(5,0),
    fare_amount            number(10,2),
    extra                  number(10,2),
    mta_tax                number(10,2),
    tip_amount             number(10,2),
    tolls_amount           number(10,2),
    improvement_surcharge  number(10,2),
    congestion_surcharge   number(10,2),
    airport_fee            number(10,2),
    total_amount           number(10,2),
    created_at             timestamp_tz,
    updated_at             timestamp_tz,
    _batch_id              varchar,
    _extracted_at          timestamp_tz,
    _source_file           varchar,
    _loaded_at             timestamp_ltz
);

create table if not exists taxi_zones (
    location_id    number(10,0),
    borough        varchar,
    zone           varchar,
    service_zone   varchar,
    created_at     timestamp_tz,
    updated_at     timestamp_tz,
    _batch_id      varchar,
    _extracted_at  timestamp_tz,
    _source_file   varchar,
    _loaded_at     timestamp_ltz
);
