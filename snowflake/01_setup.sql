-- One-time Snowflake setup. Run as ACCOUNTADMIN (or SYSADMIN + SECURITYADMIN).
-- Sized for a trial account: XS warehouse, 60s auto-suspend.

use role accountadmin;

create warehouse if not exists transform_wh
    warehouse_size = xsmall
    auto_suspend = 60
    auto_resume = true
    initially_suspended = true;

create database if not exists raw;
create database if not exists analytics;
create schema if not exists raw.tlc;

create role if not exists transformer;
grant usage on warehouse transform_wh to role transformer;
grant usage on database raw to role transformer;
grant usage on schema raw.tlc to role transformer;
grant select on all tables in schema raw.tlc to role transformer;
grant select on future tables in schema raw.tlc to role transformer;
grant all on database analytics to role transformer;

-- the loader writes to RAW, dbt reads RAW and builds ANALYTICS
create role if not exists loader;
grant usage on warehouse transform_wh to role loader;
grant usage on database raw to role loader;
grant all on schema raw.tlc to role loader;

-- replace with your user
-- grant role transformer to user <your_user>;
-- grant role loader to user <your_user>;
