-- Source OLTP schema. Mirrors the NYC TLC yellow taxi trip record layout,
-- normalised the way an operational system would store it.

create schema if not exists tlc;

create table if not exists tlc.taxi_zones (
    location_id   integer primary key,
    borough       varchar(32)  not null,
    zone          varchar(64)  not null,
    service_zone  varchar(32),
    created_at    timestamptz  not null default now(),
    updated_at    timestamptz  not null default now()
);

create table if not exists tlc.trips (
    trip_id                bigserial primary key,
    vendor_id              smallint,
    pickup_at              timestamp    not null,
    dropoff_at             timestamp    not null,
    passenger_count        smallint,
    trip_distance          numeric(9,2),
    rate_code_id           smallint,
    store_and_fwd_flag     char(1),
    pu_location_id         integer references tlc.taxi_zones (location_id),
    do_location_id         integer references tlc.taxi_zones (location_id),
    payment_type           smallint,
    fare_amount            numeric(10,2),
    extra                  numeric(10,2),
    mta_tax                numeric(10,2),
    tip_amount             numeric(10,2),
    tolls_amount           numeric(10,2),
    improvement_surcharge  numeric(10,2),
    congestion_surcharge   numeric(10,2),
    airport_fee            numeric(10,2),
    total_amount           numeric(10,2),
    created_at             timestamptz  not null default now(),
    updated_at             timestamptz  not null default now()
);

-- extraction is driven off updated_at, so it needs an index
create index if not exists ix_trips_updated_at on tlc.trips (updated_at);
create index if not exists ix_trips_pickup_at  on tlc.trips (pickup_at);
create index if not exists ix_zones_updated_at on tlc.taxi_zones (updated_at);

create or replace function tlc.touch_updated_at() returns trigger as $$
begin
    new.updated_at := now();
    return new;
end;
$$ language plpgsql;

drop trigger if exists trg_trips_touch on tlc.trips;
create trigger trg_trips_touch
    before update on tlc.trips
    for each row execute function tlc.touch_updated_at();

drop trigger if exists trg_zones_touch on tlc.taxi_zones;
create trigger trg_zones_touch
    before update on tlc.taxi_zones
    for each row execute function tlc.touch_updated_at();
