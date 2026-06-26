-- Database-per-service for the CRUD contexts (one Postgres container, one DB each). Runs once
-- on first container init (docker-entrypoint-initdb.d). The order is event-sourced — its source
-- of truth is the EventStoreDB stream and its reads are MongoDB projections — so order-service
-- has NO Postgres database. No cross-service tables.
CREATE DATABASE kitchen;
CREATE DATABASE payment;
CREATE DATABASE dispatch;
CREATE DATABASE ratings;
