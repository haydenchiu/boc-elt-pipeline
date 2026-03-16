-- =============================================================
-- Snowflake Setup Script for Bank of Canada ELT Pipeline
-- Run this once as ACCOUNTADMIN (or a role with CREATE DATABASE)
-- =============================================================

-- Warehouse
CREATE WAREHOUSE IF NOT EXISTS BOC_WH
    WITH WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE;

-- Database
CREATE DATABASE IF NOT EXISTS BOC_DATA;

USE DATABASE BOC_DATA;

-- Schemas following the dbt layer convention
CREATE SCHEMA IF NOT EXISTS RAW;
CREATE SCHEMA IF NOT EXISTS STAGING;
CREATE SCHEMA IF NOT EXISTS INTERMEDIATE;
CREATE SCHEMA IF NOT EXISTS MARTS;

-- -----------------------------------------------------------
-- Raw tables: landing zone for extracted API data
-- -----------------------------------------------------------

USE SCHEMA RAW;

CREATE TABLE IF NOT EXISTS raw_fx_rates (
    observation_date DATE        NOT NULL,
    currency_code    VARCHAR(10) NOT NULL,
    exchange_rate    NUMBER(18,6),
    loaded_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_raw_fx_rates PRIMARY KEY (observation_date, currency_code)
);

CREATE TABLE IF NOT EXISTS raw_bond_yields (
    observation_date DATE        NOT NULL,
    bond_series      VARCHAR(30) NOT NULL,
    yield_value      NUMBER(18,6),
    loaded_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_raw_bond_yields PRIMARY KEY (observation_date, bond_series)
);
