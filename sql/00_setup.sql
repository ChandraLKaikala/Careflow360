-- Databricks notebook source
-- QUICKSTART ONLY — not used by the DAB job. This file bootstraps the
-- single-schema unified quickstart layout (schema careflow360_dev, tables
-- named bronze_*/silver_*/gold_* in that one schema; see QUICKSTART.md and
-- docs/ARCHITECTURE.md). The DAB job instead uses the split layout
-- (careflow360_bronze / careflow360_silver / careflow360_gold plus the
-- pipeline working schema careflow360) and notebook 06_validate for
-- validation. Do not run this against a DAB-deployed workspace expecting
-- the split layout, and do not delete it: the quickstart still needs it.
-- CareFlow360 bootstrap SQL.
-- Replace <CATALOG> with the output of SELECT current_catalog().

SELECT current_catalog() AS current_catalog;

USE CATALOG `<CATALOG>`;

CREATE SCHEMA IF NOT EXISTS careflow360_dev
COMMENT 'CareFlow360 synthetic healthcare lakehouse';

CREATE VOLUME IF NOT EXISTS careflow360_dev.landing
COMMENT 'Landing area for synthetic/public CareFlow360 events';

SHOW SCHEMAS IN `<CATALOG>`;
SHOW VOLUMES IN `<CATALOG>`.careflow360_dev;
