-- Run this once to set up the Unity Catalog objects for the Zerobus demo.
-- Requires admin privileges on the target workspace.

CREATE SCHEMA IF NOT EXISTS serverless_stable_1dpktm_catalog.zerobus_demo;

CREATE TABLE IF NOT EXISTS serverless_stable_1dpktm_catalog.zerobus_demo.iot_events (
    device_id   STRING,
    timestamp   TIMESTAMP,
    temperature DOUBLE,
    pressure    DOUBLE,
    humidity    DOUBLE
);

-- Grant access to the user/service account that will run the app
-- Replace <principal> with your user email or service principal application ID
-- GRANT USE CATALOG ON CATALOG serverless_stable_1dpktm_catalog TO `<principal>`;
-- GRANT USE SCHEMA ON SCHEMA serverless_stable_1dpktm_catalog.zerobus_demo TO `<principal>`;
-- GRANT MODIFY, SELECT ON TABLE serverless_stable_1dpktm_catalog.zerobus_demo.iot_events TO `<principal>`;
