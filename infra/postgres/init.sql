\getenv loader_password TP_WAREHOUSE_PASSWORD
\getenv metabase_password TP_METABASE_WAREHOUSE_PASSWORD
CREATE ROLE tp_loader LOGIN PASSWORD :'loader_password';
CREATE ROLE tp_analytics NOLOGIN;
CREATE ROLE tp_metabase LOGIN PASSWORD :'metabase_password' INHERIT IN ROLE tp_analytics;
CREATE SCHEMA warehouse AUTHORIZATION tp_loader;
GRANT USAGE ON SCHEMA warehouse TO tp_analytics;
ALTER DEFAULT PRIVILEGES FOR ROLE tp_loader IN SCHEMA warehouse
    GRANT SELECT ON TABLES TO tp_analytics;
