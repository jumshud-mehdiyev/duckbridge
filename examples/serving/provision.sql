-- Run in a dedicated PostgreSQL 15 serving database as its administrator.
-- psql variables: registrar (trusted deployment login), native_path (read-only mount path).
CREATE SCHEMA duckbridge_fdw_runtime;
REVOKE ALL ON SCHEMA duckbridge_fdw_runtime FROM PUBLIC;
CREATE EXTENSION duckdb_fdw WITH SCHEMA duckbridge_fdw_runtime VERSION '2.0.2';
CREATE ROLE gold_reader NOLOGIN;
CREATE SCHEMA gold_api AUTHORIZATION :"registrar";
REVOKE ALL ON SCHEMA gold_api FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SERVER local_gold FOREIGN DATA WRAPPER duckdb_fdw
    OPTIONS (database :'native_path', force_readonly 'true');
REVOKE ALL ON FOREIGN SERVER local_gold FROM PUBLIC;
GRANT USAGE ON FOREIGN SERVER local_gold TO :"registrar";
GRANT USAGE ON SCHEMA duckbridge_fdw_runtime TO :"registrar";
REVOKE EXECUTE ON FUNCTION duckbridge_fdw_runtime.duckdb_execute(name,text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION duckbridge_fdw_runtime.duckdb_create_s3_secret(name,text,text,text,text) FROM PUBLIC;
SELECT duckbridge_fdw_runtime.duckdb_fdw_runtime_fingerprint();
