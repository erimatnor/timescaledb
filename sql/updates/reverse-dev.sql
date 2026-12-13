DROP PROCEDURE IF EXISTS @extschema@.compress_hypercore_chunk(REGCLASS, BOOLEAN);
DROP FUNCTION IF EXISTS _timescaledb_functions.get_segmentby_defaults(regclass);
DROP FUNCTION IF EXISTS _timescaledb_functions.get_orderby_defaults(regclass, text[]);

DROP VIEW IF EXISTS timescaledb_information.job_history;

CREATE TABLE _timescaledb_catalog.continuous_aggs_bucket_function (
  mat_hypertable_id integer NOT NULL,
  bucket_func text NOT NULL,
  bucket_width text NOT NULL,
  bucket_origin text,
  bucket_offset text,
  bucket_timezone text,
  bucket_fixed_width bool NOT NULL,
  CONSTRAINT continuous_aggs_bucket_function_pkey PRIMARY KEY (mat_hypertable_id),
  CONSTRAINT continuous_aggs_bucket_function_mat_hypertable_id_fkey FOREIGN KEY (mat_hypertable_id) REFERENCES _timescaledb_catalog.hypertable (id) ON DELETE CASCADE,
  CONSTRAINT continuous_aggs_bucket_function_func_check CHECK (pg_catalog.to_regprocedure(bucket_func) IS DISTINCT FROM 0)
);

-- Use the function of the version we downgrade to for filling the table
CREATE OR REPLACE FUNCTION _timescaledb_functions.cagg_get_bucket_function_info(
    mat_hypertable_id INTEGER,
    OUT bucket_func REGPROCEDURE,
    OUT bucket_width TEXT,
    OUT bucket_origin TEXT,
    OUT bucket_offset TEXT,
    OUT bucket_timezone TEXT,
    OUT bucket_fixed_width BOOLEAN
) RETURNS RECORD AS '@MODULE_PATHNAME@', 'ts_continuous_agg_get_bucket_function_info' LANGUAGE C STRICT VOLATILE;

-- Use fixed output formats and time zone so that the stored values do
-- not depend on the settings of the session running the downgrade.
SET LOCAL datestyle TO 'ISO, YMD';
SET LOCAL intervalstyle TO 'postgres';
SET LOCAL timezone TO 'UTC';

-- Reading the bucket function evaluates the view expressions, so run it as
-- the view owner. SET ROLE is not allowed inside a security definer function.
CREATE FUNCTION _timescaledb_functions.cagg_get_bucket_function_info_as_owner(
    mat_hypertable_id INTEGER,
    OUT bucket_func REGPROCEDURE,
    OUT bucket_width TEXT,
    OUT bucket_origin TEXT,
    OUT bucket_offset TEXT,
    OUT bucket_timezone TEXT,
    OUT bucket_fixed_width BOOLEAN
) RETURNS RECORD LANGUAGE SQL STRICT VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$ SELECT * FROM _timescaledb_functions.cagg_get_bucket_function_info($1) $$;

DO $$
DECLARE
  ca record;
  bf record;
  dview pg_catalog.regclass;
  owner pg_catalog.regrole;
  done boolean;
BEGIN
  FOR ca IN SELECT * FROM _timescaledb_catalog.continuous_agg
  LOOP
    -- Lock the view first so that the owner cannot change before the call
    dview := pg_catalog.format('%I.%I', ca.direct_view_schema, ca.direct_view_name)::pg_catalog.regclass;
    EXECUTE pg_catalog.format('LOCK TABLE %s IN ACCESS SHARE MODE', dview);
    SELECT relowner INTO STRICT owner FROM pg_catalog.pg_class WHERE oid = dview;
    EXECUTE pg_catalog.format('ALTER FUNCTION _timescaledb_functions.cagg_get_bucket_function_info_as_owner(integer) OWNER TO %s', owner);

    -- Roll back everything the owner changed in the session, keeping only the result
    done := false;
    BEGIN
      SELECT * INTO STRICT bf FROM _timescaledb_functions.cagg_get_bucket_function_info_as_owner(ca.mat_hypertable_id);
      done := true;
      RAISE EXCEPTION USING ERRCODE = 'TSRBK';
    EXCEPTION WHEN SQLSTATE 'TSRBK' THEN
      NULL;
    END;

    IF NOT done THEN
      RAISE EXCEPTION 'could not read the bucket function of continuous aggregate with mat_hypertable_id %', ca.mat_hypertable_id;
    END IF;

    INSERT INTO _timescaledb_catalog.continuous_aggs_bucket_function VALUES (
      ca.mat_hypertable_id,
      (pg_catalog.pg_identify_object('pg_catalog.pg_proc'::pg_catalog.regclass, bf.bucket_func::pg_catalog.oid, 0)).identity,
      bf.bucket_width,
      bf.bucket_origin::pg_catalog.timestamptz::pg_catalog.text,
      bf.bucket_offset,
      bf.bucket_timezone,
      bf.bucket_fixed_width);
  END LOOP;
END
$$;

DROP FUNCTION _timescaledb_functions.cagg_get_bucket_function_info_as_owner(integer);

SELECT pg_catalog.pg_extension_config_dump('_timescaledb_catalog.continuous_aggs_bucket_function', '');

GRANT SELECT ON TABLE _timescaledb_catalog.continuous_aggs_bucket_function TO PUBLIC;

ALTER TABLE _timescaledb_catalog.chunk DROP CONSTRAINT chunk_check;
DROP FUNCTION _timescaledb_functions.chunk_validate(regclass, integer);

ALTER TABLE _timescaledb_catalog.compression_settings DROP CONSTRAINT compression_settings_check_relid;
DROP FUNCTION _timescaledb_functions.compression_settings_validate(regclass, regclass);

ALTER TABLE _timescaledb_catalog.chunk_rewrite DROP CONSTRAINT chunk_rewrite_check;
DROP FUNCTION _timescaledb_functions.chunk_rewrite_validate(regclass, regclass);

ALTER TABLE _timescaledb_catalog.hypertable DROP CONSTRAINT hypertable_check;
DROP FUNCTION _timescaledb_functions.hypertable_validate(integer, name, name, name);

DROP FUNCTION _timescaledb_functions.relation_validate(oid, "char"[], text);
DROP FUNCTION _timescaledb_functions.owner_validate(oid, text);

ALTER TABLE _timescaledb_catalog.bgw_job DROP CONSTRAINT bgw_job_check;
DROP FUNCTION _timescaledb_functions.bgw_job_validate(regrole, name, name, name, name);

ALTER TABLE _timescaledb_catalog.continuous_agg DROP CONSTRAINT continuous_agg_check;
DROP FUNCTION _timescaledb_functions.continuous_agg_validate(integer, integer, name, name, name, name, name, name);

ALTER TABLE _timescaledb_catalog.dimension DROP CONSTRAINT dimension_validate_check;
DROP FUNCTION _timescaledb_functions.dimension_validate(integer, name, regtype, smallint, name, name, name, name);

-- Hypercore table access method
DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_am am ON c.relam = am.oid
             WHERE am.amname IN ('hypercore', 'hypercore_proxy', 'zonemap', 'sparse_btree')) THEN
    RAISE EXCEPTION 'cannot downgrade while relations use the hypercore access method'
      USING HINT = 'Convert all tables to the heap access method and drop hypercore indexes before downgrading.';
  END IF;
END
$$;

DROP OPERATOR CLASS IF EXISTS int2_ops USING zonemap;
DROP OPERATOR CLASS IF EXISTS int4_ops USING zonemap;
DROP OPERATOR CLASS IF EXISTS int8_ops USING zonemap;
DROP OPERATOR CLASS IF EXISTS float4_ops USING zonemap;
DROP OPERATOR CLASS IF EXISTS float8_ops USING zonemap;
DROP OPERATOR CLASS IF EXISTS timestamptz_ops USING zonemap;
DROP OPERATOR CLASS IF EXISTS timestamp_ops USING zonemap;
DROP OPERATOR CLASS IF EXISTS bool_ops USING zonemap;
DROP OPERATOR CLASS IF EXISTS date_ops USING zonemap;
DROP OPERATOR CLASS IF EXISTS uuid_ops USING zonemap;
DROP OPERATOR CLASS IF EXISTS int2_sbtree_ops USING sparse_btree;
DROP OPERATOR CLASS IF EXISTS int4_sbtree_ops USING sparse_btree;
DROP OPERATOR CLASS IF EXISTS int8_sbtree_ops USING sparse_btree;
DROP OPERATOR CLASS IF EXISTS float4_sbtree_ops USING sparse_btree;
DROP OPERATOR CLASS IF EXISTS float8_sbtree_ops USING sparse_btree;
DROP OPERATOR CLASS IF EXISTS timestamptz_sbtree_ops USING sparse_btree;
DROP OPERATOR CLASS IF EXISTS timestamp_sbtree_ops USING sparse_btree;
DROP OPERATOR CLASS IF EXISTS date_sbtree_ops USING sparse_btree;
DROP OPERATOR CLASS IF EXISTS text_sbtree_ops USING sparse_btree;
DROP OPERATOR CLASS IF EXISTS int4_ops USING hypercore_proxy;
DROP ACCESS METHOD IF EXISTS sparse_btree;
DROP ACCESS METHOD IF EXISTS zonemap;
DROP ACCESS METHOD IF EXISTS hypercore_proxy;
DROP ACCESS METHOD IF EXISTS hyperstripe;
DROP ACCESS METHOD IF EXISTS hypercore;
DROP FUNCTION IF EXISTS ts_sbtree_handler(internal);
DROP FUNCTION IF EXISTS ts_zonemap_handler(internal);
DROP FUNCTION IF EXISTS ts_hypercore_proxy_handler(internal);
DROP FUNCTION IF EXISTS ts_hyperstripe_handler(internal);
DROP FUNCTION IF EXISTS ts_hypercore_handler(internal);
DROP FUNCTION IF EXISTS _timescaledb_debug.is_compressed_tid(tid);
DROP SCHEMA IF EXISTS _timescaledb_debug;

-- Drop the signatures with the hypercore_use_access_method parameter so
-- that the previous version's signatures can be re-created.
DROP FUNCTION IF EXISTS @extschema@.compress_chunk(REGCLASS, BOOLEAN, BOOLEAN, BOOL);
DROP PROCEDURE IF EXISTS @extschema@.convert_to_columnstore(REGCLASS, BOOLEAN, BOOLEAN, BOOL);
DROP FUNCTION IF EXISTS @extschema@.add_compression_policy(REGCLASS, "any", BOOL, INTERVAL, TIMESTAMPTZ, TEXT, INTERVAL, BOOL);
DROP PROCEDURE IF EXISTS @extschema@.add_columnstore_policy(REGCLASS, "any", BOOL, INTERVAL, TIMESTAMPTZ, TEXT, INTERVAL, BOOL);
DROP FUNCTION IF EXISTS timescaledb_experimental.add_policies(REGCLASS, BOOL, "any", "any", "any", "any", BOOL);
DROP PROCEDURE IF EXISTS _timescaledb_functions.policy_compression_execute(INTEGER, INTEGER, ANYELEMENT, INTEGER, BOOLEAN, BOOLEAN, BOOLEAN, BOOLEAN, BOOLEAN, BOOLEAN);
