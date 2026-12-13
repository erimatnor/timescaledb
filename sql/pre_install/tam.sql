-- This file and its contents are licensed under the Apache License 2.0.
-- Please see the included NOTICE for copyright information and
-- LICENSE-APACHE for a copy of the license.

CREATE ACCESS METHOD hypercore TYPE TABLE HANDLER ts_hypercore_handler;
COMMENT ON ACCESS METHOD hypercore IS 'Storage engine using hybrid row/columnar compression';

CREATE ACCESS METHOD hyperstripe TYPE TABLE HANDLER ts_hyperstripe_handler;
COMMENT ON ACCESS METHOD hyperstripe IS 'Storage engine with compressed columns in native pages';

CREATE ACCESS METHOD hypercore_proxy TYPE INDEX HANDLER ts_hypercore_proxy_handler;
COMMENT ON ACCESS METHOD hypercore_proxy IS 'Hypercore proxy index access method';

CREATE ACCESS METHOD zonemap TYPE INDEX HANDLER ts_zonemap_handler;
COMMENT ON ACCESS METHOD zonemap IS 'Sparse index (zonemap) for Hypercore tables';

-- An index AM needs at least one operator class for the column type
-- that the index will be defined on. To create the index, at least
-- one column needs to be defined. For "hypercore_proxy", the "count" column
-- on the hypercore's internal compressed relation is used since it
-- is always present. Since "count" has type int, we need a
-- corresponding operator class.
CREATE OPERATOR CLASS int4_ops
DEFAULT FOR TYPE int4 USING hypercore_proxy AS
	OPERATOR 1 = (int4, int4);

CREATE ACCESS METHOD sparse_btree TYPE INDEX HANDLER ts_sbtree_handler;
COMMENT ON ACCESS METHOD sparse_btree IS 'Sparse btree (per-segment) index for Hypercore tables';

-- NOTE: The operators in the sparse_btree and zonemap operator classes
-- below have a planning cost in every database with the extension, even
-- one that never uses Hypercore. Since PG18, the planner calls the index
-- AM handler of every non-builtin opfamily that contains an operator it
-- looks up (e.g., for sorting, merge joins, and index matching), and these
-- opfamilies contain the standard comparison operators of common types.
-- This costs a few microseconds per planned query (about 4-5% of planning
-- time for a small join in a release build).
--
-- The operators are needed only for PostgreSQL's own index paths on these
-- indexes, e.g., parameterized index scans in nested loop joins. The
-- ArrowIndexScan node matches quals using the type's standard btree
-- opfamily instead. Possible mitigations:
--
-- * Drop the operators from the zonemap operator classes, whose scans
--   already go through ArrowIndexScan.
-- * Create the operator classes lazily, when the first index using these
--   access methods is created.
-- * Drop the operators entirely, and support parameterized lookups in
--   ArrowIndexScan instead.
--
-- Default operator classes for the sparse btree. The key column holds the
-- segment's max value and the include column its min value.
CREATE OPERATOR CLASS int2_sbtree_ops
DEFAULT FOR TYPE int2 USING sparse_btree AS
	OPERATOR 1 < (int2, int2),
	OPERATOR 2 <= (int2, int2),
	OPERATOR 3 = (int2, int2),
	OPERATOR 4 >= (int2, int2),
	OPERATOR 5 > (int2, int2),
	FUNCTION 1 (int2, int2) btint2cmp(int2, int2),
	FUNCTION 4 (int2, int2) btequalimage(oid);

CREATE OPERATOR CLASS int4_sbtree_ops
DEFAULT FOR TYPE int4 USING sparse_btree AS
	OPERATOR 1 < (int4, int4),
	OPERATOR 2 <= (int4, int4),
	OPERATOR 3 = (int4, int4),
	OPERATOR 4 >= (int4, int4),
	OPERATOR 5 > (int4, int4),
	FUNCTION 1 (int4, int4) btint4cmp(int4, int4),
	FUNCTION 4 (int4, int4) btequalimage(oid);

CREATE OPERATOR CLASS int8_sbtree_ops
DEFAULT FOR TYPE int8 USING sparse_btree AS
	OPERATOR 1 < (int8, int8),
	OPERATOR 2 <= (int8, int8),
	OPERATOR 3 = (int8, int8),
	OPERATOR 4 >= (int8, int8),
	OPERATOR 5 > (int8, int8),
	FUNCTION 1 (int8, int8) btint8cmp(int8, int8),
	FUNCTION 4 (int8, int8) btequalimage(oid);

CREATE OPERATOR CLASS float4_sbtree_ops
DEFAULT FOR TYPE float4 USING sparse_btree AS
	OPERATOR 1 < (float4, float4),
	OPERATOR 2 <= (float4, float4),
	OPERATOR 3 = (float4, float4),
	OPERATOR 4 >= (float4, float4),
	OPERATOR 5 > (float4, float4),
	FUNCTION 1 (float4, float4) btfloat4cmp(float4, float4);

CREATE OPERATOR CLASS float8_sbtree_ops
DEFAULT FOR TYPE float8 USING sparse_btree AS
	OPERATOR 1 < (float8, float8),
	OPERATOR 2 <= (float8, float8),
	OPERATOR 3 = (float8, float8),
	OPERATOR 4 >= (float8, float8),
	OPERATOR 5 > (float8, float8),
	FUNCTION 1 (float8, float8) btfloat8cmp(float8, float8);

CREATE OPERATOR CLASS timestamptz_sbtree_ops
DEFAULT FOR TYPE timestamptz USING sparse_btree AS
	OPERATOR 1 < (timestamptz, timestamptz),
	OPERATOR 2 <= (timestamptz, timestamptz),
	OPERATOR 3 = (timestamptz, timestamptz),
	OPERATOR 4 >= (timestamptz, timestamptz),
	OPERATOR 5 > (timestamptz, timestamptz),
	FUNCTION 1 (timestamptz, timestamptz) timestamptz_cmp(timestamptz, timestamptz),
	FUNCTION 4 (timestamptz, timestamptz) btequalimage(oid);

CREATE OPERATOR CLASS timestamp_sbtree_ops
DEFAULT FOR TYPE timestamp USING sparse_btree AS
	OPERATOR 1 < (timestamp, timestamp),
	OPERATOR 2 <= (timestamp, timestamp),
	OPERATOR 3 = (timestamp, timestamp),
	OPERATOR 4 >= (timestamp, timestamp),
	OPERATOR 5 > (timestamp, timestamp),
	FUNCTION 1 (timestamp, timestamp) timestamp_cmp(timestamp, timestamp),
	FUNCTION 4 (timestamp, timestamp) btequalimage(oid);

CREATE OPERATOR CLASS date_sbtree_ops
DEFAULT FOR TYPE date USING sparse_btree AS
	OPERATOR 1 < (date, date),
	OPERATOR 2 <= (date, date),
	OPERATOR 3 = (date, date),
	OPERATOR 4 >= (date, date),
	OPERATOR 5 > (date, date),
	FUNCTION 1 (date, date) date_cmp(date, date),
	FUNCTION 4 (date, date) btequalimage(oid);

CREATE OPERATOR CLASS text_sbtree_ops
DEFAULT FOR TYPE text USING sparse_btree AS
	OPERATOR 1 < (text, text),
	OPERATOR 2 <= (text, text),
	OPERATOR 3 = (text, text),
	OPERATOR 4 >= (text, text),
	OPERATOR 5 > (text, text),
	FUNCTION 1 (text, text) bttextcmp(text, text),
	FUNCTION 4 (text, text) btvarstrequalimage(oid);

-- See the NOTE above the sparse btree operator classes about the planning
-- cost of these operators.
--
-- Default operator classes for the zonemap sparse index. Zonemap entries
-- store min/max per column and only need a comparison function, so one
-- operator class per supported fixed-length type.
CREATE OPERATOR CLASS int2_ops
DEFAULT FOR TYPE int2 USING zonemap AS
	OPERATOR 1 < (int2, int2),
	OPERATOR 2 <= (int2, int2),
	OPERATOR 3 = (int2, int2),
	OPERATOR 4 >= (int2, int2),
	OPERATOR 5 > (int2, int2);

CREATE OPERATOR CLASS int4_ops
DEFAULT FOR TYPE int4 USING zonemap AS
	OPERATOR 1 < (int4, int4),
	OPERATOR 2 <= (int4, int4),
	OPERATOR 3 = (int4, int4),
	OPERATOR 4 >= (int4, int4),
	OPERATOR 5 > (int4, int4);

CREATE OPERATOR CLASS int8_ops
DEFAULT FOR TYPE int8 USING zonemap AS
	OPERATOR 1 < (int8, int8),
	OPERATOR 2 <= (int8, int8),
	OPERATOR 3 = (int8, int8),
	OPERATOR 4 >= (int8, int8),
	OPERATOR 5 > (int8, int8);

CREATE OPERATOR CLASS float4_ops
DEFAULT FOR TYPE float4 USING zonemap AS
	OPERATOR 1 < (float4, float4),
	OPERATOR 2 <= (float4, float4),
	OPERATOR 3 = (float4, float4),
	OPERATOR 4 >= (float4, float4),
	OPERATOR 5 > (float4, float4);

CREATE OPERATOR CLASS float8_ops
DEFAULT FOR TYPE float8 USING zonemap AS
	OPERATOR 1 < (float8, float8),
	OPERATOR 2 <= (float8, float8),
	OPERATOR 3 = (float8, float8),
	OPERATOR 4 >= (float8, float8),
	OPERATOR 5 > (float8, float8);

CREATE OPERATOR CLASS timestamptz_ops
DEFAULT FOR TYPE timestamptz USING zonemap AS
	OPERATOR 1 < (timestamptz, timestamptz),
	OPERATOR 2 <= (timestamptz, timestamptz),
	OPERATOR 3 = (timestamptz, timestamptz),
	OPERATOR 4 >= (timestamptz, timestamptz),
	OPERATOR 5 > (timestamptz, timestamptz);

CREATE OPERATOR CLASS timestamp_ops
DEFAULT FOR TYPE timestamp USING zonemap AS
	OPERATOR 1 < (timestamp, timestamp),
	OPERATOR 2 <= (timestamp, timestamp),
	OPERATOR 3 = (timestamp, timestamp),
	OPERATOR 4 >= (timestamp, timestamp),
	OPERATOR 5 > (timestamp, timestamp);

CREATE OPERATOR CLASS bool_ops
DEFAULT FOR TYPE bool USING zonemap AS
	OPERATOR 1 < (bool, bool),
	OPERATOR 2 <= (bool, bool),
	OPERATOR 3 = (bool, bool),
	OPERATOR 4 >= (bool, bool),
	OPERATOR 5 > (bool, bool);

CREATE OPERATOR CLASS date_ops
DEFAULT FOR TYPE date USING zonemap AS
	OPERATOR 1 < (date, date),
	OPERATOR 2 <= (date, date),
	OPERATOR 3 = (date, date),
	OPERATOR 4 >= (date, date),
	OPERATOR 5 > (date, date);

CREATE OPERATOR CLASS uuid_ops
DEFAULT FOR TYPE uuid USING zonemap AS
	OPERATOR 1 < (uuid, uuid),
	OPERATOR 2 <= (uuid, uuid),
	OPERATOR 3 = (uuid, uuid),
	OPERATOR 4 >= (uuid, uuid),
	OPERATOR 5 > (uuid, uuid);
