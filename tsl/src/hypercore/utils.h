/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

#include <postgres.h>

extern void hypercore_set_am(const RangeVar *rv, const char *amname);
extern void hypercore_set_compressed_autovacuum_reloption(Oid relid, bool enabled);
struct CompressionSettings;

extern void hypercore_drop_replaced_chunk_indexes(Oid relid, bool to_hypercore);
extern void columnar_drop_replaced_chunk_indexes(Oid relid, bool to_columnar,
												 const struct CompressionSettings *settings);
extern void hypercore_create_missing_chunk_indexes(Oid relid);
