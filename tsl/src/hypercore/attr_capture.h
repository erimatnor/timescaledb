/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#pragma once

#include <nodes/execnodes.h>

extern void _attr_capture_init(void);
extern void tsl_attr_capture_planstate(PlanState *planstate, List *rtable);
