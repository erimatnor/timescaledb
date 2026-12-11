/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Decode deltadelta-compressed rows into an Arrow array a chunk of rows at a
 * time. Specialized for each supported data type.
 */

#define FUNCTION_NAME_HELPER(X, Y) X##_##Y
#define FUNCTION_NAME(X, Y) FUNCTION_NAME_HELPER(X, Y)

static void
FUNCTION_NAME(delta_delta_decode_chunk, ELEMENT_TYPE)(ArrowChunkedDecoder *base)
{
	DeltaDeltaChunkedDecoder *decoder = (DeltaDeltaChunkedDecoder *) base;
	ELEMENT_TYPE *restrict values = (ELEMENT_TYPE *) decoder->values;
	const uint32 start = base->n_decoded;
	const uint32 n_total = base->n_total;
	const int n = Min(ARROW_DECODER_CHUNK_ROWS, n_total - start);
	uint64 deltas_zigzag[ARROW_DECODER_CHUNK_ROWS];

	Assert(n > 0);
	Assert(start % 64 == 0);

	/* A set bit in the nulls bitmap is a NULL row */
	const uint64 valid = decoder->has_nulls ? ~simple8brle_bitmap_reader_take(&decoder->nulls, n) &
												  simple8brle_low_bits_mask(n) :
											  simple8brle_low_bits_mask(n);
	const int n_notnull = pg_popcount64(valid);

	simple8brle_value_reader_take(&decoder->deltas, deltas_zigzag, n_notnull);

	/*
	 * As in the bulk decoder, the deltas are computed in the element type,
	 * so that a delta that does not fit the type wraps around.
	 */
	ELEMENT_TYPE current_delta = decoder->current_delta;
	ELEMENT_TYPE current_element = decoder->current_element;

	if (valid == simple8brle_low_bits_mask(n))
	{
		for (int i = 0; i < n; i++)
		{
			current_delta += zig_zag_decode(deltas_zigzag[i]);
			current_element += current_delta;
			values[start + i] = current_element;
		}
	}
	else
	{
		int notnull_index = 0;

		for (int i = 0; i < n; i++)
		{
			if ((valid >> i) & 1)
			{
				current_delta += zig_zag_decode(deltas_zigzag[notnull_index++]);
				current_element += current_delta;
				values[start + i] = current_element;
			}
			else
			{
				values[start + i] = 0;
			}
		}
	}

	decoder->current_delta = current_delta;
	decoder->current_element = current_element;
	decoder->n_notnull_decoded += n_notnull;

	if (decoder->validity != NULL)
	{
		decoder->validity[start / 64] = valid;
	}

	base->n_decoded += n;

	if (base->n_decoded == n_total)
	{
		CheckCompressedData(simple8brle_value_reader_done(&decoder->deltas));
		CheckCompressedData(!decoder->has_nulls || simple8brle_bitmap_reader_done(&decoder->nulls));

		/* The last value in the header must match the last value decoded */
		CheckCompressedData(decoder->n_notnull_decoded == 0 ||
							current_element == (ELEMENT_TYPE) decoder->header->last_value);

		base->array->null_count = n_total - decoder->n_notnull_decoded;
	}
}

static ArrowChunkedDecoder *
FUNCTION_NAME(delta_delta_chunked_decoder_init,
			  ELEMENT_TYPE)(DeltaDeltaChunkedDecoder *decoder, Simple8bRleSerialized *deltas,
							Simple8bRleSerialized *nulls, MemoryContext dest_mctx)
{
	const bool has_nulls = nulls != NULL;
	const uint32 n_total = has_nulls ? nulls->num_elements : deltas->num_elements;

	CheckCompressedData(n_total > 0 && n_total <= GLOBAL_MAX_ROWS_PER_COMPRESSION);
	CheckCompressedData(deltas->num_elements <= n_total);

	/* Same padding as the bulk decoder */
	const uint32 n_total_padded = pad_to_multiple(8, n_total);
	const int buffer_bytes = n_total_padded * sizeof(ELEMENT_TYPE) + 8;

	decoder->values = MemoryContextAlloc(dest_mctx, buffer_bytes);
	memset((char *) decoder->values + n_total * sizeof(ELEMENT_TYPE),
		   0,
		   buffer_bytes - n_total * sizeof(ELEMENT_TYPE));
	decoder->has_nulls = has_nulls;
	decoder->validity = NULL;

	if (has_nulls)
	{
		decoder->validity =
			MemoryContextAllocZero(dest_mctx, sizeof(uint64) * ((n_total + 64 - 1) / 64));
		simple8brle_bitmap_reader_init(&decoder->nulls, nulls);
	}

	simple8brle_value_reader_init(&decoder->deltas, deltas);

	ArrowArray *result = MemoryContextAllocZero(dest_mctx, sizeof(ArrowArray) + sizeof(void *) * 2);
	const void **buffers = (const void **) &result[1];
	buffers[0] = decoder->validity;
	buffers[1] = decoder->values;
	result->n_buffers = 2;
	result->buffers = buffers;
	result->length = n_total;
	result->null_count = -1;

	decoder->base.array = result;
	decoder->base.n_total = n_total;
	decoder->base.n_decoded = 0;
	decoder->base.decode_chunk = FUNCTION_NAME(delta_delta_decode_chunk, ELEMENT_TYPE);
	decoder->base.release = delta_delta_chunked_decoder_release;

	return &decoder->base;
}

#undef FUNCTION_NAME
#undef FUNCTION_NAME_HELPER
