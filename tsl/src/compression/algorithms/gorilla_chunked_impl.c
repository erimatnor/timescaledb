/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Decode gorilla-compressed rows into an Arrow array a chunk of rows at a
 * time. Specialized for each supported data type.
 *
 * The bulk decoder unpacks the tag bitmaps, leading zeros and bit widths of
 * the whole segment before it decodes any value. Here, every stream is read
 * forward only as far as the decoded rows need, so the cost is proportional
 * to the number of decoded rows.
 */

#define FUNCTION_NAME_HELPER(X, Y) X##_##Y
#define FUNCTION_NAME(X, Y) FUNCTION_NAME_HELPER(X, Y)

static void
FUNCTION_NAME(gorilla_decode_chunk, ELEMENT_TYPE)(ArrowChunkedDecoder *base)
{
	GorillaChunkedDecoder *decoder = (GorillaChunkedDecoder *) base;
	ELEMENT_TYPE *restrict values = (ELEMENT_TYPE *) decoder->values;
	const uint32 start = base->n_decoded;
	const uint32 n_total = base->n_total;
	const int n = Min(ARROW_DECODER_CHUNK_ROWS, n_total - start);

	Assert(n > 0);
	Assert(start % 64 == 0);

	/* A set bit in the nulls bitmap is a NULL row */
	const uint64 valid = decoder->has_nulls ? ~simple8brle_bitmap_reader_take(&decoder->nulls, n) &
												  simple8brle_low_bits_mask(n) :
											  simple8brle_low_bits_mask(n);
	const int n_notnull = pg_popcount64(valid);

	/* A set tag0 is a value different from the previous one ... */
	const uint64 tag0s = simple8brle_bitmap_reader_take(&decoder->tag0s, n_notnull);

	/* ... and a set tag1 says that the bit widths of its xor change */
	const uint64 tag1s = simple8brle_bitmap_reader_take(&decoder->tag1s, pg_popcount64(tag0s));

	uint64 prev = decoder->prev;
	uint8 leading_zeros = decoder->leading_zeros;
	uint8 xor_bits = decoder->xor_bits;
	int notnull_index = 0;
	int different_index = 0;

	for (int i = 0; i < n; i++)
	{
		if (!((valid >> i) & 1))
		{
			values[start + i] = 0;
			continue;
		}

		if ((tag0s >> notnull_index) & 1)
		{
			if ((tag1s >> different_index) & 1)
			{
				leading_zeros =
					bit_array_iter_next(&decoder->leading_zeros_iterator, BITS_PER_LEADING_ZEROS);
				xor_bits = simple8brle_value_reader_next(&decoder->bit_widths);
				CheckCompressedData(leading_zeros <= 64 && xor_bits <= 64);
			}

			different_index++;

			/*
			 * More than 64 significant bits don't make sense, and zero
			 * significant bits would be a repeated value, which has tag0 = 0.
			 * This also catches a first value without bit widths.
			 */
			CheckCompressedData(xor_bits + leading_zeros > 0 && xor_bits + leading_zeros <= 64);

			const uint64 xor = bit_array_iter_next(&decoder->xors_iterator, xor_bits);
			prev ^= xor << ((64 - (xor_bits + leading_zeros)) & 63);
		}
		else
		{
			/* The first value must be different from the (missing) previous */
			CheckCompressedData(decoder->n_notnull_decoded + notnull_index > 0);
		}

		notnull_index++;
		values[start + i] = (ELEMENT_TYPE) prev;
	}

	decoder->prev = prev;
	decoder->leading_zeros = leading_zeros;
	decoder->xor_bits = xor_bits;
	decoder->n_notnull_decoded += n_notnull;

	if (decoder->validity != NULL)
	{
		decoder->validity[start / 64] = valid;
	}

	base->n_decoded += n;

	if (base->n_decoded == n_total)
	{
		/* All streams must be consumed exactly */
		CheckCompressedData(simple8brle_bitmap_reader_done(&decoder->tag0s));
		CheckCompressedData(simple8brle_bitmap_reader_done(&decoder->tag1s));
		CheckCompressedData(simple8brle_value_reader_done(&decoder->bit_widths));
		CheckCompressedData(!decoder->has_nulls || simple8brle_bitmap_reader_done(&decoder->nulls));

		/* The last value in the header must match the last value decoded */
		CheckCompressedData(decoder->n_notnull_decoded == 0 ||
							(ELEMENT_TYPE) prev ==
								(ELEMENT_TYPE) decoder->gorilla_data.header->last_value);

		base->array->null_count = n_total - decoder->n_notnull_decoded;
	}
}

static ArrowChunkedDecoder *
FUNCTION_NAME(gorilla_chunked_decoder_init, ELEMENT_TYPE)(GorillaChunkedDecoder *decoder,
														  MemoryContext dest_mctx)
{
	CompressedGorillaData *gorilla_data = &decoder->gorilla_data;
	const bool has_nulls = gorilla_data->nulls != NULL;
	const uint32 n_total =
		has_nulls ? gorilla_data->nulls->num_elements : gorilla_data->tag0s->num_elements;

	CheckCompressedData(n_total > 0 && n_total <= GLOBAL_MAX_ROWS_PER_COMPRESSION);
	CheckCompressedData(gorilla_data->tag0s->num_elements <= n_total);

	/* Same padding as the bulk decoder: whole 64-byte blocks and 8 more bytes */
	const uint32 n_total_padded =
		((n_total * sizeof(ELEMENT_TYPE) + 63) / 64) * 64 / sizeof(ELEMENT_TYPE);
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
		simple8brle_bitmap_reader_init(&decoder->nulls, gorilla_data->nulls);
		CheckCompressedData(gorilla_data->nulls->num_elements == n_total);
	}

	simple8brle_bitmap_reader_init(&decoder->tag0s, gorilla_data->tag0s);
	simple8brle_bitmap_reader_init(&decoder->tag1s, gorilla_data->tag1s);
	simple8brle_value_reader_init(&decoder->bit_widths, gorilla_data->num_bits_used_per_xor);
	bit_array_iterator_init(&decoder->leading_zeros_iterator, &gorilla_data->leading_zeros);
	bit_array_iterator_init(&decoder->xors_iterator, &gorilla_data->xors);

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
	decoder->base.decode_chunk = FUNCTION_NAME(gorilla_decode_chunk, ELEMENT_TYPE);
	decoder->base.release = gorilla_chunked_decoder_release;

	return &decoder->base;
}

#undef FUNCTION_NAME
#undef FUNCTION_NAME_HELPER
