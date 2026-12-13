/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

/*
 * Decompress the entire batch of gorilla-compressed rows into an Arrow array.
 * Specialized for each supported data type.
 */

#include <port.h>
#define FUNCTION_NAME_HELPER(X, Y) X##_##Y
#define FUNCTION_NAME(X, Y) FUNCTION_NAME_HELPER(X, Y)

static ArrowArray *
FUNCTION_NAME(gorilla_decompress_all, ELEMENT_TYPE)(CompressedGorillaData *gorilla_data,
													MemoryContext dest_mctx)
{
	const bool has_nulls = gorilla_data->nulls != NULL;
	const uint32 n_total =
		has_nulls ? gorilla_data->nulls->num_elements : gorilla_data->tag0s->num_elements;
	CheckCompressedData(n_total <= GLOBAL_MAX_ROWS_PER_COMPRESSION);

	/*
	 * Pad the number of elements to multiple of 64 bytes if needed, so that we
	 * can work in 64-byte blocks.
	 */
	const uint32 n_total_padded =
		((n_total * sizeof(ELEMENT_TYPE) + 63) / 64) * 64 / sizeof(ELEMENT_TYPE);
	Assert(n_total_padded >= n_total);

	/*
	 * We need additional padding at the end of buffer, because the code that
	 * converts the elements to postres Datum always reads in 8 bytes.
	 */
	const int buffer_bytes = n_total_padded * sizeof(ELEMENT_TYPE) + 8;
	ELEMENT_TYPE *restrict decompressed_values = MemoryContextAllocZero(dest_mctx, buffer_bytes);

	const uint32 n_notnull = gorilla_data->tag0s->num_elements;
	CheckCompressedData(n_total >= n_notnull);

	/* Unpack the basic compressed data parts. */
	const Simple8bRleBitmap tag0s = simple8brle_bitmap_words(gorilla_data->tag0s);
	const Simple8bRleBitmap tag1s = simple8brle_bitmap_words(gorilla_data->tag1s);

	uint32 num_leading_zeros_padded;
	const uint8 *all_leading_zeros =
		unpack_leading_zeros_array(&gorilla_data->leading_zeros, &num_leading_zeros_padded);

	uint32 num_bit_widths;
	const uint8 *bit_widths =
		simple8brle_decompress_all_uint8(gorilla_data->num_bits_used_per_xor, &num_bit_widths);

	/*
	 * Now decompress the non-null data.
	 *
	 * 1) unpack only the different elements (tag0 = 1) based on the tag1 array.
	 *
	 * 1a) Sanity check: the number of bit widths we have matches the
	 * number of 1s in the tag1s array.
	 */
	CheckCompressedData(simple8brle_bitmap_num_ones(&tag1s) == num_bit_widths);
	CheckCompressedData(simple8brle_bitmap_num_ones(&tag1s) <= num_leading_zeros_padded);

	/*
	 * 1b) Sanity check: the first tag1 must be 1, so that we initialize the bit
	 * widths.
	 */
	CheckCompressedData(simple8brle_bitmap_word_bit(&tag1s, 0) == 1);

	/*
	 * 1c) Sanity check: can't have more different elements than notnull elements.
	 */
	const uint16 n_different = tag1s.num_elements;
	CheckCompressedData(n_different <= n_notnull);

	/*
	 * 1d) Prepare the per-width parts of the decoding: the mask that cuts the
	 * xor out of the bit stream and the shift that puts it back in place.
	 * The bit widths change much less often than the values, so this takes
	 * work out of the loop below. The mask covers both 0 and 64 bits without
	 * a branch.
	 */
	uint64 *restrict xor_masks = palloc(sizeof(uint64) * Max(num_bit_widths, 1));
	uint8 *restrict xor_shifts = palloc(Max(num_bit_widths, 1));
	uint8 max_bit_width = 0;
	for (uint32 i = 0; i < num_bit_widths; i++)
	{
		const uint8 width = bit_widths[i];
		max_bit_width = Max(max_bit_width, width);
		xor_masks[i] = ~(~0ULL << (width & 63)) | -(uint64) ((width >> 6) & 1);

		/*
		 * Truncate the shift here not to cause UB on the corrupt data.
		 */
		xor_shifts[i] = (64 - (width + all_leading_zeros[i])) & 63;
	}
	CheckCompressedData(max_bit_width <= 64);

	/*
	 * 1e) Copy the xors with a zero word of padding, so that we can always
	 * read the word after the one an xor starts in.
	 */
	const uint32 num_xor_words = gorilla_data->xors.buckets.num_elements;
	uint64 *restrict xor_words = palloc(sizeof(uint64) * (num_xor_words + 1));
	if (num_xor_words > 0)
	{
		memcpy(xor_words, gorilla_data->xors.buckets.data, sizeof(uint64) * num_xor_words);
	}
	xor_words[num_xor_words] = 0;

	/*
	 * 1f) Unpack.
	 *
	 * The xors are packed back to back, least significant bit first, so an
	 * xor starts where the previous one ended and can straddle two words.
	 * Rather than stepping a bit array iterator, which branches whenever it
	 * crosses into the next word, track the bit offset and always combine
	 * the two words it touches.
	 *
	 * Each element with tag1 = 1 starts a run of elements that share its bit
	 * width, so we decode run by run with the width, mask and shift in
	 * registers. Within a run, the only dependencies between iterations are
	 * the bit offset and the running xor, a single operation each, so the
	 * CPU can overlap the loads and shifts of successive elements.
	 */
	const uint64 *tag1_words = tag1s.data;
	const uint32 num_tag1_words = (n_different + 63) / 64;
	int32 width_index = -1;
	uint32 bit_offset = 0;
	ELEMENT_TYPE prev = 0;
	uint32 i = 0;
	while (i < n_different)
	{
		/*
		 * Find the next tag1 = 1, which ends the run. The bits past the end of
		 * the bitmap are zero.
		 */
		uint32 run_end = n_different;
		uint32 next = i + 1;
		uint32 next_word = next / 64;
		if (next_word < num_tag1_words)
		{
			uint64 bits = tag1_words[next_word] >> (next % 64);
			if (bits == 0)
			{
				for (next_word++; next_word < num_tag1_words; next_word++)
				{
					bits = tag1_words[next_word];
					if (bits != 0)
					{
						break;
					}
				}
				next = next_word * 64;
			}
			if (bits != 0)
			{
				run_end = Min(next + pg_rightmost_one_pos64(bits), n_different);
			}
		}

		width_index++;
		const uint64 mask = xor_masks[width_index];
		const uint8 shift = xor_shifts[width_index];
		const uint8 width = bit_widths[width_index];

		/*
		 * The run must fit into the xors, so that we can read the words
		 * without bounds checks. The padding word covers the read past the
		 * last one.
		 */
		CheckCompressedData(bit_offset + (uint64) width * (run_end - i) <=
							(uint64) num_xor_words * 64);

		for (; i < run_end; i++)
		{
			const uint32 word = bit_offset / 64;
			const uint32 bit = bit_offset % 64;

			/*
			 * The high word is shifted in two steps, so that it drops out when
			 * the xor starts on a word boundary.
			 */
			const uint64 lo = xor_words[word] >> bit;
			const uint64 hi = (xor_words[word + 1] << 1) << (63 - bit);
			bit_offset += width;

			prev ^= ((lo | hi) & mask) << shift;
			decompressed_values[i] = prev;
		}
	}

	Assert(bit_offset <= num_xor_words * 64);

	/*
	 * 2) Fill out the stretches of repeated elements, encoded with tag0 = 0.
	 *
	 * 2a) Sanity check: number of different elements according to tag0s must be
	 * the same as number of different elements according to tag1s, so that the
	 * current_element doesn't underrun.
	 */
	CheckCompressedData(simple8brle_bitmap_num_ones(&tag0s) == n_different);

	/*
	 * 2b) Sanity check: tag0s[0] == 1 -- the first element of the sequence is
	 * always "different from the previous one".
	 */
	CheckCompressedData(simple8brle_bitmap_word_bit(&tag0s, 0) == 1);

	/*
	 * 2c) Fill the repeated elements, unless all of them are different. Going
	 * backwards, the source index only ever moves left of the destination,
	 * so we never read an element that has been overwritten.
	 */
	if (n_different != n_notnull)
	{
		const uint64 *tag0_words = tag0s.data;
		int32 current_different = n_different - 1;
		for (int i = n_notnull - 1; i >= 0; i--)
		{
			Assert(current_different >= 0 && current_different <= i);
			decompressed_values[i] = decompressed_values[current_different];
			current_different -= (tag0_words[i / 64] >> (i % 64)) & 1;
		}
	}

	uint64 *restrict validity_bitmap = NULL;
	ELEMENT_TYPE last_value = decompressed_values[n_total - 1];
	if (has_nulls)
	{
		/*
		 * We have unpacked the non-null data. Now reshuffle it to account for nulls,
		 * and fill the validity bitmap.
		 */
		const int validity_bitmap_bytes = sizeof(uint64) * ((n_total + 64 - 1) / 64);
		validity_bitmap = MemoryContextAlloc(dest_mctx, validity_bitmap_bytes);

		/*
		 * First, mark all data as valid, we will fill the nulls later if needed.
		 * Note that the validity bitmap size is a multiple of 64 bits. We have to
		 * fill the tail bits with zeros, because the corresponding elements are not
		 * valid.
		 *
		 */
		memset(validity_bitmap, 0xFF, validity_bitmap_bytes);
		if (n_total % 64)
		{
			const uint64 tail_mask = ~0ULL >> (64 - n_total % 64);
			validity_bitmap[n_total / 64] &= tail_mask;
		}

		/*
		 * We have decompressed the data with nulls skipped, reshuffle it
		 * according to the nulls bitmap.
		 */
		const Simple8bRleBitmap nulls = simple8brle_bitmap_decompress(gorilla_data->nulls);
		CheckCompressedData(n_notnull + simple8brle_bitmap_num_ones(&nulls) == n_total);

		int current_notnull_element = n_notnull - 1;
		last_value = decompressed_values[current_notnull_element];

		for (int i = n_total - 1; i >= 0; i--)
		{
			Assert(i >= current_notnull_element);

			if (simple8brle_bitmap_get_at(&nulls, i))
			{
				arrow_set_row_validity(validity_bitmap, i, false);
			}
			else
			{
				Assert(current_notnull_element >= 0);
				decompressed_values[i] = decompressed_values[current_notnull_element];
				current_notnull_element--;
			}
		}

		Assert(current_notnull_element == -1);
	}

	/* the last value in the header must match with the last that we returned */
	CheckCompressedData(last_value == (ELEMENT_TYPE) gorilla_data->header->last_value);

	/* Return the result. */
	ArrowArray *result = MemoryContextAllocZero(dest_mctx, sizeof(ArrowArray) + sizeof(void *) * 2);
	const void **buffers = (const void **) &result[1];
	buffers[0] = validity_bitmap;
	buffers[1] = decompressed_values;
	result->n_buffers = 2;
	result->buffers = buffers;
	result->length = n_total;
	result->null_count = n_total - n_notnull;
	return result;
}

#undef FUNCTION_NAME
#undef FUNCTION_NAME_HELPER
