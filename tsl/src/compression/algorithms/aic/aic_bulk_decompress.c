/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */

#include "aic_bulk_decompress.h"
#include "aic_blocks.h"
#include "aic_internal.h"
#include "compression/algorithms/common/utils.h"
#include "compression/algorithms/common/validity.h"
#include "compression/algorithms/fastlanes/fastlanes_types.h"
#include "compression/compression.h"
#include <guc.h>
#include <port/pg_bitutils.h>
#include <stdint.h>

/* please read the README.md file for more details. */

/* clang-tidy doesn't like the type argument and insists on using
 * parens, but that doesn't compile */
/* NOLINTBEGIN(bugprone-macro-parentheses) */

/*
 * the compressed data has the validity bits (non-null flags) and the values
 * separately. the scatter loop takes the validity bits and puts the values
 * back into the position, where they interleave with the NULL values, as in
 * the original compressed stream.
 *
 * when we have enough values that we can memmove together we use the
 * 'memmove scatter' method instead of going through the bits one by one.
 *
 * the MEMMOVE_SCATTER parameter activates one branch of the function and
 * the other branch will be optimized away.
 */
#define AIC_SCATTER_LOOP(NAME, STY, MEMMOVE_SCATTER)                                               \
	static inline void NAME(uint8 *dest,                                                           \
							const uint64 *validity,                                                \
							size_t total_count,                                                    \
							size_t valid_count)                                                    \
	{                                                                                              \
		STY *data = (STY *) dest;                                                                  \
		int32 last_word = (int32) ((total_count - 1) / 64);                                        \
		uint32 src_end = valid_count;                                                              \
		for (int32 w = last_word; w >= 0; --w)                                                     \
		{                                                                                          \
			uint64 word = validity[w];                                                             \
			uint32 chunk = (w == last_word) ? (total_count - (uint32) w * 64) : 64;                \
			uint32 nbits = (uint32) cm_popcount64(word);                                           \
			uint32 src_start = src_end - nbits;                                                    \
			uint32 dst_start = (uint32) w * 64;                                                    \
			if (nbits == chunk)                                                                    \
			{                                                                                      \
				if (src_start != dst_start)                                                        \
				{                                                                                  \
					memmove(data + dst_start, data + src_start, nbits * sizeof(STY));              \
				}                                                                                  \
			}                                                                                      \
			else if (nbits > 0)                                                                    \
			{                                                                                      \
				if (MEMMOVE_SCATTER)                                                               \
				{                                                                                  \
					uint32 src_idx = src_start + nbits;                                            \
					uint64 bits = word;                                                            \
					while (bits != 0)                                                              \
					{                                                                              \
						int hi = pg_leftmost_one_pos64(bits);                                      \
						uint64 zeros = ~bits & (((uint64) 1 << hi) - 1);                           \
						int lo = (zeros == 0) ? 0 : pg_leftmost_one_pos64(zeros) + 1;              \
						uint32 len = (uint32) (hi - lo + 1);                                       \
						src_idx -= len;                                                            \
						memmove(data + dst_start + (uint32) lo,                                    \
								data + src_idx,                                                    \
								len * sizeof(STY));                                                \
						bits &= (lo == 0) ? 0 : (((uint64) 1 << lo) - 1);                          \
					}                                                                              \
				}                                                                                  \
				else                                                                               \
				{                                                                                  \
					uint32 src_idx = src_start + nbits - 1;                                        \
					uint64 bits = word;                                                            \
					while (bits != 0)                                                              \
					{                                                                              \
						int b = pg_leftmost_one_pos64(bits);                                       \
						data[dst_start + (uint32) b] = data[src_idx--];                            \
						bits ^= ((uint64) 1 << b);                                                 \
					}                                                                              \
				}                                                                                  \
			}                                                                                      \
			src_end = src_start;                                                                   \
		}                                                                                          \
	}

#define AIC_BACKWARD_SCATTER(TY, STY)                                                              \
	AIC_SCATTER_LOOP(aic_backward_scatter_##TY##_bits, STY, 0)                                     \
	AIC_SCATTER_LOOP(aic_backward_scatter_##TY##_runs, STY, 1)                                     \
	static inline void aic_backward_scatter_##TY(uint8 *dest,                                      \
												 const uint64 *validity,                           \
												 size_t total_count,                               \
												 size_t valid_count,                               \
												 bool memmove_scatter)                             \
	{                                                                                              \
		if (memmove_scatter)                                                                       \
			aic_backward_scatter_##TY##_runs(dest, validity, total_count, valid_count);            \
		else                                                                                       \
			aic_backward_scatter_##TY##_bits(dest, validity, total_count, valid_count);            \
	}

AIC_BACKWARD_SCATTER(uint16, int16)
AIC_BACKWARD_SCATTER(uint32, int32)
AIC_BACKWARD_SCATTER(uint64, int64)
#undef AIC_BACKWARD_SCATTER
#undef AIC_SCATTER_LOOP

/* NOLINTEND(bugprone-macro-parentheses) */

extern ArrowArray *
aic_decompress_all(Datum compressed, Oid element_type, MemoryContext dest_mctx)
{
	StringInfoData si = { .data = DatumGetPointer(compressed),
						  .len = VARSIZE(DatumGetPointer(compressed)) };
	AICCompressed *header = (AICCompressed *) consumeCompressedData(&si, sizeof(AICCompressed));

	/* the valid_count has to be a positive value, otherwise the block is either
	 * empty or all NULLs. In that case we use the null compression block, not AIC. */
	CheckCompressedData(header->valid_count > 0);
	CheckCompressedData(header->num_blocks > 0);

	/* calculate the bitwidth of the stored elements */
	fl_elem_width_t T = aic_global_flag_to_elem_width(header->flags);

	/* cross check against supported oids */
	fl_elem_width_t expected_width = aic_oid_to_elem_width_t(element_type);
	CheckCompressedData(expected_width == T);

	/* fill validity bits */
	size_t total_count = header->valid_count + header->null_count;
	size_t validity_size =
		(header->null_count > 0) ? (((header->valid_count + header->null_count + 63) / 64) * 8) : 0;
	uint64 *validity_bitmap =
		(uint64 *) ((header->null_count > 0) ? MemoryContextAlloc(dest_mctx, validity_size) : NULL);
	bool memmove_scatter = false;

	CheckCompressedData(total_count <= GLOBAL_MAX_ROWS_PER_COMPRESSION);

	if (header->null_count > 0)
	{
		size_t n_valid_runs = 0;
		size_t decoded = cm_validity_bitmap_decode(&si,
												   total_count,
												   header->null_count,
												   validity_bitmap,
												   header->flags,
												   &n_valid_runs);

		memmove_scatter = (n_valid_runs * AIC_SCATTER_RUN_THRESHOLD <= header->valid_count);

		/* we either use the RAW format which is a simple array of 'validity' bits,
		 * one per element, _or_ we use the SUMMARY format, which has a high level
		 * summary bitmap that allows us to skip blocks of all 'valid'/'invalid' values.
		 */
		CheckCompressedData(
			(decoded == validity_size && (header->flags & AIC_FLAG_VALIDITY_SUMMARY) == 0) ||
			(decoded < validity_size && (header->flags & AIC_FLAG_VALIDITY_SUMMARY) != 0));
	}

	/* the worst case for the number of blocks is to have alternating DELTA_RLE blocks
	 * of 32 elements each, all other blocks absorb more elements, except the last one */
	CheckCompressedData(header->num_blocks <=
						((GLOBAL_MAX_ROWS_PER_COMPRESSION / AIC_DELTA_RLE_CHECKPOINT) + 1));

	size_t values_to_alloc = (size_t) header->valid_count + header->null_count + 256;
	size_t values_size = (((values_to_alloc * (uint8) T) + 63) / 64) * 8;

	/* Allocate the output buffer for the values and the arrow array in one allocation. */
	size_t arrow_data_size = sizeof(ArrowArray) + sizeof(void *) * 2;
	ArrowArray *array =
		(ArrowArray *) MemoryContextAllocZero(dest_mctx, arrow_data_size + values_size);
	const void **buffers = (const void **) &array[1];
	uint8 *decompressed_values = ((uint8 *) array) + arrow_data_size;
	array->length = total_count;
	array->null_count = header->null_count;
	array->n_buffers = 2;
	array->buffers = buffers;
	array->buffers[0] = validity_bitmap;
	array->buffers[1] = decompressed_values;

	uint64 unaligned_scratch_buffer[AIC_SCRATCH_WORDS];
	uint8 *scratch_buffer =
		(uint8 *) (((uintptr_t) unaligned_scratch_buffer + (FL_MAX_ALIGNMENT - 1)) &
				   ~(uintptr_t) (FL_MAX_ALIGNMENT - 1));

	size_t num_decompressed = aic_decompress_blocks(header->num_blocks,
													&si,
													decompressed_values,
													scratch_buffer,
													header->valid_count,
													T);
	CheckCompressedData(num_decompressed == header->valid_count);

	if (header->null_count > 0)
	{
		switch (T)
		{
			case FL_ELEM_W16:
				aic_backward_scatter_uint16(decompressed_values,
											validity_bitmap,
											total_count,
											header->valid_count,
											memmove_scatter);
				break;
			case FL_ELEM_W32:
				aic_backward_scatter_uint32(decompressed_values,
											validity_bitmap,
											total_count,
											header->valid_count,
											memmove_scatter);
				break;
			case FL_ELEM_W64:
				aic_backward_scatter_uint64(decompressed_values,
											validity_bitmap,
											total_count,
											header->valid_count,
											memmove_scatter);
				break;
			default:
				CheckCompressedData(false);
				break;
		}
	}

	return array;
}

/*
 * Chunked decompression: decode one block per step, so that a reader of the
 * first rows decodes only the blocks that hold them.
 *
 * Without NULLs, blocks are decoded in place into the output buffer, where
 * they follow each other. With NULLs, the valid values are decoded into a
 * separate buffer and scattered forward into their rows as blocks become
 * available. Like in bulk decompression, a block can write up to a full
 * block of values past its end, which the buffers have room for.
 */
typedef struct AICChunkedDecoder
{
	ArrowChunkedDecoder base;
	StringInfoData si; /* Positioned at the next block */
	fl_elem_width_t T;
	uint32 num_blocks;
	uint32 blocks_decoded;
	uint32 valid_count;
	uint32 n_valid_decoded;
	uint8 *values;			/* Output buffer */
	uint8 *packed;			/* Decoded valid values, the same as values without NULLs */
	const uint64 *validity; /* NULL if there are no NULLs */
	uint32 n_scattered;		/* Valid values scattered into rows */
	uint8 *scratch;			/* Allocation of the scratch buffer */
	uint8 *scratch_buffer;	/* Aligned scratch buffer */
} AICChunkedDecoder;

static void
aic_chunked_decoder_release(ArrowChunkedDecoder *base)
{
	AICChunkedDecoder *decoder = (AICChunkedDecoder *) base;

	if (decoder->packed != decoder->values)
	{
		pfree(decoder->packed);
	}

	pfree(decoder->scratch);
	pfree(decoder);
}

static void
aic_decode_chunk(ArrowChunkedDecoder *base)
{
	AICChunkedDecoder *decoder = (AICChunkedDecoder *) base;
	const size_t elem_bytes = (uint8) decoder->T / 8;
	AICBlock block;

	CheckCompressedData(decoder->blocks_decoded < decoder->num_blocks);

	const size_t count = aic_parse_one_block(&block, &decoder->si, decoder->T);

	CheckCompressedData(decoder->n_valid_decoded + count <= decoder->valid_count);
	aic_decompress_one_block(&block,
							 decoder->packed + decoder->n_valid_decoded * elem_bytes,
							 decoder->scratch_buffer,
							 decoder->T);
	decoder->n_valid_decoded += count;
	decoder->blocks_decoded++;

	const bool last_block = decoder->blocks_decoded == decoder->num_blocks;

	if (last_block)
	{
		CheckCompressedData(decoder->n_valid_decoded == decoder->valid_count);
	}

	if (decoder->validity == NULL)
	{
		base->n_decoded = decoder->n_valid_decoded;
	}
	else
	{
		/*
		 * Scatter the new valid values into their rows. A row can be
		 * decoded when it is NULL or its value is decoded, so the rows up to
		 * the next valid row without a decoded value are complete.
		 */
		uint32 row = base->n_decoded;
		uint32 src = decoder->n_scattered;

		while (row < base->n_total)
		{
			if (arrow_row_is_valid(decoder->validity, row))
			{
				if (src == decoder->n_valid_decoded)
				{
					break;
				}

				memcpy(decoder->values + row * elem_bytes,
					   decoder->packed + src * elem_bytes,
					   elem_bytes);
				src++;
			}
			else
			{
				memset(decoder->values + row * elem_bytes, 0, elem_bytes);
			}

			row++;
		}

		decoder->n_scattered = src;
		base->n_decoded = row;
	}

	if (last_block)
	{
		CheckCompressedData(base->n_decoded == base->n_total);
	}
}

bool
aic_chunked_decoder_supports(Oid element_type)
{
	switch (element_type)
	{
		case INT2OID:
		case INT4OID:
		case DATEOID:
		case INT8OID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			return true;
		default:
			return false;
	}
}

ArrowChunkedDecoder *
aic_chunked_decoder_init(Datum compressed, Oid element_type, MemoryContext dest_mctx)
{
	AICChunkedDecoder *decoder = MemoryContextAllocZero(dest_mctx, sizeof(AICChunkedDecoder));
	StringInfo si = &decoder->si;

	si->data = DatumGetPointer(compressed);
	si->len = VARSIZE(DatumGetPointer(compressed));
	si->cursor = 0;

	AICCompressed *header = (AICCompressed *) consumeCompressedData(si, sizeof(AICCompressed));

	CheckCompressedData(header->valid_count > 0);
	CheckCompressedData(header->num_blocks > 0);
	CheckCompressedData(header->num_blocks <=
						((GLOBAL_MAX_ROWS_PER_COMPRESSION / AIC_DELTA_RLE_CHECKPOINT) + 1));

	const fl_elem_width_t T = aic_global_flag_to_elem_width(header->flags);

	CheckCompressedData(aic_oid_to_elem_width_t(element_type) == T);

	const size_t total_count = header->valid_count + header->null_count;

	CheckCompressedData(total_count <= GLOBAL_MAX_ROWS_PER_COMPRESSION);

	/* Same sizes as in bulk decompression, with room for a block past the end */
	const size_t values_to_alloc = total_count + 256;
	const size_t values_size = (((values_to_alloc * (uint8) T) + 63) / 64) * 8;
	uint64 *validity_bitmap = NULL;

	if (header->null_count > 0)
	{
		const size_t validity_size = ((total_count + 63) / 64) * 8;
		size_t n_valid_runs = 0;

		validity_bitmap = MemoryContextAlloc(dest_mctx, validity_size);

		const size_t decoded = cm_validity_bitmap_decode(si,
														 total_count,
														 header->null_count,
														 validity_bitmap,
														 header->flags,
														 &n_valid_runs);

		CheckCompressedData(
			(decoded == validity_size && (header->flags & AIC_FLAG_VALIDITY_SUMMARY) == 0) ||
			(decoded < validity_size && (header->flags & AIC_FLAG_VALIDITY_SUMMARY) != 0));
	}

	decoder->T = T;
	decoder->num_blocks = header->num_blocks;
	decoder->valid_count = header->valid_count;
	decoder->validity = validity_bitmap;
	/* Only the padding needs zeroing: every row is written when decoded */
	const size_t elem_bytes = (uint8) T / 8;
	decoder->values = MemoryContextAlloc(dest_mctx, values_size);
	memset(decoder->values + total_count * elem_bytes, 0, values_size - total_count * elem_bytes);
	decoder->packed =
		validity_bitmap != NULL ? MemoryContextAlloc(dest_mctx, values_size) : decoder->values;

	uint8 *scratch = MemoryContextAlloc(dest_mctx, sizeof(uint64) * AIC_SCRATCH_WORDS);

	decoder->scratch = scratch;
	decoder->scratch_buffer = (uint8 *) (((uintptr_t) scratch + (FL_MAX_ALIGNMENT - 1)) &
										 ~(uintptr_t) (FL_MAX_ALIGNMENT - 1));

	ArrowArray *array = MemoryContextAllocZero(dest_mctx, sizeof(ArrowArray) + sizeof(void *) * 2);
	const void **buffers = (const void **) &array[1];

	buffers[0] = validity_bitmap;
	buffers[1] = decoder->values;
	array->n_buffers = 2;
	array->buffers = buffers;
	array->length = total_count;
	/* The NULL count is known from the header */
	array->null_count = header->null_count;

	decoder->base.array = array;
	decoder->base.n_total = total_count;
	decoder->base.n_decoded = 0;
	decoder->base.decode_chunk = aic_decode_chunk;
	decoder->base.release = aic_chunked_decoder_release;

	return &decoder->base;
}
