/*
 * This file and its contents are licensed under the Timescale License.
 * Please see the included NOTICE for copyright information and
 * LICENSE-TIMESCALE for a copy of the license.
 */
#pragma once

/*
 * Forward readers of simple8b RLE streams that return elements in batches,
 * for decoders that decompress a few rows at a time.
 *
 * Unlike the bulk decompression functions, the readers do not unpack the
 * whole stream up front, so the cost of a read is proportional to the
 * number of elements read. Unlike the decompression iterator, they return
 * many elements per call.
 */

#include <postgres.h>

#include "simple8b_rle.h"

static pg_attribute_always_inline uint64
simple8brle_low_bits_mask(int n)
{
	Assert(n >= 0 && n <= 64);
	return n == 64 ? ~0ULL : ((1ULL << n) - 1);
}

static pg_attribute_always_inline uint8
simple8brle_block_selector(const Simple8bRleSerialized *compressed, uint32 block_index)
{
	const uint32 selector_slot = block_index / SIMPLE8B_SELECTORS_PER_SELECTOR_SLOT;
	const uint32 selector_pos_in_slot = block_index % SIMPLE8B_SELECTORS_PER_SELECTOR_SLOT;
	const uint8 selector_shift = selector_pos_in_slot * SIMPLE8B_BITS_PER_SELECTOR;

	return (compressed->slots[selector_slot] >> selector_shift) & 0xF;
}

/*
 * A reader of a bitmap: a stream of one-bit elements.
 */
typedef struct Simple8bRleBitmapReader
{
	const Simple8bRleSerialized *compressed;
	const uint64 *blocks;
	uint32 num_blocks;
	uint32 block_index;	 /* Next block to load */
	uint32 num_elements; /* Elements in the stream */
	uint32 consumed;	 /* Elements returned */
	uint64 word;		 /* Remaining bits of a bit-packed block, or the RLE value */
	uint32 left;		 /* Elements left in the current block */
	bool rle;
} Simple8bRleBitmapReader;

static inline void
simple8brle_bitmap_reader_init(Simple8bRleBitmapReader *reader,
							   const Simple8bRleSerialized *compressed)
{
	CheckCompressedData(compressed->num_elements <= GLOBAL_MAX_ROWS_PER_COMPRESSION);
	CheckCompressedData(compressed->num_blocks <= GLOBAL_MAX_ROWS_PER_COMPRESSION);

	*reader = (Simple8bRleBitmapReader){
		.compressed = compressed,
		.blocks = compressed->slots + SIMPLE8B_NUM_SELECTORS_FOR_NBLOCKS(compressed->num_blocks),
		.num_blocks = compressed->num_blocks,
		.num_elements = compressed->num_elements,
	};
}

static pg_attribute_always_inline void
simple8brle_bitmap_reader_load(Simple8bRleBitmapReader *reader)
{
	CheckCompressedData(reader->block_index < reader->num_blocks);

	const uint8 selector = simple8brle_block_selector(reader->compressed, reader->block_index);
	const uint64 block_data = reader->blocks[reader->block_index];

	reader->block_index++;

	if (simple8brle_selector_is_rle(selector))
	{
		const uint32 count = simple8brle_rledata_repeatcount(block_data);

		CheckCompressedData(count > 0 && count <= GLOBAL_MAX_ROWS_PER_COMPRESSION);
		reader->rle = true;
		reader->word = simple8brle_rledata_value(block_data) & 1;
		reader->left = count;
	}
	else
	{
		/* A bit-packed block of a bitmap always has 64 one-bit elements */
		CheckCompressedData(selector == 1);
		reader->rle = false;
		reader->word = block_data;
		reader->left = 64;
	}
}

/*
 * Return the next n elements, 0 <= n <= 64, as the low bits of a word: bit i
 * is the i-th element.
 */
static pg_attribute_always_inline uint64
simple8brle_bitmap_reader_take(Simple8bRleBitmapReader *reader, int n)
{
	uint64 result = 0;
	int filled = 0;

	Assert(n >= 0 && n <= 64);
	CheckCompressedData(reader->consumed + n <= reader->num_elements);
	reader->consumed += n;

	while (filled < n)
	{
		if (reader->left == 0)
		{
			simple8brle_bitmap_reader_load(reader);
		}

		const int m = Min((uint32) (n - filled), reader->left);
		const uint64 mask = simple8brle_low_bits_mask(m);

		if (reader->rle)
		{
			result |= (reader->word ? mask : 0) << filled;
		}
		else
		{
			result |= (reader->word & mask) << filled;
			reader->word = m == 64 ? 0 : reader->word >> m;
		}

		reader->left -= m;
		filled += m;
	}

	return result;
}

static pg_attribute_always_inline bool
simple8brle_bitmap_reader_done(const Simple8bRleBitmapReader *reader)
{
	return reader->consumed == reader->num_elements;
}

/*
 * A reader of a stream of integers, which decodes one block at a time.
 */
typedef struct Simple8bRleValueReader
{
	const Simple8bRleSerialized *compressed;
	const uint64 *blocks;
	uint32 num_blocks;
	uint32 block_index;
	uint32 num_elements;
	uint32 consumed;
	uint32 pos;		   /* Next element of the decoded block */
	uint32 len;		   /* Elements in the decoded block */
	uint32 rle_left;   /* Elements left in an RLE block */
	uint64 rle_value;  /* Value of an RLE block */
	uint64 buffer[64]; /* Decoded bit-packed block */
} Simple8bRleValueReader;

static inline void
simple8brle_value_reader_init(Simple8bRleValueReader *reader,
							  const Simple8bRleSerialized *compressed)
{
	CheckCompressedData(compressed->num_elements <= GLOBAL_MAX_ROWS_PER_COMPRESSION);
	CheckCompressedData(compressed->num_blocks <= GLOBAL_MAX_ROWS_PER_COMPRESSION);

	reader->compressed = compressed;
	reader->blocks = compressed->slots + SIMPLE8B_NUM_SELECTORS_FOR_NBLOCKS(compressed->num_blocks);
	reader->num_blocks = compressed->num_blocks;
	reader->block_index = 0;
	reader->num_elements = compressed->num_elements;
	reader->consumed = 0;
	reader->pos = 0;
	reader->len = 0;
	reader->rle_left = 0;
	reader->rle_value = 0;
}

static pg_attribute_always_inline void
simple8brle_value_reader_load(Simple8bRleValueReader *reader)
{
	CheckCompressedData(reader->block_index < reader->num_blocks);

	const uint8 selector = simple8brle_block_selector(reader->compressed, reader->block_index);
	const uint64 block_data = reader->blocks[reader->block_index];

	reader->block_index++;
	CheckCompressedData(selector != 0);

	if (simple8brle_selector_is_rle(selector))
	{
		const uint32 count = simple8brle_rledata_repeatcount(block_data);

		CheckCompressedData(count > 0 && count <= GLOBAL_MAX_ROWS_PER_COMPRESSION);
		reader->rle_value = simple8brle_rledata_value(block_data);
		reader->rle_left = count;
	}
	else
	{
		const uint32 bits = SIMPLE8B_BIT_LENGTH[selector];
		const uint32 count = SIMPLE8B_NUM_ELEMENTS[selector];
		const uint64 mask = simple8brle_low_bits_mask(bits);

		for (uint32 i = 0; i < count; i++)
		{
			reader->buffer[i] = (block_data >> (i * bits)) & mask;
		}

		reader->pos = 0;
		reader->len = count;
	}
}

/*
 * Copy the next n elements to out.
 */
static pg_attribute_always_inline void
simple8brle_value_reader_take(Simple8bRleValueReader *reader, uint64 *restrict out, uint32 n)
{
	CheckCompressedData(reader->consumed + n <= reader->num_elements);
	reader->consumed += n;

	while (n > 0)
	{
		if (reader->rle_left > 0)
		{
			const uint32 m = Min(n, reader->rle_left);

			for (uint32 i = 0; i < m; i++)
			{
				out[i] = reader->rle_value;
			}

			reader->rle_left -= m;
			out += m;
			n -= m;
		}
		else if (reader->pos < reader->len)
		{
			const uint32 m = Min(n, reader->len - reader->pos);

			memcpy(out, &reader->buffer[reader->pos], sizeof(uint64) * m);
			reader->pos += m;
			out += m;
			n -= m;
		}
		else
		{
			simple8brle_value_reader_load(reader);
		}
	}
}

static pg_attribute_always_inline uint64
simple8brle_value_reader_next(Simple8bRleValueReader *reader)
{
	uint64 value;

	simple8brle_value_reader_take(reader, &value, 1);
	return value;
}

static pg_attribute_always_inline bool
simple8brle_value_reader_done(const Simple8bRleValueReader *reader)
{
	return reader->consumed == reader->num_elements;
}
