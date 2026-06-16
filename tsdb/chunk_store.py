from __future__ import annotations
from dataclasses import dataclass, field
from typing import List, Optional, Tuple
import struct
import io


DEFAULT_CHUNK_DURATION_MS = 2 * 60 * 60 * 1000  # 2小时一个块


class BitWriter:
    def __init__(self):
        self.buffer = bytearray()
        self.current_byte = 0
        self.bits_in_byte = 0

    def write_bit(self, bit: int):
        self.current_byte = (self.current_byte << 1) | (bit & 1)
        self.bits_in_byte += 1
        if self.bits_in_byte == 8:
            self.buffer.append(self.current_byte)
            self.current_byte = 0
            self.bits_in_byte = 0

    def write_bits(self, value: int, num_bits: int):
        for i in range(num_bits - 1, -1, -1):
            self.write_bit((value >> i) & 1)

    def finish(self) -> bytes:
        if self.bits_in_byte > 0:
            self.current_byte <<= (8 - self.bits_in_byte)
            self.buffer.append(self.current_byte)
        return bytes(self.buffer)


class BitReader:
    def __init__(self, data: bytes):
        self.data = data
        self.byte_pos = 0
        self.bit_pos = 0

    def read_bit(self) -> int:
        if self.byte_pos >= len(self.data):
            return 0
        byte = self.data[self.byte_pos]
        bit = (byte >> (7 - self.bit_pos)) & 1
        self.bit_pos += 1
        if self.bit_pos == 8:
            self.bit_pos = 0
            self.byte_pos += 1
        return bit

    def read_bits(self, num_bits: int) -> int:
        value = 0
        for _ in range(num_bits):
            value = (value << 1) | self.read_bit()
        return value

    def has_more(self) -> bool:
        return self.byte_pos < len(self.data) or self.bit_pos < 8


def delta_encode_timestamps(timestamps: List[int]) -> bytes:
    if not timestamps:
        return b''

    writer = BitWriter()
    first_ts = timestamps[0]
    writer.write_bits(first_ts, 64)

    if len(timestamps) == 1:
        return writer.finish()

    prev_delta = timestamps[1] - timestamps[0]
    writer.write_bits(prev_delta, 32)

    for i in range(2, len(timestamps)):
        delta = timestamps[i] - timestamps[i - 1]
        delta_of_delta = delta - prev_delta

        if delta_of_delta == 0:
            writer.write_bit(0)
        elif -63 <= delta_of_delta <= 64:
            writer.write_bits(0b10, 2)
            writer.write_bits(delta_of_delta & 0x7F, 7)
        elif -255 <= delta_of_delta <= 256:
            writer.write_bits(0b110, 3)
            writer.write_bits(delta_of_delta & 0x1FF, 9)
        elif -2047 <= delta_of_delta <= 2048:
            writer.write_bits(0b1110, 4)
            writer.write_bits(delta_of_delta & 0xFFF, 12)
        else:
            writer.write_bits(0b1111, 4)
            writer.write_bits(delta_of_delta & 0xFFFFFFFF, 32)

        prev_delta = delta

    return writer.finish()


def delta_decode_timestamps(data: bytes, count: int) -> List[int]:
    if count == 0 or not data:
        return []

    reader = BitReader(data)
    timestamps = []

    first_ts = reader.read_bits(64)
    timestamps.append(first_ts)

    if count == 1:
        return timestamps

    prev_delta = reader.read_bits(32)
    if prev_delta >= 2**31:
        prev_delta -= 2**32
    second_ts = first_ts + prev_delta
    timestamps.append(second_ts)

    prev_ts = second_ts
    for _ in range(2, count):
        if reader.read_bit() == 0:
            delta_of_delta = 0
        else:
            if reader.read_bit() == 0:
                delta_of_delta = reader.read_bits(7)
                if delta_of_delta & 0x40:
                    delta_of_delta -= 128
            else:
                if reader.read_bit() == 0:
                    delta_of_delta = reader.read_bits(9)
                    if delta_of_delta & 0x100:
                        delta_of_delta -= 512
                else:
                    if reader.read_bit() == 0:
                        delta_of_delta = reader.read_bits(12)
                        if delta_of_delta & 0x800:
                            delta_of_delta -= 4096
                    else:
                        delta_of_delta = reader.read_bits(32)
                        if delta_of_delta & 0x80000000:
                            delta_of_delta -= 2**32

        delta = prev_delta + delta_of_delta
        ts = prev_ts + delta
        timestamps.append(ts)
        prev_delta = delta
        prev_ts = ts

    return timestamps


def xor_encode_values(values: List[float]) -> bytes:
    if not values:
        return b''

    writer = BitWriter()
    first_val = struct.unpack('!Q', struct.pack('!d', values[0]))[0]
    writer.write_bits(first_val, 64)

    if len(values) == 1:
        return writer.finish()

    prev_val = first_val
    prev_leading_zeros = 0xFF
    prev_trailing_zeros = 0

    for i in range(1, len(values)):
        cur_val = struct.unpack('!Q', struct.pack('!d', values[i]))[0]
        xor_val = cur_val ^ prev_val

        if xor_val == 0:
            writer.write_bit(0)
        else:
            writer.write_bit(1)

            leading_zeros = 64 - (xor_val.bit_length())
            trailing_zeros = (xor_val & -xor_val).bit_length() - 1 if xor_val != 0 else 0

            if leading_zeros == prev_leading_zeros and trailing_zeros == prev_trailing_zeros:
                writer.write_bit(0)
                meaningful_bits = 64 - leading_zeros - trailing_zeros
                xor_shifted = xor_val >> trailing_zeros
                writer.write_bits(xor_shifted, meaningful_bits)
            else:
                writer.write_bit(1)
                writer.write_bits(leading_zeros, 6)
                meaningful_bits = 64 - leading_zeros - trailing_zeros
                writer.write_bits(meaningful_bits - 1, 6)
                xor_shifted = xor_val >> trailing_zeros
                writer.write_bits(xor_shifted, meaningful_bits)
                prev_leading_zeros = leading_zeros
                prev_trailing_zeros = trailing_zeros

        prev_val = cur_val

    return writer.finish()


def xor_decode_values(data: bytes, count: int) -> List[float]:
    if count == 0 or not data:
        return []

    reader = BitReader(data)
    values = []

    first_val_bits = reader.read_bits(64)
    first_val = struct.unpack('!d', struct.pack('!Q', first_val_bits))[0]
    values.append(first_val)

    if count == 1:
        return values

    prev_val = first_val_bits
    prev_leading_zeros = 0xFF
    prev_trailing_zeros = 0

    for _ in range(1, count):
        if reader.read_bit() == 0:
            xor_val = 0
        else:
            if reader.read_bit() == 0:
                meaningful_bits = 64 - prev_leading_zeros - prev_trailing_zeros
                xor_shifted = reader.read_bits(meaningful_bits)
                xor_val = xor_shifted << prev_trailing_zeros
            else:
                leading_zeros = reader.read_bits(6)
                meaningful_bits = reader.read_bits(6) + 1
                xor_shifted = reader.read_bits(meaningful_bits)
                trailing_zeros = 64 - leading_zeros - meaningful_bits
                xor_val = xor_shifted << trailing_zeros
                prev_leading_zeros = leading_zeros
                prev_trailing_zeros = trailing_zeros

        cur_val = prev_val ^ xor_val
        cur_val_float = struct.unpack('!d', struct.pack('!Q', cur_val))[0]
        values.append(cur_val_float)
        prev_val = cur_val

    return values


@dataclass
class Chunk:
    start_time: int
    end_time: int = 0
    num_points: int = 0
    timestamps_data: bytes = b''
    values_data: bytes = b''
    _timestamps_cache: Optional[List[int]] = field(default=None, repr=False)
    _values_cache: Optional[List[float]] = field(default=None, repr=False)

    def append_points(self, timestamps: List[int], values: List[float]):
        assert len(timestamps) == len(values)
        if not timestamps:
            return

        if self.num_points == 0:
            self.start_time = timestamps[0]

        self.end_time = timestamps[-1]
        self.num_points += len(timestamps)
        self._timestamps_cache = None
        self._values_cache = None

        existing_ts = self._decode_timestamps() if self.timestamps_data else []
        existing_vals = self._decode_values() if self.values_data else []

        all_ts = existing_ts + timestamps
        all_vals = existing_vals + values

        self.timestamps_data = delta_encode_timestamps(all_ts)
        self.values_data = xor_encode_values(all_vals)

    def _decode_timestamps(self) -> List[int]:
        if self._timestamps_cache is not None:
            return self._timestamps_cache
        self._timestamps_cache = delta_decode_timestamps(self.timestamps_data, self.num_points)
        return self._timestamps_cache

    def _decode_values(self) -> List[float]:
        if self._values_cache is not None:
            return self._values_cache
        self._values_cache = xor_decode_values(self.values_data, self.num_points)
        return self._values_cache

    def get_points_in_range(self, start: int, end: int) -> Tuple[List[int], List[float]]:
        timestamps = self._decode_timestamps()
        values = self._decode_values()

        result_ts = []
        result_vals = []
        for i, ts in enumerate(timestamps):
            if start <= ts <= end:
                result_ts.append(ts)
                result_vals.append(values[i])
            elif ts > end:
                break

        return result_ts, result_vals

    def size_bytes(self) -> int:
        return len(self.timestamps_data) + len(self.values_data)

    def contains(self, ts: int) -> bool:
        return self.start_time <= ts <= self.end_time

    def overlaps(self, start: int, end: int) -> bool:
        return self.start_time <= end and self.end_time >= start


class ChunkedSeries:
    def __init__(self, chunk_duration_ms: int = DEFAULT_CHUNK_DURATION_MS):
        self.chunk_duration_ms = chunk_duration_ms
        self.chunks: List[Chunk] = []
        self._current_chunk: Optional[Chunk] = None

    def _get_chunk_index(self, timestamp: int) -> int:
        return timestamp // self.chunk_duration_ms

    def _get_chunk_start(self, chunk_index: int) -> int:
        return chunk_index * self.chunk_duration_ms

    def write(self, timestamp: int, value: float):
        chunk_idx = self._get_chunk_index(timestamp)

        if self._current_chunk is None or self._get_chunk_index(self._current_chunk.start_time) != chunk_idx:
            self._current_chunk = Chunk(start_time=self._get_chunk_start(chunk_idx))
            self.chunks.append(self._current_chunk)
            self.chunks.sort(key=lambda c: c.start_time)

        self._current_chunk.append_points([timestamp], [value])

    def write_batch(self, timestamps: List[int], values: List[float]):
        assert len(timestamps) == len(values)
        if not timestamps:
            return

        chunks_map: dict[int, Tuple[List[int], List[float]]] = {}
        for ts, val in zip(timestamps, values):
            idx = self._get_chunk_index(ts)
            if idx not in chunks_map:
                chunks_map[idx] = ([], [])
            chunks_map[idx][0].append(ts)
            chunks_map[idx][1].append(val)

        for chunk_idx, (ts_list, val_list) in sorted(chunks_map.items()):
            chunk_start = self._get_chunk_start(chunk_idx)
            existing_chunk = None
            for c in self.chunks:
                if self._get_chunk_index(c.start_time) == chunk_idx:
                    existing_chunk = c
                    break

            if existing_chunk is None:
                new_chunk = Chunk(start_time=chunk_start)
                new_chunk.append_points(ts_list, val_list)
                self.chunks.append(new_chunk)
                self.chunks.sort(key=lambda c: c.start_time)
            else:
                existing_chunk.append_points(ts_list, val_list)

        if self.chunks:
            last_chunk = self.chunks[-1]
            self._current_chunk = last_chunk

    def read_range(self, start: int, end: int) -> Tuple[List[int], List[float]]:
        result_ts = []
        result_vals = []

        for chunk in self.chunks:
            if chunk.overlaps(start, end):
                ts, vals = chunk.get_points_in_range(start, end)
                result_ts.extend(ts)
                result_vals.extend(vals)

        return result_ts, result_vals

    def total_points(self) -> int:
        return sum(c.num_points for c in self.chunks)

    def size_bytes(self) -> int:
        return sum(c.size_bytes() for c in self.chunks)

    def chunk_count(self) -> int:
        return len(self.chunks)

    def get_chunks_in_range(self, start: int, end: int) -> List[Chunk]:
        return [c for c in self.chunks if c.overlaps(start, end)]
