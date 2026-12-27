"""Writes ReferenceParquetV2Pages_<codec>.parquet for ParquetTableReadWriteTest.testReadParquetV2PagesPerCodec.

pyarrow stores a V2 page's data section uncompressed (`is_compressed=false`) when the codec doesn't shrink it. With a
codec, `compressible` and `keysCompressible` are compressed and the other columns are not. Run with pyarrow 27.0.0,
from this directory: another version may choose differently which sections to store uncompressed, and the test would
then stop covering them.
"""

import pyarrow as pa
import pyarrow.parquet as pq

n = 1000


def scramble(i):
    v = (i * 2654435761) & 0xFFFFFFFF
    return v - (1 << 32) if v >= (1 << 31) else v


table = pa.table({
    "incompressible": pa.array([scramble(i) for i in range(n)], pa.int32()),
    "compressible": pa.array([i % 3 for i in range(n)], pa.int64()),
    "allNull": pa.array([None] * n, pa.int32()),
    "allNullDict": pa.array([None] * n, pa.int32()),
    "keysIncompressible": pa.array([str(scramble(i) % 509) for i in range(n)], pa.string()),
    "keysCompressible": pa.array([str(i % 3) for i in range(n)], pa.string()),
    "keysAllNull": pa.array([None] * n, pa.string()),
})
for codec in ["none", "snappy", "gzip", "zstd", "lz4"]:
    pq.write_table(table, f"ReferenceParquetV2Pages_{codec}.parquet",
                   data_page_version="2.0", compression=codec,
                   use_dictionary=["allNullDict", "keysIncompressible", "keysCompressible", "keysAllNull"])
