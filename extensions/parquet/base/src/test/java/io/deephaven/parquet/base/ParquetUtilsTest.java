//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.parquet.base;

import org.junit.jupiter.api.Test;

import static io.deephaven.parquet.base.ParquetUtils.getPerFileMetadataKey;
import static org.assertj.core.api.Assertions.assertThat;

class ParquetUtilsTest {

    @Test
    void perFileMetadataKeyIsIndependentOfSeparator() {
        final String expected = "deephaven_per_file_Group=g0_Sub=s1_file.parquet";
        assertThat(getPerFileMetadataKey("Group=g0/Sub=s1/file.parquet")).isEqualTo(expected);
        assertThat(getPerFileMetadataKey("Group=g0\\Sub=s1\\file.parquet")).isEqualTo(expected);
        assertThat(getPerFileMetadataKey("Group=g0/Sub=s1\\file.parquet")).isEqualTo(expected);
    }

    @Test
    void perFileMetadataKeyForFileAtRoot() {
        assertThat(getPerFileMetadataKey("file.parquet")).isEqualTo("deephaven_per_file_file.parquet");
    }
}
