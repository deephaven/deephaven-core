//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.parquet.base.materializers;

import io.deephaven.parquet.base.PageMaterializer;
import io.deephaven.parquet.base.PageMaterializerFactory;
import org.apache.parquet.column.values.ValuesReader;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

public class FloatMaterializer implements PageMaterializer {

    public static final PageMaterializerFactory FACTORY = new PageMaterializerFactory() {
        @Override
        public PageMaterializer makeMaterializerWithNulls(ValuesReader dataReader, Object nullValue, int numValues) {
            return new FloatMaterializer(dataReader, (float) nullValue, numValues);
        }

        @Override
        public PageMaterializer makeMaterializerNonNull(ValuesReader dataReader, int numValues) {
            return new FloatMaterializer(dataReader, numValues);
        }
    };

    public static float convertValue(float value) {
        return value;
    }

    private final ValuesReader dataReader;
    /** {@link #dataReader} when the page is PLAIN-encoded. */
    @Nullable
    private final PlainFloatValuesReader plainReader;

    private final float nullValue;
    private final float[] data;

    private FloatMaterializer(ValuesReader dataReader, int numValues) {
        this(dataReader, 0, numValues);
    }

    private FloatMaterializer(ValuesReader dataReader, float nullValue, int numValues) {
        this.dataReader = dataReader;
        this.plainReader = dataReader instanceof PlainFloatValuesReader plain ? plain : null;
        this.nullValue = nullValue;
        this.data = new float[numValues];
    }

    @Override
    public void fillNulls(int startIndex, int endIndex) {
        Arrays.fill(data, startIndex, endIndex, nullValue);
    }

    @Override
    public void fillValues(int startIndex, int endIndex) {
        if (plainReader != null) {
            plainReader.readFloats(data, startIndex, endIndex - startIndex);
            return;
        }
        for (int ii = startIndex; ii < endIndex; ii++) {
            data[ii] = convertValue(dataReader.readFloat());
        }
    }

    @Override
    public Object fillAll() {
        fillValues(0, data.length);
        return data;
    }

    @Override
    public Object data() {
        return data;
    }
}
