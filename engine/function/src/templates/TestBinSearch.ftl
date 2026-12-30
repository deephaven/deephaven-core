<#--
  Copyright (c) 2016-2024 Deephaven Data Labs and Patent Pending
-->

package io.deephaven.function;

import org.junit.Test;
import io.deephaven.vector.*;

import static io.deephaven.util.QueryConstants.*;
import static io.deephaven.base.testing.Asserts.assertEquals;
import static org.junit.Assert.*;
import static io.deephaven.function.BinSearch.*;

/**
 * Test BinSearch.
 */
@SuppressWarnings({"RedundantCast", "RedundantArrayCreation"})
public class TestBinSearch {

    //////////////////////////// Object ////////////////////////////

    @Test
    public void testGenericBinSearchIndex() {
        Short[] data = {1,3,4};
        assertEquals(NULL_INT, binSearchIndex((ObjectVector<Short>)null, (short) 0, BinSearchAlgo.BS_ANY));
        assertEquals(0, binSearchIndex(new ObjectVectorDirect<Short>(data), (short)0, BinSearchAlgo.BS_ANY));
        assertEquals(0, binSearchIndex(new ObjectVectorDirect<Short>(data), (short)1, BinSearchAlgo.BS_ANY));
        assertEquals(1, binSearchIndex(new ObjectVectorDirect<Short>(data), (short)2, BinSearchAlgo.BS_ANY));
        assertEquals(1, binSearchIndex(new ObjectVectorDirect<Short>(data), (short)3, BinSearchAlgo.BS_ANY));
        assertEquals(2, binSearchIndex(new ObjectVectorDirect<Short>(data), (short)4, BinSearchAlgo.BS_ANY));
        assertEquals(3, binSearchIndex(new ObjectVectorDirect<Short>(data), (short)5, BinSearchAlgo.BS_ANY));

        assertEquals(NULL_INT, binSearchIndex((Short[])null, (short) 0, BinSearchAlgo.BS_ANY));
        assertEquals(0, binSearchIndex(data, (short)0, BinSearchAlgo.BS_ANY));
        assertEquals(0, binSearchIndex(data, (short)1, BinSearchAlgo.BS_ANY));
        assertEquals(1, binSearchIndex(data, (short)2, BinSearchAlgo.BS_ANY));
        assertEquals(1, binSearchIndex(data, (short)3, BinSearchAlgo.BS_ANY));
        assertEquals(2, binSearchIndex(data, (short)4, BinSearchAlgo.BS_ANY));
        assertEquals(3, binSearchIndex(data, (short)5, BinSearchAlgo.BS_ANY));
    }

    @Test
    public void testGenericRawBinSearchIndex() {
        assertEquals(NULL_INT, rawBinSearchIndex((ObjectVector<Short>)null, (short) 0, BinSearchAlgo.BS_ANY));
        assertEquals(NULL_INT, rawBinSearchIndex((ObjectVector<Short>)null, (short) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(NULL_INT, rawBinSearchIndex((ObjectVector<Short>)null, (short) 0, BinSearchAlgo.BS_LOWEST));

        Short[] empty = {};
        assertEquals(-1, rawBinSearchIndex(new ObjectVectorDirect<Short>(empty), (short) 0, BinSearchAlgo.BS_ANY));
        assertEquals(-1, rawBinSearchIndex(new ObjectVectorDirect<Short>(empty), (short) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-1, rawBinSearchIndex(new ObjectVectorDirect<Short>(empty), (short) 0, BinSearchAlgo.BS_LOWEST));

        Short[] one = {11};
        assertEquals(-1, rawBinSearchIndex(new ObjectVectorDirect<Short>(one), (short) 0, BinSearchAlgo.BS_ANY));
        assertEquals(-1, rawBinSearchIndex(new ObjectVectorDirect<Short>(one), (short) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-1, rawBinSearchIndex(new ObjectVectorDirect<Short>(one), (short) 0, BinSearchAlgo.BS_LOWEST));

        assertEquals(-2, rawBinSearchIndex(new ObjectVectorDirect<Short>(one), (short) 12, BinSearchAlgo.BS_ANY));
        assertEquals(-2, rawBinSearchIndex(new ObjectVectorDirect<Short>(one), (short) 12, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-2, rawBinSearchIndex(new ObjectVectorDirect<Short>(one), (short) 12, BinSearchAlgo.BS_LOWEST));

        assertEquals(0, rawBinSearchIndex(new ObjectVectorDirect<Short>(one), (short) 11, BinSearchAlgo.BS_ANY));
        assertEquals(0, rawBinSearchIndex(new ObjectVectorDirect<Short>(one), (short) 11, BinSearchAlgo.BS_HIGHEST));
        assertEquals(0, rawBinSearchIndex(new ObjectVectorDirect<Short>(one), (short) 11, BinSearchAlgo.BS_LOWEST));


        Short[] v = {1, 2, 2, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 5, 10, 10, 10, 10, 10, 11, 11, 11, 11, 11, 15, 20, 20, 25, 25};

        rawBinSearchIndex((ObjectVector<Short>)null, (short) 0, null);

        assertEquals(-1, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 0, BinSearchAlgo.BS_ANY));
        assertEquals(-1, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-1, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 0, BinSearchAlgo.BS_LOWEST));

        assertEquals(-v.length - 1, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 26, BinSearchAlgo.BS_ANY));
        assertEquals(-v.length - 1, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 26, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-v.length - 1, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 26, BinSearchAlgo.BS_LOWEST));

        assertEquals(0, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 1, BinSearchAlgo.BS_ANY));
        assertEquals(0, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 1, BinSearchAlgo.BS_HIGHEST));
        assertEquals(0, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 1, BinSearchAlgo.BS_LOWEST));

        assertEquals(2, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 2, BinSearchAlgo.BS_HIGHEST));
        assertEquals(1, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 2, BinSearchAlgo.BS_LOWEST));

        assertEquals(5, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 3, BinSearchAlgo.BS_HIGHEST));
        assertEquals(3, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 3, BinSearchAlgo.BS_LOWEST));

        assertEquals(9, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 4, BinSearchAlgo.BS_HIGHEST));
        assertEquals(6, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 4, BinSearchAlgo.BS_LOWEST));

        assertEquals(14, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 5, BinSearchAlgo.BS_HIGHEST));
        assertEquals(10, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 5, BinSearchAlgo.BS_LOWEST));

        assertEquals(-16, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 7, BinSearchAlgo.BS_ANY));
        assertEquals(-16, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 7, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-16, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 7, BinSearchAlgo.BS_LOWEST));

        assertEquals(19, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 10, BinSearchAlgo.BS_HIGHEST));
        assertEquals(15, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 10, BinSearchAlgo.BS_LOWEST));

        assertEquals(24, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 11, BinSearchAlgo.BS_HIGHEST));
        assertEquals(20, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 11, BinSearchAlgo.BS_LOWEST));

        assertEquals(25, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 15, BinSearchAlgo.BS_ANY));
        assertEquals(25, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 15, BinSearchAlgo.BS_HIGHEST));
        assertEquals(25, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 15, BinSearchAlgo.BS_LOWEST));

        assertEquals(29, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 25, BinSearchAlgo.BS_HIGHEST));
        assertEquals(28, rawBinSearchIndex(new ObjectVectorDirect<Short>(v), (short) 25, BinSearchAlgo.BS_LOWEST));

        rawBinSearchIndex((Short[])null, (short) 0, null);

        assertEquals(-1, rawBinSearchIndex(v, (short) 0, BinSearchAlgo.BS_ANY));
        assertEquals(-1, rawBinSearchIndex(v, (short) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-1, rawBinSearchIndex(v, (short) 0, BinSearchAlgo.BS_LOWEST));

        assertEquals(-v.length - 1, rawBinSearchIndex(v, (short) 26, BinSearchAlgo.BS_ANY));
        assertEquals(-v.length - 1, rawBinSearchIndex(v, (short) 26, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-v.length - 1, rawBinSearchIndex(v, (short) 26, BinSearchAlgo.BS_LOWEST));

        assertEquals(0, rawBinSearchIndex(v, (short) 1, BinSearchAlgo.BS_ANY));
        assertEquals(0, rawBinSearchIndex(v, (short) 1, BinSearchAlgo.BS_HIGHEST));
        assertEquals(0, rawBinSearchIndex(v, (short) 1, BinSearchAlgo.BS_LOWEST));

        assertEquals(2, rawBinSearchIndex(v, (short) 2, BinSearchAlgo.BS_HIGHEST));
        assertEquals(1, rawBinSearchIndex(v, (short) 2, BinSearchAlgo.BS_LOWEST));

        assertEquals(5, rawBinSearchIndex(v, (short) 3, BinSearchAlgo.BS_HIGHEST));
        assertEquals(3, rawBinSearchIndex(v, (short) 3, BinSearchAlgo.BS_LOWEST));

        assertEquals(9, rawBinSearchIndex(v, (short) 4, BinSearchAlgo.BS_HIGHEST));
        assertEquals(6, rawBinSearchIndex(v, (short) 4, BinSearchAlgo.BS_LOWEST));

        assertEquals(14, rawBinSearchIndex(v, (short) 5, BinSearchAlgo.BS_HIGHEST));
        assertEquals(10, rawBinSearchIndex(v, (short) 5, BinSearchAlgo.BS_LOWEST));

        assertEquals(-16, rawBinSearchIndex(v, (short) 7, BinSearchAlgo.BS_ANY));
        assertEquals(-16, rawBinSearchIndex(v, (short) 7, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-16, rawBinSearchIndex(v, (short) 7, BinSearchAlgo.BS_LOWEST));

        assertEquals(19, rawBinSearchIndex(v, (short) 10, BinSearchAlgo.BS_HIGHEST));
        assertEquals(15, rawBinSearchIndex(v, (short) 10, BinSearchAlgo.BS_LOWEST));

        assertEquals(24, rawBinSearchIndex(v, (short) 11, BinSearchAlgo.BS_HIGHEST));
        assertEquals(20, rawBinSearchIndex(v, (short) 11, BinSearchAlgo.BS_LOWEST));

        assertEquals(25, rawBinSearchIndex(v, (short) 15, BinSearchAlgo.BS_ANY));
        assertEquals(25, rawBinSearchIndex(v, (short) 15, BinSearchAlgo.BS_HIGHEST));
        assertEquals(25, rawBinSearchIndex(v, (short) 15, BinSearchAlgo.BS_LOWEST));

        assertEquals(29, rawBinSearchIndex(v, (short) 25, BinSearchAlgo.BS_HIGHEST));
        assertEquals(28, rawBinSearchIndex(v, (short) 25, BinSearchAlgo.BS_LOWEST));
    }


    <#list primitiveTypes as pt>

    @Test
    public void test${pt.boxed}BinSearchIndex() {
        assertEquals(NULL_INT, binSearchIndex((${pt.primitive}[]) null, (${pt.primitive}) 0, BinSearchAlgo.BS_ANY));
        assertEquals(0, binSearchIndex(new ${pt.primitive}[]{1,3,4}, (${pt.primitive})0, BinSearchAlgo.BS_ANY));
        assertEquals(0, binSearchIndex(new ${pt.primitive}[]{1,3,4}, (${pt.primitive})1, BinSearchAlgo.BS_ANY));
        assertEquals(1, binSearchIndex(new ${pt.primitive}[]{1,3,4}, (${pt.primitive})2, BinSearchAlgo.BS_ANY));
        assertEquals(1, binSearchIndex(new ${pt.primitive}[]{1,3,4}, (${pt.primitive})3, BinSearchAlgo.BS_ANY));
        assertEquals(2, binSearchIndex(new ${pt.primitive}[]{1,3,4}, (${pt.primitive})4, BinSearchAlgo.BS_ANY));
        assertEquals(3, binSearchIndex(new ${pt.primitive}[]{1,3,4}, (${pt.primitive})5, BinSearchAlgo.BS_ANY));

        assertEquals(NULL_INT, binSearchIndex((${pt.vector}) null, (${pt.primitive}) 0, BinSearchAlgo.BS_ANY));
        assertEquals(0, binSearchIndex(new ${pt.vectorDirect}(new ${pt.primitive}[]{1,3,4}), (${pt.primitive})0, BinSearchAlgo.BS_ANY));
        assertEquals(0, binSearchIndex(new ${pt.vectorDirect}(new ${pt.primitive}[]{1,3,4}), (${pt.primitive})1, BinSearchAlgo.BS_ANY));
        assertEquals(1, binSearchIndex(new ${pt.vectorDirect}(new ${pt.primitive}[]{1,3,4}), (${pt.primitive})2, BinSearchAlgo.BS_ANY));
        assertEquals(1, binSearchIndex(new ${pt.vectorDirect}(new ${pt.primitive}[]{1,3,4}), (${pt.primitive})3, BinSearchAlgo.BS_ANY));
        assertEquals(2, binSearchIndex(new ${pt.vectorDirect}(new ${pt.primitive}[]{1,3,4}), (${pt.primitive})4, BinSearchAlgo.BS_ANY));
        assertEquals(3, binSearchIndex(new ${pt.vectorDirect}(new ${pt.primitive}[]{1,3,4}), (${pt.primitive})5, BinSearchAlgo.BS_ANY));
    }

    @Test
    public void test${pt.boxed}RawBinSearchIndex() {
        assertEquals(NULL_INT, rawBinSearchIndex((${pt.vector})null, (${pt.primitive}) 0, BinSearchAlgo.BS_ANY));
        assertEquals(NULL_INT, rawBinSearchIndex((${pt.vector})null, (${pt.primitive}) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(NULL_INT, rawBinSearchIndex((${pt.vector})null, (${pt.primitive}) 0, BinSearchAlgo.BS_LOWEST));

        ${pt.primitive}[] empty = {};
        assertEquals(-1, rawBinSearchIndex(new ${pt.vectorDirect}(empty), (${pt.primitive}) 0, BinSearchAlgo.BS_ANY));
        assertEquals(-1, rawBinSearchIndex(new ${pt.vectorDirect}(empty), (${pt.primitive}) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-1, rawBinSearchIndex(new ${pt.vectorDirect}(empty), (${pt.primitive}) 0, BinSearchAlgo.BS_LOWEST));

        ${pt.primitive}[] one = {11};
        assertEquals(-1, rawBinSearchIndex(new ${pt.vectorDirect}(one), (${pt.primitive}) 0, BinSearchAlgo.BS_ANY));
        assertEquals(-1, rawBinSearchIndex(new ${pt.vectorDirect}(one), (${pt.primitive}) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-1, rawBinSearchIndex(new ${pt.vectorDirect}(one), (${pt.primitive}) 0, BinSearchAlgo.BS_LOWEST));

        assertEquals(-2, rawBinSearchIndex(new ${pt.vectorDirect}(one), (${pt.primitive}) 12, BinSearchAlgo.BS_ANY));
        assertEquals(-2, rawBinSearchIndex(new ${pt.vectorDirect}(one), (${pt.primitive}) 12, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-2, rawBinSearchIndex(new ${pt.vectorDirect}(one), (${pt.primitive}) 12, BinSearchAlgo.BS_LOWEST));

        assertEquals(0, rawBinSearchIndex(new ${pt.vectorDirect}(one), (${pt.primitive}) 11, BinSearchAlgo.BS_ANY));
        assertEquals(0, rawBinSearchIndex(new ${pt.vectorDirect}(one), (${pt.primitive}) 11, BinSearchAlgo.BS_HIGHEST));
        assertEquals(0, rawBinSearchIndex(new ${pt.vectorDirect}(one), (${pt.primitive}) 11, BinSearchAlgo.BS_LOWEST));


        ${pt.primitive}[] v = {1, 2, 2, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 5, 10, 10, 10, 10, 10, 11, 11, 11, 11, 11, 15, 20, 20, 25, 25};

        rawBinSearchIndex((${pt.vector})null, (${pt.primitive}) 0, null);

        assertEquals(-1, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 0, BinSearchAlgo.BS_ANY));
        assertEquals(-1, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-1, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 0, BinSearchAlgo.BS_LOWEST));

        assertEquals(-v.length - 1, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 26, BinSearchAlgo.BS_ANY));
        assertEquals(-v.length - 1, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 26, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-v.length - 1, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 26, BinSearchAlgo.BS_LOWEST));

        assertEquals(0, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 1, BinSearchAlgo.BS_ANY));
        assertEquals(0, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 1, BinSearchAlgo.BS_HIGHEST));
        assertEquals(0, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 1, BinSearchAlgo.BS_LOWEST));

        assertEquals(2, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 2, BinSearchAlgo.BS_HIGHEST));
        assertEquals(1, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 2, BinSearchAlgo.BS_LOWEST));

        assertEquals(5, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 3, BinSearchAlgo.BS_HIGHEST));
        assertEquals(3, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 3, BinSearchAlgo.BS_LOWEST));

        assertEquals(9, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 4, BinSearchAlgo.BS_HIGHEST));
        assertEquals(6, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 4, BinSearchAlgo.BS_LOWEST));

        assertEquals(14, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 5, BinSearchAlgo.BS_HIGHEST));
        assertEquals(10, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 5, BinSearchAlgo.BS_LOWEST));

        assertEquals(-16, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 7, BinSearchAlgo.BS_ANY));
        assertEquals(-16, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 7, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-16, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 7, BinSearchAlgo.BS_LOWEST));

        assertEquals(19, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 10, BinSearchAlgo.BS_HIGHEST));
        assertEquals(15, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 10, BinSearchAlgo.BS_LOWEST));

        assertEquals(24, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 11, BinSearchAlgo.BS_HIGHEST));
        assertEquals(20, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 11, BinSearchAlgo.BS_LOWEST));

        assertEquals(25, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 15, BinSearchAlgo.BS_ANY));
        assertEquals(25, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 15, BinSearchAlgo.BS_HIGHEST));
        assertEquals(25, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 15, BinSearchAlgo.BS_LOWEST));

        assertEquals(29, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 25, BinSearchAlgo.BS_HIGHEST));
        assertEquals(28, rawBinSearchIndex(new ${pt.vectorDirect}(v), (${pt.primitive}) 25, BinSearchAlgo.BS_LOWEST));

        /////

        assertEquals(NULL_INT, rawBinSearchIndex((${pt.primitive}[]) null, (${pt.primitive}) 0, BinSearchAlgo.BS_ANY));
        assertEquals(NULL_INT, rawBinSearchIndex((${pt.primitive}[])null, (${pt.primitive}) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(NULL_INT, rawBinSearchIndex((${pt.primitive}[])null, (${pt.primitive}) 0, BinSearchAlgo.BS_LOWEST));

        assertEquals(-1, rawBinSearchIndex(empty, (${pt.primitive}) 0, BinSearchAlgo.BS_ANY));
        assertEquals(-1, rawBinSearchIndex(empty, (${pt.primitive}) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-1, rawBinSearchIndex(empty, (${pt.primitive}) 0, BinSearchAlgo.BS_LOWEST));

        assertEquals(-1, rawBinSearchIndex(one, (${pt.primitive}) 0, BinSearchAlgo.BS_ANY));
        assertEquals(-1, rawBinSearchIndex(one, (${pt.primitive}) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-1, rawBinSearchIndex(one, (${pt.primitive}) 0, BinSearchAlgo.BS_LOWEST));

        assertEquals(-2, rawBinSearchIndex(one, (${pt.primitive}) 12, BinSearchAlgo.BS_ANY));
        assertEquals(-2, rawBinSearchIndex(one, (${pt.primitive}) 12, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-2, rawBinSearchIndex(one, (${pt.primitive}) 12, BinSearchAlgo.BS_LOWEST));

        assertEquals(0, rawBinSearchIndex(one, (${pt.primitive}) 11, BinSearchAlgo.BS_ANY));
        assertEquals(0, rawBinSearchIndex(one, (${pt.primitive}) 11, BinSearchAlgo.BS_HIGHEST));
        assertEquals(0, rawBinSearchIndex(one, (${pt.primitive}) 11, BinSearchAlgo.BS_LOWEST));


        rawBinSearchIndex((${pt.primitive}[])null, (${pt.primitive}) 0, null);

        assertEquals(-1, rawBinSearchIndex(v, (${pt.primitive}) 0, BinSearchAlgo.BS_ANY));
        assertEquals(-1, rawBinSearchIndex(v, (${pt.primitive}) 0, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-1, rawBinSearchIndex(v, (${pt.primitive}) 0, BinSearchAlgo.BS_LOWEST));

        assertEquals(-v.length - 1, rawBinSearchIndex(v, (${pt.primitive}) 26, BinSearchAlgo.BS_ANY));
        assertEquals(-v.length - 1, rawBinSearchIndex(v, (${pt.primitive}) 26, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-v.length - 1, rawBinSearchIndex(v, (${pt.primitive}) 26, BinSearchAlgo.BS_LOWEST));

        assertEquals(0, rawBinSearchIndex(v, (${pt.primitive}) 1, BinSearchAlgo.BS_ANY));
        assertEquals(0, rawBinSearchIndex(v, (${pt.primitive}) 1, BinSearchAlgo.BS_HIGHEST));
        assertEquals(0, rawBinSearchIndex(v, (${pt.primitive}) 1, BinSearchAlgo.BS_LOWEST));

        assertEquals(2, rawBinSearchIndex(v, (${pt.primitive}) 2, BinSearchAlgo.BS_HIGHEST));
        assertEquals(1, rawBinSearchIndex(v, (${pt.primitive}) 2, BinSearchAlgo.BS_LOWEST));

        assertEquals(5, rawBinSearchIndex(v, (${pt.primitive}) 3, BinSearchAlgo.BS_HIGHEST));
        assertEquals(3, rawBinSearchIndex(v, (${pt.primitive}) 3, BinSearchAlgo.BS_LOWEST));

        assertEquals(9, rawBinSearchIndex(v, (${pt.primitive}) 4, BinSearchAlgo.BS_HIGHEST));
        assertEquals(6, rawBinSearchIndex(v, (${pt.primitive}) 4, BinSearchAlgo.BS_LOWEST));

        assertEquals(14, rawBinSearchIndex(v, (${pt.primitive}) 5, BinSearchAlgo.BS_HIGHEST));
        assertEquals(10, rawBinSearchIndex(v, (${pt.primitive}) 5, BinSearchAlgo.BS_LOWEST));

        assertEquals(-16, rawBinSearchIndex(v, (${pt.primitive}) 7, BinSearchAlgo.BS_ANY));
        assertEquals(-16, rawBinSearchIndex(v, (${pt.primitive}) 7, BinSearchAlgo.BS_HIGHEST));
        assertEquals(-16, rawBinSearchIndex(v, (${pt.primitive}) 7, BinSearchAlgo.BS_LOWEST));

        assertEquals(19, rawBinSearchIndex(v, (${pt.primitive}) 10, BinSearchAlgo.BS_HIGHEST));
        assertEquals(15, rawBinSearchIndex(v, (${pt.primitive}) 10, BinSearchAlgo.BS_LOWEST));

        assertEquals(24, rawBinSearchIndex(v, (${pt.primitive}) 11, BinSearchAlgo.BS_HIGHEST));
        assertEquals(20, rawBinSearchIndex(v, (${pt.primitive}) 11, BinSearchAlgo.BS_LOWEST));

        assertEquals(25, rawBinSearchIndex(v, (${pt.primitive}) 15, BinSearchAlgo.BS_ANY));
        assertEquals(25, rawBinSearchIndex(v, (${pt.primitive}) 15, BinSearchAlgo.BS_HIGHEST));
        assertEquals(25, rawBinSearchIndex(v, (${pt.primitive}) 15, BinSearchAlgo.BS_LOWEST));

        assertEquals(29, rawBinSearchIndex(v, (${pt.primitive}) 25, BinSearchAlgo.BS_HIGHEST));
        assertEquals(28, rawBinSearchIndex(v, (${pt.primitive}) 25, BinSearchAlgo.BS_LOWEST));
    }

    <#if pt.valueType.isFloat>
    private static void check${pt.boxed}RawBinSearchIndex(int expectedLowest, int expectedHighest, ${pt.primitive}[] values, ${pt.primitive} key) {
        assertEquals(expectedLowest, rawBinSearchIndex(values, key, BinSearchAlgo.BS_LOWEST));
        assertEquals(expectedHighest, rawBinSearchIndex(values, key, BinSearchAlgo.BS_HIGHEST));
        final int any = rawBinSearchIndex(values, key, BinSearchAlgo.BS_ANY);
        assertTrue("any=" + any, expectedLowest <= any && any <= expectedHighest);

        final ${pt.vector} vector = new ${pt.vectorDirect}(values);
        assertEquals(expectedLowest, rawBinSearchIndex(vector, key, BinSearchAlgo.BS_LOWEST));
        assertEquals(expectedHighest, rawBinSearchIndex(vector, key, BinSearchAlgo.BS_HIGHEST));
        assertEquals(any, rawBinSearchIndex(vector, key, BinSearchAlgo.BS_ANY));

        for (final BinSearchAlgo algo : BinSearchAlgo.values()) {
            final int raw = rawBinSearchIndex(values, key, algo);
            final int expected = raw < 0 ? -raw - 1 : raw;
            assertEquals(expected, binSearchIndex(values, key, algo));
            assertEquals(expected, binSearchIndex(vector, key, algo));
        }
    }

    @Test(timeout = 10_000)
    public void test${pt.boxed}BinSearchIndexNaN() {
        final ${pt.primitive} nan = ${pt.boxed}.NaN;
        final ${pt.primitive} posInf = ${pt.boxed}.POSITIVE_INFINITY;
        final ${pt.primitive} negInf = ${pt.boxed}.NEGATIVE_INFINITY;

        // NaN key, no NaN values
        check${pt.boxed}RawBinSearchIndex(-1, -1, new ${pt.primitive}[]{}, nan);
        check${pt.boxed}RawBinSearchIndex(-2, -2, new ${pt.primitive}[]{1}, nan);
        check${pt.boxed}RawBinSearchIndex(-4, -4, new ${pt.primitive}[]{1, 2, 3}, nan);
        check${pt.boxed}RawBinSearchIndex(-4, -4, new ${pt.primitive}[]{1, 2, posInf}, nan);

        // NaN values, other keys
        check${pt.boxed}RawBinSearchIndex(-1, -1, new ${pt.primitive}[]{nan}, 5);
        check${pt.boxed}RawBinSearchIndex(-4, -4, new ${pt.primitive}[]{1, 2, 3, nan}, 5);
        check${pt.boxed}RawBinSearchIndex(-4, -4, new ${pt.primitive}[]{1, 2, 3, nan}, posInf);
        check${pt.boxed}RawBinSearchIndex(-1, -1, new ${pt.primitive}[]{1, 2, 3, nan}, negInf);
        check${pt.boxed}RawBinSearchIndex(3, 3, new ${pt.primitive}[]{1, 2, 3, posInf, nan, nan}, posInf);
        check${pt.boxed}RawBinSearchIndex(1, 2, new ${pt.primitive}[]{1, 2, 2, nan, nan, nan, nan, nan}, 2);

        // NaN key and NaN values
        check${pt.boxed}RawBinSearchIndex(0, 0, new ${pt.primitive}[]{nan}, nan);
        check${pt.boxed}RawBinSearchIndex(0, 2, new ${pt.primitive}[]{nan, nan, nan}, nan);
        check${pt.boxed}RawBinSearchIndex(3, 3, new ${pt.primitive}[]{1, 2, 3, nan}, nan);
        check${pt.boxed}RawBinSearchIndex(4, 6, new ${pt.primitive}[]{1, 2, 3, posInf, nan, nan, nan}, nan);

        // Every split of numbers and NaNs, over the output of sort
        for (int size = 0; size <= 20; ++size) {
            for (int nanCount = 0; nanCount <= size; ++nanCount) {
                final int numberCount = size - nanCount;
                final ${pt.primitive}[] values = new ${pt.primitive}[size];
                for (int ii = 0; ii < size; ++ii) {
                    values[ii] = ii < nanCount ? nan : 2 * (ii - nanCount);
                }
                final ${pt.primitive}[] sorted = Sort.sort(values);
                for (int ii = 0; ii < numberCount; ++ii) {
                    check${pt.boxed}RawBinSearchIndex(ii, ii, sorted, 2 * ii);
                    check${pt.boxed}RawBinSearchIndex(-ii - 1, -ii - 1, sorted, 2 * ii - 1);
                }
                check${pt.boxed}RawBinSearchIndex(-numberCount - 1, -numberCount - 1, sorted, posInf);
                if (nanCount == 0) {
                    check${pt.boxed}RawBinSearchIndex(-size - 1, -size - 1, sorted, nan);
                } else {
                    check${pt.boxed}RawBinSearchIndex(numberCount, size - 1, sorted, nan);
                }
            }
        }
    }

    @Test
    public void test${pt.boxed}BinSearchIndexSignedZero() {
        final ${pt.primitive} posZero = (${pt.primitive}) 0.0;
        final ${pt.primitive} negZero = (${pt.primitive}) -0.0;
        final ${pt.primitive}[] values = {-1, negZero, posZero, 1};
        check${pt.boxed}RawBinSearchIndex(1, 2, values, posZero);
        check${pt.boxed}RawBinSearchIndex(1, 2, values, negZero);
    }

    </#if>
    </#list>
}
