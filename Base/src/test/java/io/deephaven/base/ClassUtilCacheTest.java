//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.base;

import org.junit.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Verifies that names from untrusted input cannot grow {@link ClassUtil}'s lookup cache without bound, and that
 * removing generic parameters from a name takes linear time.
 */
public class ClassUtilCacheTest {

    @Test
    public void failedLookupsAreNotCached() {
        final int before = ClassUtil.cachedNameCount();
        for (int ii = 0; ii < 1_000; ++ii) {
            final String name = "io.deephaven.base.NoSuchClass" + ii;
            try {
                ClassUtil.lookupClass(name);
                fail("Expected " + name + " not to resolve");
            } catch (final ClassNotFoundException expected) {
            }
        }
        assertEquals("names that fail to resolve must not be cached", before, ClassUtil.cachedNameCount());
    }

    @Test
    public void genericParametersShareOneCacheEntry() throws ClassNotFoundException {
        assertSame(ClassUtilCacheTest.class, ClassUtil.lookupClass(ClassUtilCacheTest.class.getName()));
        final int before = ClassUtil.cachedNameCount();
        for (int ii = 0; ii < 1_000; ++ii) {
            assertSame(ClassUtilCacheTest.class,
                    ClassUtil.lookupClass(ClassUtilCacheTest.class.getName() + "<T" + ii + ">"));
        }
        assertEquals("names that differ only in generic parameters must share a cache entry", before,
                ClassUtil.cachedNameCount());
    }

    @Test
    public void whitespaceVariantsShareOneCacheEntry() throws ClassNotFoundException {
        assertSame(String.class, ClassUtil.lookupClass("java.lang.String"));
        final int before = ClassUtil.cachedNameCount();
        for (int ii = 1; ii <= 1_000; ++ii) {
            // commons-lang3 resolves each of these spellings to String
            assertSame(String.class, ClassUtil.lookupClass(" ".repeat(ii) + "java.lang. String\t"));
        }
        assertSame(String.class, ClassUtil.lookupClass("java.lang.String < T >"));
        assertEquals("names that differ only in whitespace must share a cache entry", before,
                ClassUtil.cachedNameCount());
    }

    @Test
    public void removeGenerics() {
        assertEquals("java.util.Map", ClassUtil.removeGenerics("java.util.Map"));
        assertEquals("java.util.Map", ClassUtil.removeGenerics("java.util.Map<K, V>"));
        assertEquals("java.util.Map[]", ClassUtil.removeGenerics("java.util.Map<K, java.util.List<V>>[]"));
        assertEquals("[Ljava.util.Map;", ClassUtil.removeGenerics("[Ljava.util.Map<K, V>;"));
        // a '>' with no '<' before it is not a generic parameter list
        assertEquals("a>b<c", ClassUtil.removeGenerics("a>b<c"));
        assertEquals("ab<c", ClassUtil.removeGenerics("a<x>b<c"));
    }

    @Test(timeout = 10_000)
    public void manyOpeningBracketsTakeLinearTime() {
        // a backtracking "<.*>" takes quadratic time over this name, which has no '>'
        final String name = "java.lang.String" + "<".repeat(1_000_000);
        assertEquals(name, ClassUtil.removeGenerics(name));
        try {
            ClassUtil.lookupClass(name);
            fail("Expected an unbalanced name not to resolve");
        } catch (final ClassNotFoundException expected) {
        }
    }

    @Test
    public void lookupStillResolvesGenericNames() throws ClassNotFoundException {
        assertSame(Map.Entry[].class, ClassUtil.lookupClass("java.util.Map$Entry<String, String>[]"));
        assertTrue(ClassUtil.cachedNameCount() > 0);
    }

    private static void assertFailsWithoutALookup(final String name, final String messagePart) {
        final int before = ClassUtil.cachedNameCount();
        try {
            ClassUtil.lookupClass(name);
            fail("Expected a name of " + name.length() + " characters not to resolve");
        } catch (final ClassNotFoundException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains(messagePart));
        }
        assertEquals(before, ClassUtil.cachedNameCount());
    }

    @Test(timeout = 10_000)
    public void nameWithTooManyDotsFailsWithoutALookup() {
        // commons-lang3 asks the class loader about one spelling for each '.', and the class loader keeps each
        // spelling: looking this name up takes over a minute and leaves two gigabytes that are never released
        final String name = "z" + ".a".repeat(32_767);
        assertEquals(65_535, name.length());
        assertFailsWithoutALookup(name, "is longer than the " + ClassUtil.MAX_NAME_LENGTH + " characters");
        // short enough, but with one '.' more than a lookup accepts
        assertFailsWithoutALookup("z" + ".a".repeat(ClassUtil.MAX_NAME_DOTS + 1),
                "holds more than the " + ClassUtil.MAX_NAME_DOTS);
    }

    @Test
    public void nameLongerThanTheLimitFailsWithoutALookup() {
        assertFailsWithoutALookup("x".repeat(ClassUtil.MAX_NAME_LENGTH + 1),
                "is longer than the " + ClassUtil.MAX_NAME_LENGTH + " characters");
    }

    @Test
    public void nameAtTheLimitsIsLookedUp() {
        // neither limit is exceeded, so the failure is the class loader's, not a limit's
        final String name = "z" + ".a".repeat(ClassUtil.MAX_NAME_DOTS) + "x".repeat(ClassUtil.MAX_NAME_LENGTH
                - 1 - 2 * ClassUtil.MAX_NAME_DOTS);
        assertEquals(ClassUtil.MAX_NAME_LENGTH, name.length());
        try {
            ClassUtil.lookupClass(name);
            fail("Expected " + name + " not to resolve");
        } catch (final ClassNotFoundException expected) {
            assertFalse(expected.getMessage(), expected.getMessage().contains("that a lookup accepts"));
        }
    }

    @Test
    public void genericParametersDoNotCountAgainstTheLimits() throws ClassNotFoundException {
        // the name is over both limits until the generic parameters are removed
        final String parameter = "java.util.Map<java.lang.String, java.lang.Integer>";
        final String name = "java.util.List<" + String.join(", ", Collections.nCopies(40, parameter)) + ">";
        assertTrue(name.length() > ClassUtil.MAX_NAME_LENGTH);
        assertSame(List.class, ClassUtil.lookupClass(name));
    }

    @Test
    public void emptyNameFails() {
        for (final String name : new String[] {"", "  ", "<T>"}) {
            try {
                ClassUtil.lookupClass(name);
                fail("Expected an empty name not to resolve");
            } catch (final ClassNotFoundException expected) {
            }
        }
    }
}
