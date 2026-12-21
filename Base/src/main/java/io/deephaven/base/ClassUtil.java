//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.base;

import org.apache.commons.lang3.ClassUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class ClassUtil {

    public static <T> Class<T> generify(Class c) {
        return c;
    }

    /**
     * Classes found so far, keyed by name with whitespace and any generic parameters removed. Only classes that were
     * found are cached, so the cache holds at most one entry for each spelling of a class that has been loaded. Names
     * that came from untrusted input, such as Arrow schema metadata, cannot grow the cache with names that fail to
     * resolve or that differ only in their whitespace or generic parameters; commons-lang3 ignores whitespace as it
     * looks a name up.
     */
    private static final Map<String, Class<?>> classMap = new ConcurrentHashMap<>();

    /**
     * The longest name that {@link #lookupClass} looks up, in characters, counted after whitespace and generic
     * parameters are removed. A longer name fails without a lookup.
     */
    static final int MAX_NAME_LENGTH = 512;

    /**
     * The most {@code '.'} characters in a name that {@link #lookupClass} looks up, counted after whitespace and
     * generic parameters are removed. A name with more fails without a lookup.
     * <p>
     * commons-lang3 cannot tell the {@code '.'} before a nested class from the {@code '.'} after a package, so a lookup
     * that fails asks the class loader about one more spelling of the name for each {@code '.'}, and a class loader
     * keeps every name that the class loader is asked about, found or not. Without the two limits, one failed lookup of
     * a name from untrusted input costs a class path search, and a retained copy of the name, for each {@code '.'} in a
     * name of up to 65,535 characters.
     */
    static final int MAX_NAME_DOTS = 32;

    /**
     * Removes generic parameters from a type name, so that commons-lang3 can look the type up. Everything from the
     * first {@code '<'} to the last {@code '>'} is removed, so that both kinds of array notation are retained.
     * <p>
     * The removal scans the name twice, in linear time; a regular expression such as {@code <.*>} would backtrack in
     * quadratic time over a name with many {@code '<'} characters and no {@code '>'}.
     */
    static String removeGenerics(final String typeName) {
        final int first = typeName.indexOf('<');
        if (first < 0) {
            return typeName;
        }
        final int last = typeName.lastIndexOf('>');
        if (last < first) {
            return typeName;
        }
        return typeName.substring(0, first) + typeName.substring(last + 1);
    }

    /**
     * Finds and caches Class instances based on name. This implementation can handle the strings created by
     * {@link Class#getName()} and {@link Class#getCanonicalName()}, and some mixture of the two. JNI names are not
     * supported. The class is loaded, but not initialized.
     * <p>
     * A name that fails to resolve is not cached, so each lookup of such a name searches the class path again. A name
     * resolves the same with or without whitespace, so the cache key omits the whitespace.
     *
     * @param name the name of the class to lookup.
     * @return A class instance
     * @throws ClassNotFoundException if the class cannot be found, including when the name, after whitespace and
     *         generic parameters are removed, is empty, is longer than {@link #MAX_NAME_LENGTH} characters, or holds
     *         more than {@link #MAX_NAME_DOTS} {@code '.'} characters
     */
    public static Class<?> lookupClass(final String name) throws ClassNotFoundException {
        final String noGenerics = removeGenerics(StringUtils.deleteWhitespace(name));
        Class<?> result = classMap.get(noGenerics);
        if (result == null) {
            checkLookupCost(noGenerics);
            try {
                result = ClassUtils.getClass(noGenerics, false);
            } catch (final IllegalArgumentException e) {
                // commons-lang3 rejects an empty name; no class has such a name
                throw new ClassNotFoundException(name, e);
            }
            classMap.put(noGenerics, result);
        }
        return result;
    }

    /**
     * Fails a name whose lookup would cost more than a real class name's lookup; see {@link #MAX_NAME_DOTS}. The
     * failure does not repeat the name, which may be as long as the caller's input.
     */
    private static void checkLookupCost(final String noGenerics) throws ClassNotFoundException {
        if (noGenerics.length() > MAX_NAME_LENGTH) {
            throw new ClassNotFoundException("a type name of " + noGenerics.length()
                    + " characters is longer than the " + MAX_NAME_LENGTH + " characters that a lookup accepts");
        }
        final int numDots = StringUtils.countMatches(noGenerics, '.');
        if (numDots > MAX_NAME_DOTS) {
            throw new ClassNotFoundException("a type name with " + numDots + " '.' characters holds more than the "
                    + MAX_NAME_DOTS + " that a lookup accepts");
        }
    }

    /** The number of names the cache holds, for tests that check what lookups add to the cache. */
    static int cachedNameCount() {
        return classMap.size();
    }
}
