//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Finds classes by name for the query language: fully qualified names through the context class loader, and simple
 * names among the class imports, the static imports' nested classes, and the imported packages.
 */
public final class ClassLookup {

    private final Collection<Package> packageImports;
    private final Collection<Class<?>> classImports;
    private final Collection<Class<?>> staticImports;
    private final Map<String, Class<?>> staticImportLookupCache = new HashMap<>();

    /**
     * @param packageImports wildcard package imports
     * @param classImports single class imports
     * @param staticImports classes whose static fields and nested classes are imported, in this collection's order
     */
    public ClassLookup(
            final Collection<Package> packageImports,
            final Collection<Class<?>> classImports,
            final Collection<Class<?>> staticImports) {
        this.packageImports = packageImports;
        this.classImports = classImports;
        this.staticImports = staticImports;
    }

    /**
     * Search for a class with the given {@code name}. This can be a fully-qualified name, or the simple name of an
     * imported class.
     *
     * @param name The name of the class to search for
     * @return The class, if it exists; otherwise, {@code null}.
     */
    public Class<?> findClass(String name) {
        ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
        if (name.contains(".")) { // Fully-qualified class name
            try {
                return contextClassLoader.loadClass(name);
            } catch (ClassNotFoundException ignored) {
            }
        } else { // Simple name

            // check whether 'name' is an imported class:
            for (Class<?> classImport : classImports) {
                if (name.equals(classImport.getSimpleName())) {
                    return classImport;
                }
            }

            // check whether 'name' is a static member of a static-imported class:
            final Class<?> potentialStaticImportedClass = lookupStaticImport(name);
            if (potentialStaticImportedClass != null) {
                if (!name.equals(potentialStaticImportedClass.getSimpleName())) {
                    // Make sure we actually got back a class matching 'name', not some other static
                    // member that happens to be imported and match 'name'.
                    final Class<?> declaringClass = potentialStaticImportedClass.getDeclaringClass();
                    final String declaringClassName = declaringClass == null ? "null" : declaringClass.getName();
                    throw new QueryLanguageParser.ParserResolutionFailure(
                            "Expected class named \"" + name + "\" but found " + potentialStaticImportedClass.getName()
                                    + " instead. Declaring class: " + declaringClassName);
                }
                return potentialStaticImportedClass;
            }

            // check whether 'name' is the name of a class in an imported package:
            for (Package packageImport : packageImports) {
                try {
                    return contextClassLoader.loadClass(packageImport.getName() + '.' + name);
                } catch (ClassNotFoundException ignored) {
                }
            }
        }

        return null;
    }

    /**
     * Search for a nested class of a given name declared within a specified enclosing class
     *
     * @param enclosingClass The class to search within
     * @param nestedClassName The simple name of the nested class to search for
     * @return The nested class, if it exists; otherwise, {@code null}}
     */
    public Class<?> findNestedClass(Class<?> enclosingClass, String nestedClassName) {
        Map<String, Class<?>> m = Stream
                .of(enclosingClass.getDeclaredClasses())
                .filter((cls) -> nestedClassName.equals(cls.getSimpleName()))
                .collect(Collectors.toMap(Class::getSimpleName, Function.identity()));
        return m.get(nestedClassName);
    }

    /**
     * Check whether {@code name} is in scope from a static import. Results are cached.
     *
     * @param name The name to look up.
     * @return The type of {@code name}, if {@code name} is imported by a static import.
     */
    @Nullable
    public Class<?> lookupStaticImport(@NotNull final String name) {
        if (staticImportLookupCache.isEmpty()) {
            // Preload the cache on our first hit - our defaults ensure it can never be empty unless not loaded yet.
            // For any given name, if we have already seen that name, don't add another item to the cache.
            for (final Class<?> staticImport : staticImports) {
                for (final Field field : staticImport.getFields()) {
                    if (Modifier.isStatic(field.getModifiers())) {
                        staticImportLookupCache.putIfAbsent(field.getName(), field.getType());
                    }
                }
                for (final Class<?> nestedClass : staticImport.getDeclaredClasses()) {
                    if (Modifier.isStatic(nestedClass.getModifiers())) {
                        staticImportLookupCache.putIfAbsent(nestedClass.getSimpleName(), nestedClass);
                    }
                }
            }
        }
        return staticImportLookupCache.get(name);
    }
}
