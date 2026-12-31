//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import com.github.javaparser.ast.DataKey;
import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.expr.NameExpr;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * Binds every simple name in an expression to what it refers to: a variable (a column, a column array, a row variable,
 * a query-scope variable or a time-literal variable), a static-imported field or nested class, or a class. Variables
 * shadow static imports, which shadow classes. A name that is none of these is bound as unresolved rather than
 * rejected, since the leading segments of a qualified name ({@code java} in {@code java.util.Objects}) are not names of
 * their own.
 */
public final class NameResolver {

    /** What a name refers to. */
    public enum Kind {
        VARIABLE, STATIC_IMPORT, CLASS, UNRESOLVED
    }

    /** A name's binding: its kind, and its type, or for a class the class itself; null when unresolved. */
    public record Binding(Kind kind, Class<?> type) {
        @Override
        public String toString() {
            return kind + (type == null ? "" : " " + type.getName());
        }
    }

    /** The binding recorded on each {@code NameExpr}. */
    public static final DataKey<Binding> BINDING = new DataKey<>() {};

    private final Collection<Package> packageImports;
    private final Collection<Class<?>> classImports;
    private final Collection<Class<?>> staticImports;
    private final Map<String, Class<?>> variables;

    /**
     * @param packageImports wildcard package imports
     * @param classImports single class imports
     * @param staticImports classes whose static fields and nested classes are imported; iterated in this collection's
     *        order, so pass the parser's own collection
     * @param variables variable names and their declared types
     */
    public NameResolver(
            final Collection<Package> packageImports,
            final Collection<Class<?>> classImports,
            final Collection<Class<?>> staticImports,
            final Map<String, Class<?>> variables) {
        this.packageImports = packageImports;
        this.classImports = classImports;
        this.staticImports = staticImports;
        this.variables = variables;
    }

    /** Records a {@link #BINDING} on every {@code NameExpr} under {@code root}. */
    public void resolve(final Node root) {
        for (final NameExpr name : root.findAll(NameExpr.class)) {
            name.setData(BINDING, bindings.computeIfAbsent(name.getNameAsString(), this::bind));
        }
    }

    private final Map<String, Binding> bindings = new HashMap<>();
    private Map<String, Class<?>> staticImportMembers;

    private Binding bind(final String name) {
        if (name.indexOf('.') >= 0) {
            // only the parser writes a dotted name into one NameExpr, and it is a fully qualified class
            try {
                return new Binding(Kind.CLASS, Thread.currentThread().getContextClassLoader().loadClass(name));
            } catch (ClassNotFoundException e) {
                return new Binding(Kind.UNRESOLVED, null);
            }
        }
        Class<?> type = variables.get(name);
        if (type != null) {
            return new Binding(Kind.VARIABLE, type);
        }
        type = staticImportMembers().get(name);
        if (type != null) {
            return new Binding(Kind.STATIC_IMPORT, type);
        }
        type = findClass(name);
        if (type != null) {
            return new Binding(Kind.CLASS, type);
        }
        return new Binding(Kind.UNRESOLVED, null);
    }

    // Static fields by type and static nested classes by themselves; the first import to declare a name wins.
    private Map<String, Class<?>> staticImportMembers() {
        if (staticImportMembers == null) {
            staticImportMembers = new HashMap<>();
            for (final Class<?> staticImport : staticImports) {
                for (final Field field : staticImport.getFields()) {
                    if (Modifier.isStatic(field.getModifiers())) {
                        staticImportMembers.putIfAbsent(field.getName(), field.getType());
                    }
                }
                for (final Class<?> nested : staticImport.getDeclaredClasses()) {
                    if (Modifier.isStatic(nested.getModifiers())) {
                        staticImportMembers.putIfAbsent(nested.getSimpleName(), nested);
                    }
                }
            }
        }
        return staticImportMembers;
    }

    // A class import by simple name, else a class in an imported package, loaded by the context class loader.
    private Class<?> findClass(final String name) {
        for (final Class<?> classImport : classImports) {
            if (name.equals(classImport.getSimpleName())) {
                return classImport;
            }
        }
        final ClassLoader loader = Thread.currentThread().getContextClassLoader();
        for (final Package packageImport : packageImports) {
            try {
                return loader.loadClass(packageImport.getName() + '.' + name);
            } catch (ClassNotFoundException ignored) {
            }
        }
        return null;
    }
}
