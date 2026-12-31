//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.util.JavacTask;
import com.sun.source.util.TreePath;
import com.sun.source.util.TreePathScanner;
import com.sun.source.util.Trees;

import javax.lang.model.SourceVersion;
import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.ArrayType;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.Elements;
import javax.lang.model.util.Types;
import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Executable;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * TODO BEFORE MERGE: remove (DH-24517 items 46a, 46b). Compares, for every expression the parser accepts, the methods
 * and constructors it recorded with those javac binds when it compiles the printed source, and those with what javac
 * binds on the expression as written, where javac accepts it. Off unless the {@code DH_PARSER_JAVAC_DIR} environment
 * variable names a directory; each JVM then writes one file there. A line is: status, expression, then details,
 * tab-separated. Statuses for the printed source: SAME, DIFF (parser-only and javac-only bindings), ERROR (javac
 * rejects it). For the text as written, when it differs from the printed source: WRITTEN-SAME, WRITTEN-DIFF, and
 * WRITTEN-ERROR.
 * <p>
 * The source is compiled as {@code return <source>;} in a static method of a class with the parser's imports and one
 * static field per variable, so bindings can differ from a real formula class where the template declares variables
 * differently.
 */
final class ParserJavacBindings {

    private static final String DIR = System.getenv("DH_PARSER_JAVAC_DIR");
    private static final String METHOD = "__formula";
    private static BufferedWriter writer;
    private static JavaCompiler compiler;
    private static StandardJavaFileManager fileManager;
    private static final Set<String> seen = new HashSet<>();

    private ParserJavacBindings() {}

    static boolean enabled() {
        return DIR != null;
    }

    /**
     * @param expression the expression as the user wrote it
     * @param written the expression after the text passes (backticks and single equals), which plain javac may accept
     * @param source the printed source
     */
    static void record(
            final String expression,
            final String written,
            final String source,
            final Collection<Package> packageImports,
            final Collection<Class<?>> classImports,
            final Collection<Class<?>> staticImports,
            final Map<String, Class<?>> variables,
            final Map<String, Class<?>[]> variableTypeArguments,
            final Set<String> variablesUsed,
            final FormulaMethodInvocations invocations) {
        final String unit = wrap(source, packageImports, classImports, staticImports, variables,
                variableTypeArguments, variablesUsed);
        synchronized (ParserJavacBindings.class) {
            if (!seen.add(unit + '\n' + written)) {
                return;
            }
        }
        final List<String> errors = new ArrayList<>();
        final Set<String> printed = bind(unit, errors);
        final StringBuilder out = new StringBuilder(compare(expression, printed, errors, invocations));
        if (printed != null && !written.equals(source)) {
            final List<String> writtenErrors = new ArrayList<>();
            final Set<String> asWritten = bind(wrap(written, packageImports, classImports, staticImports, variables,
                    variableTypeArguments, variablesUsed), writtenErrors);
            out.append('\n').append(compareWritten(expression, asWritten, writtenErrors, printed));
        }
        write(out.toString());
    }

    // WRITTEN-SAME, WRITTEN-DIFF (a method javac binds on the text as written that it does not bind on the printed
    // source: to another overload of the same name, or not at all), or WRITTEN-ERROR (javac rejects the text).
    private static String compareWritten(final String expression, final Set<String> asWritten,
            final List<String> errors, final Set<String> printed) {
        if (asWritten == null) {
            return "WRITTEN-ERROR\t" + escape(expression) + '\t' + escape(String.join(" | ", errors));
        }
        final List<String> changes = new ArrayList<>();
        for (final String m : asWritten) {
            if (printed.contains(m)) {
                continue;
            }
            final String name = m.substring(0, m.indexOf('('));
            final List<String> others = printed.stream()
                    .filter(p -> p.startsWith(name + '(') && !asWritten.contains(p))
                    .collect(Collectors.toList());
            changes.add(m + " -> " + (others.isEmpty() ? "(not bound)" : String.join(" | ", others)));
        }
        return changes.isEmpty()
                ? "WRITTEN-SAME\t" + escape(expression)
                : "WRITTEN-DIFF\t" + escape(expression) + '\t' + escape(String.join(" ; ", changes));
    }

    // The compilation unit holding source, with a field for each variable it reads; a variable whose type or name it
    // cannot write is left out.
    private static String wrap(final String source, final Collection<Package> packageImports,
            final Collection<Class<?>> classImports, final Collection<Class<?>> staticImports,
            final Map<String, Class<?>> variables, final Map<String, Class<?>[]> variableTypeArguments,
            final Set<String> variablesUsed) {
        final StringBuilder unit = new StringBuilder();
        for (final Package p : packageImports) {
            unit.append("import ").append(p.getName()).append(".*;\n");
        }
        for (final Class<?> c : classImports) {
            if (c.getCanonicalName() != null) {
                unit.append("import ").append(c.getCanonicalName()).append(";\n");
            }
        }
        for (final Class<?> c : staticImports) {
            if (c.getCanonicalName() != null) {
                unit.append("import static ").append(c.getCanonicalName()).append(".*;\n");
            }
        }
        unit.append("public class ").append(METHOD).append("Holder {\n");
        for (final Map.Entry<String, Class<?>> v : new java.util.TreeMap<>(variables).entrySet()) {
            final String name = v.getKey();
            final Class<?> type = v.getValue();
            if (!variablesUsed.contains(name) || type == null || !SourceVersion.isName(name)
                    || type.getCanonicalName() == null) {
                continue;
            }
            unit.append("    static ").append(typeName(type, variableTypeArguments.get(name))).append(' ')
                    .append(name).append(";\n");
        }
        unit.append("    static Object ").append(METHOD).append("() {\n        return ").append(source)
                .append(";\n    }\n}\n");
        return unit.toString();
    }

    private static String typeName(final Class<?> type, final Class<?>[] typeArguments) {
        final String name = type.getCanonicalName();
        if (typeArguments == null || typeArguments.length == 0
                || typeArguments.length != type.getTypeParameters().length) {
            return name;
        }
        final StringBuilder out = new StringBuilder(name).append('<');
        for (int i = 0; i < typeArguments.length; i++) {
            if (typeArguments[i] == null || typeArguments[i].getCanonicalName() == null
                    || typeArguments[i].isPrimitive()) {
                return name;
            }
            out.append(i == 0 ? "" : ", ").append(typeArguments[i].getCanonicalName());
        }
        return out.append('>').toString();
    }

    private static String compare(final String expression, final Set<String> javac, final List<String> errors,
            final FormulaMethodInvocations invocations) {
        if (javac == null) {
            return "ERROR\t" + escape(expression) + '\t' + escape(String.join(" | ", errors));
        }
        final Set<String> parser = new TreeSet<>();
        invocations.getUsedMethods().forEach(m -> parser.add(signature(m)));
        invocations.getUsedConstructors().forEach(c -> parser.add(signature(c)));
        if (parser.equals(javac)) {
            return "SAME\t" + escape(expression);
        }
        final Set<String> parserOnly = new TreeSet<>(parser);
        parserOnly.removeAll(javac);
        final Set<String> javacOnly = new TreeSet<>(javac);
        javacOnly.removeAll(parser);
        return "DIFF\t" + escape(expression) + "\tparser-only=" + escape(String.join(" ", parserOnly))
                + "\tjavac-only=" + escape(String.join(" ", javacOnly));
    }

    // The methods and constructors javac binds in unit's formula, or null with errors filled when javac rejects it.
    private static Set<String> bind(final String unit, final List<String> errors) {
        final DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
        final Set<String> javac = new TreeSet<>();
        try {
            synchronized (ParserJavacBindings.class) {
                if (compiler == null) {
                    compiler = ToolProvider.getSystemJavaCompiler();
                    fileManager = compiler.getStandardFileManager(null, null, StandardCharsets.UTF_8);
                }
                final JavaFileObject file = new SimpleJavaFileObject(
                        URI.create("string:///" + METHOD + "Holder.java"), JavaFileObject.Kind.SOURCE) {
                    @Override
                    public CharSequence getCharContent(final boolean ignoreEncodingErrors) {
                        return unit;
                    }
                };
                final JavacTask task = (JavacTask) compiler.getTask(null, fileManager, diagnostics,
                        List.of("-proc:none", "-Xlint:none", "-classpath", System.getProperty("java.class.path")),
                        null, List.of(file));
                final Iterable<? extends CompilationUnitTree> units = task.parse();
                task.analyze();
                final Trees trees = Trees.instance(task);
                final Elements elements = task.getElements();
                final Types types = task.getTypes();
                for (final CompilationUnitTree cu : units) {
                    new TreePathScanner<Void, Void>() {
                        @Override
                        public Void visitMethod(final MethodTree node, final Void unused) {
                            // only the formula, not the implicit constructor's super() call
                            return node.getName().contentEquals(METHOD) ? super.visitMethod(node, unused) : null;
                        }

                        @Override
                        public Void visitMethodInvocation(final MethodInvocationTree node, final Void unused) {
                            note(getCurrentPath());
                            return super.visitMethodInvocation(node, unused);
                        }

                        @Override
                        public Void visitNewClass(final NewClassTree node, final Void unused) {
                            note(getCurrentPath());
                            return super.visitNewClass(node, unused);
                        }

                        private void note(final TreePath path) {
                            final Element element = trees.getElement(path);
                            if (element instanceof ExecutableElement) {
                                javac.add(signature((ExecutableElement) element, elements, types));
                            }
                        }
                    }.scan(cu, null);
                }
            }
        } catch (IOException | RuntimeException e) {
            errors.add("javac threw " + e);
            return null;
        }
        diagnostics.getDiagnostics().stream()
                .filter(d -> d.getKind() == Diagnostic.Kind.ERROR)
                .forEach(d -> errors.add(d.getMessage(null)));
        return errors.isEmpty() ? javac : null;
    }

    private static String signature(final Executable e) {
        final StringBuilder out = new StringBuilder(e.getDeclaringClass().getName()).append('#')
                .append(e instanceof Constructor ? "<init>" : e.getName()).append('(');
        final Class<?>[] params = e.getParameterTypes();
        for (int i = 0; i < params.length; i++) {
            out.append(i == 0 ? "" : ",").append(name(params[i]));
        }
        return out.append(')').toString();
    }

    private static String name(final Class<?> c) {
        return c.isArray() ? name(c.getComponentType()) + "[]" : c.getName();
    }

    private static String signature(final ExecutableElement e, final Elements elements, final Types types) {
        final StringBuilder out = new StringBuilder(
                elements.getBinaryName((TypeElement) e.getEnclosingElement()).toString()).append('#')
                .append(e.getSimpleName()).append('(');
        for (int i = 0; i < e.getParameters().size(); i++) {
            out.append(i == 0 ? "" : ",").append(name(e.getParameters().get(i).asType(), elements, types));
        }
        return out.append(')').toString();
    }

    private static String name(final TypeMirror type, final Elements elements, final Types types) {
        final TypeMirror erased = types.erasure(type);
        switch (erased.getKind()) {
            case ARRAY:
                return name(((ArrayType) erased).getComponentType(), elements, types) + "[]";
            case DECLARED:
                return elements.getBinaryName((TypeElement) ((DeclaredType) erased).asElement()).toString();
            default:
                return erased.toString();
        }
    }

    private static String escape(final String text) {
        return text.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r");
    }

    private static synchronized void write(final String lines) {
        try {
            if (writer == null) {
                final Path dir = Path.of(DIR);
                Files.createDirectories(dir);
                writer = Files.newBufferedWriter(dir.resolve("javac-" + ProcessHandle.current().pid() + ".tsv"),
                        StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            writer.write(lines);
            writer.newLine();
            writer.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
