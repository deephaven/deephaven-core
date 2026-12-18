//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.util;

import com.google.auto.service.AutoService;
import groovy.lang.Binding;
import groovy.lang.GroovyClassLoader;
import groovy.lang.GroovyShell;
import io.deephaven.api.agg.Aggregation;
import io.deephaven.api.updateby.BadDataBehavior;
import io.deephaven.api.updateby.DeltaControl;
import io.deephaven.api.updateby.OperationControl;
import io.deephaven.api.updateby.UpdateByControl;
import io.deephaven.api.updateby.UpdateByOperation;
import io.deephaven.base.FileUtils;
import io.deephaven.base.Pair;
import io.deephaven.engine.context.*;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.exceptions.CancellationException;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.TrackingRowSet;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.PartitionedTable;
import io.deephaven.engine.table.PartitionedTableFactory;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableFactory;
import io.deephaven.engine.table.impl.lang.QueryLanguageFunctionUtils;
import io.deephaven.engine.table.impl.util.TableLoggers;
import io.deephaven.engine.updategraph.OperationInitializer;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.engine.util.GroovyDeephavenSession.GroovySnapshot;
import io.deephaven.engine.util.remotefilesource.RemoteFileSourceClassLoader;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.libs.GroovyStaticImports;
import io.deephaven.plugin.type.ObjectTypeLookup;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.time.calendar.StaticCalendarMethods;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseable;
import io.deephaven.util.annotations.VisibleForTesting;
import io.deephaven.util.type.ArrayTypeUtils;
import io.deephaven.util.type.TypeUtils;
import org.codehaus.groovy.ast.ClassNode;
import org.codehaus.groovy.classgen.GeneratorContext;
import org.codehaus.groovy.control.CompilationUnit;
import org.codehaus.groovy.control.CompilePhase;
import org.codehaus.groovy.control.CompilerConfiguration;
import org.codehaus.groovy.control.Phases;
import org.codehaus.groovy.control.SourceUnit;
import org.codehaus.groovy.control.customizers.CompilationCustomizer;
import org.codehaus.groovy.control.customizers.ImportCustomizer;
import org.codehaus.groovy.tools.GroovyClass;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/**
 * Groovy {@link ScriptSession}. Not safe for concurrent use.
 */
public class GroovyDeephavenSession extends AbstractScriptSession<GroovySnapshot> {
    private static final Logger log = LoggerFactory.getLogger(GroovyDeephavenSession.class);

    public static final String SCRIPT_TYPE = "Groovy";
    private static final String PACKAGE = QueryCompilerImpl.DYNAMIC_CLASS_PREFIX;
    private static final String SCRIPT_PREFIX = "io.deephaven.engine.util.Script";

    private static final String DEFAULT_SCRIPT_PATH = Configuration.getInstance()
            .getStringWithDefault("GroovyDeephavenSession.defaultScriptPath", ".");
    private static final String DEFAULT_SCRIPT_PREFIX = "Script";

    private static final boolean INCLUDE_DEFAULT_IMPORTS_IN_LOADED_GROOVY =
            Configuration.getInstance()
                    .getBooleanWithDefault("GroovyDeephavenSession.includeDefaultImportsInGroovyScripts", false);

    private static final boolean ALLOW_UNKNOWN_GROOVY_PACKAGE_IMPORTS = Configuration.getInstance()
            .getBooleanForClassWithDefault(GroovyDeephavenSession.class, "allowUnknownGroovyPackageImports", false);

    private static final ClassLoader STATIC_LOADER =
            new URLClassLoader(new URL[0],
                    RemoteFileSourceClassLoader.initialize(Thread.currentThread().getContextClassLoader())) {
                final ConcurrentHashMap<String, Object> mapping = new ConcurrentHashMap<>();

                @Override
                protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                    if (!mapping.containsKey(name)) {
                        try {
                            if (name.replaceAll("\\$", ".").contains(PACKAGE)) {
                                throw new ClassNotFoundException();
                            }
                            Class<?> aClass = super.loadClass(name, resolve);
                            mapping.put(name, aClass);
                            return aClass;
                        } catch (ClassNotFoundException e) {
                            mapping.put(name, e);
                            throw e;
                        }
                    } else {
                        Object obj = mapping.get(name);
                        if (obj instanceof Class) {
                            return (Class<?>) obj;
                        } else {
                            throw new ClassNotFoundException();
                        }
                    }
                }
            };

    private final ScriptFinder scriptFinder;

    /** Contains imports to be applied to commands run in the console */
    private final ConsoleImports consoleImports;
    /** Contains imports to be applied to .groovy files loaded from the classpath */
    private final ImportCustomizer loadedGroovyScriptImports;

    private final CompilerConfiguration scriptConfig;
    private final CompilerConfiguration consoleConfig;

    private final Set<String> dynamicClasses;
    private final Map<String, Object> bindingBackingMap;

    private static class DeephavenGroovyShell extends GroovyShell {
        private final AtomicInteger counter = new AtomicInteger();
        private volatile String scriptPrefix = DEFAULT_SCRIPT_PREFIX;

        DeephavenGroovyShell(
                final GroovyClassLoader loader,
                final Binding binding,
                final CompilerConfiguration config) {
            super(loader, binding, config);
        }

        @Override
        protected String generateScriptName() {
            return scriptPrefix + "_" + (counter.incrementAndGet()) + ".groovy";
        }

        private String getNextScriptClassName() {
            return scriptPrefix + "_" + (counter.get() + 1);
        }

        public SafeCloseable setScriptPrefix(final String newPrefix) {
            final String oldPrefix = scriptPrefix;
            scriptPrefix = newPrefix;
            return () -> {
                scriptPrefix = oldPrefix;
            };
        }
    }

    private DeephavenGroovyShell groovyShell;

    /**
     * Whether the shell and class cache must be reset before the next evaluation. Stays set until a reset succeeds, so
     * a failed reset is retried rather than letting a later evaluation run against stale classes.
     */
    private boolean resetPending;


    public static GroovyDeephavenSession of(
            final UpdateGraph updateGraph,
            final OperationInitializer operationInitializer,
            final ObjectTypeLookup objectTypeLookup,
            final RunScripts runScripts) throws IOException {
        return GroovyDeephavenSession.of(updateGraph, operationInitializer, objectTypeLookup, null, runScripts);
    }

    public static GroovyDeephavenSession of(
            final UpdateGraph updateGraph,
            final OperationInitializer operationInitializer,
            ObjectTypeLookup objectTypeLookup,
            @Nullable final Listener changeListener,
            final RunScripts runScripts) throws IOException {

        // Console imports, including the defaults, live in ConsoleImports so that a later import can replace an
        // earlier one with the same name. Loaded .groovy files only ever get the defaults, which are all top-level
        // classes, so a single reused ImportCustomizer is safe there.
        final ConsoleImports consoleImports = new ConsoleImports();
        final ImportCustomizer loadedGroovyScriptImports = new ImportCustomizer();

        if (INCLUDE_DEFAULT_IMPORTS_IN_LOADED_GROOVY) {
            addDefaultImports(loadedGroovyScriptImports);
        }

        final File classCacheDirectory = AbstractScriptSession.newClassCacheLocation().toFile();

        // Specify a classloader to read from the classpath, with script imports
        CompilerConfiguration scriptConfig = new CompilerConfiguration();
        scriptConfig.getCompilationCustomizers().add(loadedGroovyScriptImports);
        scriptConfig.setTargetDirectory(classCacheDirectory);
        GroovyClassLoader scriptClassLoader = new GroovyClassLoader(STATIC_LOADER, scriptConfig);

        // Specify a configuration for compiling/running console commands for custom imports
        CompilerConfiguration consoleConfig = new CompilerConfiguration();
        consoleConfig.getCompilationCustomizers().add(consoleImports);
        consoleConfig.setTargetDirectory(classCacheDirectory);

        Map<String, Object> bindingBackingMap = Collections.synchronizedMap(new LinkedHashMap<>());
        Binding binding = new Binding(bindingBackingMap);
        DeephavenGroovyShell groovyShell = new DeephavenGroovyShell(scriptClassLoader, binding, consoleConfig);


        return new GroovyDeephavenSession(updateGraph, operationInitializer, objectTypeLookup, changeListener,
                runScripts, classCacheDirectory, consoleImports, loadedGroovyScriptImports, scriptConfig,
                consoleConfig, bindingBackingMap, groovyShell);
    }

    private GroovyDeephavenSession(
            final UpdateGraph updateGraph,
            final OperationInitializer operationInitializer,
            ObjectTypeLookup objectTypeLookup,
            @Nullable final Listener changeListener,
            final RunScripts runScripts,
            final File classCacheDirectory,
            final ConsoleImports consoleImports,
            final ImportCustomizer loadedGroovyScriptImports,
            final CompilerConfiguration scriptConfig,
            final CompilerConfiguration consoleConfig,
            final Map<String, Object> bindingBackingMap,
            final DeephavenGroovyShell groovyShell)
            throws IOException {
        super(updateGraph, operationInitializer, objectTypeLookup, changeListener, classCacheDirectory,
                groovyShell.getClassLoader());

        this.scriptFinder = new ScriptFinder(DEFAULT_SCRIPT_PATH);

        this.consoleImports = consoleImports;
        this.loadedGroovyScriptImports = loadedGroovyScriptImports;
        this.scriptConfig = scriptConfig;
        this.consoleConfig = consoleConfig;

        this.dynamicClasses = new HashSet<>();
        this.bindingBackingMap = bindingBackingMap;

        this.groovyShell = groovyShell;

        groovyShell.setVariable("__groovySession", this);
        groovyShell.setVariable("DB_SCRIPT_PATH", DEFAULT_SCRIPT_PATH);

        publishInitial();

        for (final String path : runScripts.paths) {
            runScript(path);
        }
    }

    // TODO (core#230): Remove large list of manual text-based consoleImports
    // NOTE: Don't add to this list without a compelling reason!!! Use the user script import if possible.
    private static final String[] DEFAULT_CLASS_IMPORTS = {
            ColumnSource.class.getName(),
            RowSet.class.getName(),
            TrackingRowSet.class.getName(),
            Table.class.getName(),
            TableFactory.class.getName(),
            PartitionedTable.class.getName(),
            PartitionedTableFactory.class.getName(),
            Array.class.getName(),
            TypeUtils.class.getName(),
            ArrayTypeUtils.class.getName(),
            DateTimeUtils.class.getName(),
            Instant.class.getName(),
            LocalDate.class.getName(),
            LocalTime.class.getName(),
            ZoneId.class.getName(),
            ZonedDateTime.class.getName(),
            QueryScopeParam.class.getName(),
            QueryScope.class.getName(),
            UpdateByControl.class.getName(),
            OperationControl.class.getName(),
            DeltaControl.class.getName(),
            BadDataBehavior.class.getName(),
            ExecutionContext.class.getName()
    };
    private static final String[] DEFAULT_STAR_IMPORTS = {
            "io.deephaven.api",
            "io.deephaven.api.filter",
            "java.util",
            "java.lang"
    };
    private static final String[] DEFAULT_STATIC_STAR_IMPORTS = {
            TableTools.class.getName(),
            TableLoggers.class.getName(),
            QueryConstants.class.getName(),
            GroovyStaticImports.class.getName(),
            DateTimeUtils.class.getName(),
            QueryLanguageFunctionUtils.class.getName(),
            Aggregation.class.getName(),
            UpdateByOperation.class.getName(),
            io.deephaven.time.calendar.Calendars.class.getName(),
            StaticCalendarMethods.class.getName()
    };

    /**
     * Adds the default imports that Groovy users assume to be present.
     */
    private static void addDefaultImports(ImportCustomizer imports) {
        imports.addImports(DEFAULT_CLASS_IMPORTS);
        imports.addStarImports(DEFAULT_STAR_IMPORTS);
        imports.addStaticStars(DEFAULT_STATIC_STAR_IMPORTS);
    }

    /**
     * Applies the console imports: the defaults that no added import has replaced, then the added imports.
     * <p>
     * The defaults share one {@link ImportCustomizer}, so Groovy resolves their types once and every later compilation
     * reuses the resolved types. The defaults are all top-level classes, which Groovy 6 accepts from a reused
     * {@link ImportCustomizer}. When an added import replaces a default, the shared customizer is rebuilt from the
     * remaining defaults.
     * <p>
     * Added imports get a new {@link ImportCustomizer} for each compilation. Groovy 6 rejects a script that imports a
     * nested class when a reused {@link ImportCustomizer} already holds that class.
     */
    private static final class ConsoleImports extends CompilationCustomizer {
        private final Map<String, GroovyImport> defaultImports = new LinkedHashMap<>();
        private final Map<String, GroovyImport> addedImports = new LinkedHashMap<>();
        private ImportCustomizer defaultCustomizer;

        private ConsoleImports() {
            super(CompilePhase.CONVERSION);
            for (final String className : DEFAULT_CLASS_IMPORTS) {
                addDefault(new ImportEntry(simpleName(className), customizer -> customizer.addImports(className)));
            }
            for (final String packageName : DEFAULT_STAR_IMPORTS) {
                addDefault(new ImportEntry(packageName + ".*", customizer -> customizer.addStarImports(packageName)));
            }
            for (final String className : DEFAULT_STATIC_STAR_IMPORTS) {
                addDefault(new ImportEntry("static " + className + ".*",
                        customizer -> customizer.addStaticStars(className)));
            }
            defaultCustomizer = buildCustomizer(defaultImports);
        }

        private void addDefault(final GroovyImport groovyImport) {
            defaultImports.put(groovyImport.name(), groovyImport);
        }

        private synchronized void add(final GroovyImport groovyImport) {
            if (defaultImports.remove(groovyImport.name()) != null) {
                defaultCustomizer = buildCustomizer(defaultImports);
            }
            addedImports.remove(groovyImport.name());
            addedImports.put(groovyImport.name(), groovyImport);
        }

        private static ImportCustomizer buildCustomizer(final Map<String, GroovyImport> imports) {
            final ImportCustomizer customizer = new ImportCustomizer();
            imports.values().forEach(groovyImport -> groovyImport.appendTo(customizer));
            return customizer;
        }

        @Override
        public void call(final SourceUnit source, final GeneratorContext context, final ClassNode classNode) {
            final ImportCustomizer defaults;
            final ImportCustomizer added;
            synchronized (this) {
                defaults = defaultCustomizer;
                added = buildCustomizer(addedImports);
            }
            defaults.call(source, context, classNode);
            added.call(source, context, classNode);
        }
    }

    private static String simpleName(final String className) {
        return className.substring(className.lastIndexOf('.') + 1);
    }

    public static InputStream findScript(String relativePath) throws IOException {
        return new ScriptFinder(DEFAULT_SCRIPT_PATH).findScript(relativePath);
    }

    public void runScript(String script) throws IOException {
        final String dbScriptPath = (String) groovyShell.getVariable("DB_SCRIPT_PATH");
        final InputStream file = scriptFinder.findScript(script, dbScriptPath);
        final String scriptName = script.substring(0, script.indexOf("."));

        log.info("Executing script: " + script);
        evaluateScript(FileUtils.readTextFile(file), scriptName).throwIfError();
    }

    private final Set<String> executedScripts = new HashSet<>();

    // Used by closures that implement source() more directly to figure out if we've loaded a script already
    public boolean hasExecutedScript(final String scriptName) {
        return !executedScripts.add(scriptName);
    }

    public void runScriptOnce(String script) throws IOException {
        if (executedScripts.contains(script)) {
            return;
        }
        runScript(script);
        executedScripts.add(script);
    }

    @Override
    protected <T> T getVariable(String name) {
        synchronized (bindingBackingMap) {
            if (bindingBackingMap.containsKey(name)) {
                // noinspection unchecked
                return (T) bindingBackingMap.get(name);
            }
            throw new QueryScope.MissingVariableException("Missing variable " + name);
        }
    }

    /**
     * Replaces the GroovyShell and its class loader, and clears the class cache. This ensures that classes will be
     * recompiled from source on the next execution.
     *
     * <p>
     * A failure leaves the reset pending, so it is retried before the next evaluation; see
     * {@link #prepareForEvaluation()}.
     *
     * @throws IllegalStateException if the class cache cannot be cleared
     */
    private void resetGroovyShell() {
        clearClassCache(classCacheDirectory);

        // Create fresh classloader - reusing the existing configurations
        final GroovyClassLoader scriptClassLoader = new GroovyClassLoader(STATIC_LOADER, scriptConfig);

        // Permanently replace groovyShell with fresh shell
        groovyShell = new DeephavenGroovyShell(scriptClassLoader, groovyShell.getContext(), consoleConfig);

        // Replace the QueryCompiler and the context classloader together. The compiler loads each compiled class in a
        // child of the context classloader, so leaving a stale loader here would let formulas resolve stale Groovy
        // classes even though the shell itself was refreshed. The compiler is given no explicit parent, matching the
        // session's original compiler: one would take precedence over the context classloader, and only the shell's
        // own loader can see classes defined in the console.
        final QueryCompiler freshCompiler = QueryCompilerImpl.create(classCacheDirectory);
        executionContext = executionContext
                .withQueryCompiler(freshCompiler)
                .withClassLoader(groovyShell.getClassLoader());
    }

    @Override
    protected void prepareForEvaluation() {
        final RemoteFileSourceClassLoader remoteLoader = RemoteFileSourceClassLoader.getInstance();

        // Claim the declaration made for this run, if there is one; a run without one resolves everything locally
        final boolean sourcesChanged = remoteLoader.beginEvaluation();

        // Cached classes were compiled against the previous evaluation's sources, so they can only be reused while
        // those sources still apply
        if (sourcesChanged) {
            resetPending = true;
        }
        if (resetPending) {
            log.debug().append("Remote sourcing changed for this evaluation. Clearing class cache.").endl();
            resetGroovyShell();
            resetPending = false;
        }
    }

    @Override
    protected void evaluate(String command, String scriptName) {
        grepScriptImports(removeComments(command));

        final Pair<String, String> fc = fullCommand(command);
        final String lastCommand = fc.second;
        final String commandPrefix = fc.first;

        final String currentScriptName = scriptName == null
                ? DEFAULT_SCRIPT_PREFIX
                : scriptName.replaceAll("[^0-9A-Za-z_]", "_").replaceAll("(^[0-9])", "_$1");

        // Execute the script
        try (final SafeCloseable ignored = groovyShell.setScriptPrefix(currentScriptName)) {
            updateClassloader(lastCommand);
            try {
                ExecutionContext.getContext().getUpdateGraph().exclusiveLock()
                        .doLockedInterruptibly(() -> groovyShell.evaluate(lastCommand));
            } catch (InterruptedException e) {
                throw new CancellationException(e.getMessage() != null ? e.getMessage() : "Query interrupted",
                        maybeRewriteStackTrace(scriptName, currentScriptName, e, lastCommand, commandPrefix));
            } catch (Exception e) {
                throw wrapAndRewriteStackTrace(scriptName, currentScriptName, e, lastCommand, commandPrefix);
            }
        }
    }

    private RuntimeException wrapAndRewriteStackTrace(String scriptName, String currentScriptName, Exception e,
            String lastCommand, String commandPrefix) {
        final Exception en = maybeRewriteStackTrace(scriptName, currentScriptName, e, lastCommand, commandPrefix);
        if (en instanceof RuntimeException) {
            return (RuntimeException) en;
        } else {
            return new RuntimeException(sanitizeThrowable(en));
        }
    }

    private Exception maybeRewriteStackTrace(String scriptName, String currentScriptName, Exception e,
            String lastCommand, String commandPrefix) {
        if (scriptName != null) {
            final StackTraceElement[] stackTrace = e.getStackTrace();
            for (int i = stackTrace.length - 1; i >= 0; i--) {
                final StackTraceElement stackTraceElement = stackTrace[i];
                if (stackTraceElement.getClassName().startsWith(PACKAGE + "." + currentScriptName) &&
                        stackTraceElement.getMethodName().equals("run")
                        && stackTraceElement.getFileName().endsWith(".groovy")) {
                    final String[] allLines = lastCommand.split("\n");
                    final int prefixLineCount = org.apache.commons.lang3.StringUtils.countMatches(commandPrefix, "\n");
                    final int userLineNumber = stackTraceElement.getLineNumber() - prefixLineCount;
                    if (stackTraceElement.getLineNumber() <= allLines.length) {
                        return new RuntimeException("Error encountered at line " + userLineNumber + ": "
                                + allLines[stackTraceElement.getLineNumber() - 1], sanitizeThrowable(e));
                    } else {
                        return new RuntimeException(
                                "Error encountered in Groovy script; unable to identify original line number.",
                                sanitizeThrowable(e));
                    }
                }
            }
        }
        return e;
    }

    private Class<?> loadClass(String className) throws ClassNotFoundException {
        try {
            return Class.forName(className, false, this.groovyShell.getClassLoader());
        } catch (ClassNotFoundException e) {
            if (className.contains(".")) {
                // handle inner class cases
                int index = className.lastIndexOf('.');
                String head = className.substring(0, index);
                String tail = className.substring(index + 1);
                String newClassName = head + "$" + tail;

                return loadClass(newClassName);
            } else {
                throw e;
            }
        }
    }

    private boolean classExists(String className) {
        try {
            loadClass(className);
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    private boolean functionExists(String className, String functionName) {
        try {
            Method[] ms = loadClass(className).getMethods();

            for (Method m : ms) {
                if (m.getName().equals(functionName)) {
                    return true;
                }
            }

            return false;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    private boolean fieldExists(String className, String fieldName) {
        try {
            Field[] fs = loadClass(className).getFields();

            for (Field f : fs) {
                if (f.getName().equals(fieldName)) {
                    return true;
                }
            }

            return false;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    /**
     * Remove comments from an import statement. /* comments take precedence over eol (//) comments. This ignores
     * escaping and quoting, as they are not valid in an import statement.
     *
     * @param s import statement string from which to remove comments
     * @return the input string with comments removed, and whitespace trimmed
     */
    @VisibleForTesting
    public static String removeComments(String s) {
        // first remove /*...*/. This might include // comments, e.g. /* use // to comment to the end of the line */
        s = s.replaceAll("/(?s)\\*.*?\\*/", ""); // reluctant match inside /* */
        s = s.replaceFirst("//.*", "");

        return s.trim();
    }

    /**
     * Represents an import that can be added to an ImportCustomizer, as a valid return from
     * {@link #createImport(String)}.
     */
    @VisibleForTesting
    public interface GroovyImport {
        String name();

        void appendTo(ImportCustomizer imports);
    }

    private record ImportEntry(String name, Consumer<ImportCustomizer> appender) implements GroovyImport {
        @Override
        public void appendTo(final ImportCustomizer imports) {
            appender.accept(imports);
        }
    }

    /**
     * Ensure that the given importString is valid. Return a canonical version of the import string if it is valid.
     *
     * @param importString the string to check. importString is "[import] [static]
     *        package.class[.innerclass...][.field|.method][.*][;]".
     * @return null if importString is not valid, else a string of the form "import [static]
     *         package.class.part.part[.*];"
     */
    @VisibleForTesting
    public Optional<GroovyImport> createImport(String importString) {
        // look for (ignoring whitespace):
        // "import" optional "static" qualified_name optional ".*" optional "as" optional name optional semicolon
        //
        // "qualified_name" should be a valid java qualified name, consisting of "."-separated java identifiers. "name"
        // should be a valid java identifier. These will be checked later by Groovy.
        Matcher matcher = Pattern
                .compile(
                        "^\\s*(import\\s+)\\s*(?<static>static\\s+)?\\s*(?<body>.*?)(?<wildcard>\\.\\*)?(\\s+as\\s+(?<alias>.*?))?[\\s;]*$")
                .matcher(importString);
        if (!matcher.matches()) {
            return Optional.empty();
        }
        final boolean isStatic = matcher.group("static") != null;
        final boolean isWildcard = matcher.group("wildcard") != null;
        final String body = matcher.group("body");
        @Nullable
        final String alias = matcher.group("alias");
        if (body == null || (isWildcard && alias != null)) {
            // Can't build an import without something to import, and can't alias a wildcard
            return Optional.empty();
        }

        if (isStatic) {
            return createStaticImport(isWildcard, body, alias);
        }
        return createClassImport(isWildcard, body, alias);
    }

    private Optional<GroovyImport> createStaticImport(boolean isWildcard, String body, @Nullable String alias) {
        if (isWildcard) {
            // import static package.class[.class].*
            if (!classExists(body)) {
                return Optional.empty();
            }
            return Optional.of(new ImportEntry("static " + body + ".*", imports -> imports.addStaticStars(body)));
        }
        // import static package.class.class
        // import static package.class[.class].method
        // import static package.class[.class].field
        final int lastSeparator = body.lastIndexOf(".");
        final String typeName;
        @Nullable
        final String memberName;
        if (lastSeparator > 0) {
            typeName = body.substring(0, lastSeparator);
            memberName = body.substring(lastSeparator + 1);
            if (!functionExists(typeName, memberName) && !fieldExists(typeName, memberName)
                    && !classExists(body)) {
                return Optional.empty();
            }
        } else {
            if (!classExists(body)) {
                return Optional.empty();
            }
            typeName = body;
            memberName = null;
        }
        if (alias == null) {
            return Optional.of(new ImportEntry(memberName != null ? memberName : simpleName(body),
                    imports -> imports.addStaticImport(typeName, memberName)));
        }
        return Optional.of(new ImportEntry(alias,
                imports -> imports.addStaticImport(alias, typeName, memberName)));
    }

    private Optional<GroovyImport> createClassImport(boolean isWildcard, String body, @Nullable String alias) {
        if (isWildcard) {
            if (classExists(body) || (groovyShell.getClassLoader().getDefinedPackage(body) != null)
                    || packageExists(body)) {
                return Optional.of(new ImportEntry(body + ".*", imports -> imports.addStarImports(body)));
            }
            if (ALLOW_UNKNOWN_GROOVY_PACKAGE_IMPORTS) {
                // Check for proper form of a package. Pass a package star import that is plausible. Groovy is
                // OK with packages that cannot be found, unlike java.
                final String javaIdentifierPattern =
                        "(\\p{javaJavaIdentifierStart}\\p{javaJavaIdentifierPart}*\\.)+\\p{javaJavaIdentifierStart}\\p{javaJavaIdentifierPart}*";
                if (body.matches(javaIdentifierPattern)) {
                    log.info().append("Package or class \"").append(body)
                            .append("\" could not be verified.")
                            .endl();
                    return Optional.of(new ImportEntry(body + ".*", imports -> imports.addStarImports(body)));
                }
                log.warn().append("Package or class \"").append(body)
                        .append("\" could not be verified and does not appear to be a valid java identifier.")
                        .endl();
                return Optional.empty();
            }
            log.warn().append("Package or class \"").append(body)
                    .append("\" could not be verified.")
                    .endl();
            return Optional.empty();
        } else {
            if (!classExists(body)) {
                return Optional.empty();
            }
            if (alias == null) {
                return Optional.of(new ImportEntry(simpleName(body), imports -> imports.addImports(body)));
            }
            return Optional.of(new ImportEntry(alias, imports -> imports.addImport(alias, body)));
        }
    }

    /**
     * Determine whether a package exists, even if none of its classes have been loaded yet.
     *
     * <p>
     * Packages in named modules (including the JDK) are found by their exact name. Packages on the classpath are found
     * by their directory resource, which also matches a package that has only subpackages; a package in a jar without
     * directory entries is not found.
     *
     * @param packageName the package name
     * @return true if the package exists
     */
    private boolean packageExists(final String packageName) {
        for (final Module module : ModuleLayer.boot().modules()) {
            if (module.getPackages().contains(packageName)) {
                return true;
            }
        }
        try {
            return groovyShell.getClassLoader().getResources(packageName.replace('.', '/') + "/").hasMoreElements();
        } catch (IOException e) {
            log.warn().append("Could not look up package \"").append(packageName).append("\": ").append(e).endl();
            return false;
        }
    }

    private void updateScriptImports(String importString) {
        Optional<GroovyImport> validated = createImport(importString);
        if (validated.isPresent()) {
            log.info().append("Adding persistent import \"").append(importString).append("\"").endl();
            consoleImports.add(validated.get());
        } else {
            throw new RuntimeException("Attempting to import a path that does not exist: " + importString);
        }
    }

    private void grepScriptImports(final String command) {
        for (String line : command.replace(";", "\n").split("\n")) {
            final String l = line.trim();

            if (l.startsWith("import ")) {
                log.info("Grepping script import: " + l);
                updateScriptImports(l + ";");
            }
        }
    }

    public void addScriptImportClass(String c) {
        log.info("Adding script class import: " + c);
        updateScriptImports("import " + c + ";");
    }

    public void addScriptImportClass(Class<?> c) {
        addScriptImportClass(c.getCanonicalName());
    }

    public void addScriptImportStatic(String c) {
        log.info("Adding script static import: " + c);
        updateScriptImports("import static " + c + ".*;");
    }

    public void addScriptImportStatic(Class<?> c) {
        addScriptImportStatic(c.getCanonicalName());
    }

    /**
     * Creates the full groovy command that we need to evaluate.
     * <p>
     * Imports and the package line are added to the beginning; a postfix is added to the end. We return the prefix to
     * enable stack trace rewriting.
     *
     * @param command the user's input command
     * @return a pair of our command prefix (first) and the full command (second)
     */
    private Pair<String, String> fullCommand(String command) {
        final String commandPrefix = "package " + PACKAGE + ";\n";
        return new Pair<>(commandPrefix, commandPrefix + command
                + "\n\n// this final true prevents Groovy from interpreting a trailing class definition as something to execute\n;\ntrue;\n");
    }

    private void updateClassloader(String currentCommand) {
        final String name = groovyShell.getNextScriptClassName();

        CompilerConfiguration config = new CompilerConfiguration(CompilerConfiguration.DEFAULT);
        config.setTargetDirectory(classCacheDirectory);
        config.getCompilationCustomizers().add(consoleImports);
        final CompilationUnit cu = new CompilationUnit(config, null, groovyShell.getClassLoader());
        cu.addSource(name, currentCommand);

        try {
            cu.compile(Phases.CLASS_GENERATION);
        } catch (RuntimeException e) {
            throw new GroovyExceptionWrapper(e);
        }
        if (classCacheDirectory == null) {
            return;
        }
        final List<GroovyClass> classes = cu.getClasses();
        final Map<String, byte[]> newDynamicClasses = new HashMap<>();
        for (final GroovyClass aClass : classes) {
            // Exclude anonymous (numbered) dynamic classes
            if (aClass.getName().startsWith(SCRIPT_PREFIX)
                    && isAnInteger(aClass.getName().substring(SCRIPT_PREFIX.length()))) {
                continue;
            }
            // always put classes into the writable class loader, because it is possible that their content may have
            // changed
            newDynamicClasses.put(aClass.getName(), aClass.getBytes());
        }

        if (!newDynamicClasses.isEmpty()) {
            boolean notifiedQueryLibrary = false;
            for (final Map.Entry<String, byte[]> entry : newDynamicClasses.entrySet()) {
                // only increment QueryLibrary version if some dynamic class overrides an existing class
                if (!dynamicClasses.add(entry.getKey()) && !notifiedQueryLibrary) {
                    notifiedQueryLibrary = true;
                    getExecutionContext().getQueryLibrary().updateVersionString();
                }
            }
        }
    }

    /**
     * I factored out this horrible snippet of code from the updateClassLoader, to isolate the badness. I can't think of
     * a replacement that doesn't involve regex matching.
     *
     * @param s The string to evaluate
     * @return Whether s can be parsed as an int.
     */
    private static boolean isAnInteger(final String s) {
        try {
            Integer.parseInt(s);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    /**
     * Empties the class cache to force recompilation. This is necessary because GroovyClassLoader can reload .class
     * files from disk even after clearCache(). Groovy recreates the directory when it next compiles.
     *
     * <p>
     * Bytecode left behind stays on the {@link QueryCompiler}'s classpath, where a class that is no longer being
     * recompiled - one whose remote source the client has stopped serving - can still be resolved from its previous
     * compilation. Failing to delete is therefore treated as a failure to reset rather than as a warning.
     *
     * @param directory the class cache directory
     * @throws IllegalStateException if the directory cannot be deleted
     */
    private static void clearClassCache(@NotNull final File directory) {
        log.debug().append("Clearing class cache directory: ").append(directory.getAbsolutePath()).endl();
        try {
            FileUtils.deleteRecursively(directory);
        } catch (UncheckedIOException e) {
            throw new IllegalStateException("Cannot reset Groovy shell: unable to clear class cache directory: "
                    + directory.getAbsolutePath(), e);
        }
    }

    @Override
    protected GroovySnapshot emptySnapshot() {
        return new GroovySnapshot(Collections.emptyMap());
    }

    @Override
    protected GroovySnapshot takeSnapshot() {
        synchronized (bindingBackingMap) {
            // noinspection unchecked,rawtypes
            return new GroovySnapshot(new LinkedHashMap<>(groovyShell.getContext().getVariables()));
        }
    }

    @Override
    protected Changes createDiff(GroovySnapshot from, GroovySnapshot to, RuntimeException e) {
        Changes diff = new Changes();
        diff.error = e;
        for (final Map.Entry<String, Object> entry : to.scope.entrySet()) {
            final String name = entry.getKey();
            final Object existingValue = from.scope.get(name);
            final Object newValue = entry.getValue();
            applyVariableChangeToDiff(diff, name, existingValue, newValue);
        }
        for (final Map.Entry<String, Object> entry : from.scope.entrySet()) {
            final String name = entry.getKey();
            if (to.scope.containsKey(name)) {
                continue; // this is already handled even if old or new values are non-displayable
            }
            applyVariableChangeToDiff(diff, name, entry.getValue(), null);
        }
        return diff;
    }

    protected static class GroovySnapshot implements Snapshot {

        private final Map<String, Object> scope;

        public GroovySnapshot(Map<String, Object> existingScope) {
            this.scope = Objects.requireNonNull(existingScope);
        }

        @Override
        public void close() {
            // no-op
        }
    }

    @Override
    protected Set<String> getVariableNames() {
        synchronized (bindingBackingMap) {
            return new LinkedHashSet<>(bindingBackingMap.keySet());
        }
    }

    @Override
    protected boolean hasVariable(String name) {
        return bindingBackingMap.containsKey(name);
    }

    @Override
    protected Object setVariable(String name, @Nullable Object newValue) {
        Object oldValue = bindingBackingMap.put(name, newValue);

        // Observe changes from this "setVariable" (potentially capturing previous or concurrent external changes from
        // other threads)
        observeScopeChanges();
        return oldValue;
    }

    @Override
    protected <T> Map<String, T> getAllValues(
            @Nullable final Function<Object, T> valueMapper,
            @NotNull final QueryScope.ParamFilter<T> filter) {
        final Map<String, T> result = new HashMap<>();

        synchronized (bindingBackingMap) {
            for (final Map.Entry<String, Object> entry : bindingBackingMap.entrySet()) {
                final String name = entry.getKey();
                Object value = entry.getValue();
                if (valueMapper != null) {
                    value = valueMapper.apply(value);
                }

                // noinspection unchecked
                if (filter.accept(name, (T) value)) {
                    // noinspection unchecked
                    result.put(name, (T) value);
                }
            }
        }

        return result;
    }

    public Binding getBinding() {
        return groovyShell.getContext();
    }

    public GroovyShell getShell() {
        return groovyShell;
    }

    @Override
    public String scriptType() {
        return SCRIPT_TYPE;
    }

    @Override
    public Throwable sanitizeThrowable(Throwable e) {
        return GroovyExceptionWrapper.maybeTranslateGroovyException(e);
    }

    public static class RunScripts {
        public static RunScripts of(Iterable<InitScript> initScripts) {
            List<String> paths = StreamSupport.stream(initScripts.spliterator(), false)
                    .sorted(Comparator.comparingInt(InitScript::priority))
                    .map(InitScript::getScriptPath)
                    .collect(Collectors.toList());
            return new RunScripts(paths);
        }

        public static RunScripts none() {
            return new RunScripts(Collections.emptyList());
        }

        public static RunScripts serviceLoader() {
            return of(ServiceLoader.load(InitScript.class));
        }

        public static RunScripts oldConfiguration() {
            return new RunScripts(Arrays
                    .asList(Configuration.getInstance().getProperty("GroovyDeephavenSession.initScripts").split(",")));
        }

        private final List<String> paths;

        public RunScripts(List<String> paths) {
            this.paths = Objects.requireNonNull(paths);
        }
    }

    public interface InitScript {
        String getScriptPath();

        int priority();
    }

    @AutoService(InitScript.class)
    public static class Base implements InitScript {
        @Override
        public String getScriptPath() {
            return "groovy/0-base.groovy";
        }

        @Override
        public int priority() {
            return 0;
        }
    }

    @AutoService(InitScript.class)
    public static class Calendars implements InitScript {
        @Override
        public String getScriptPath() {
            return "groovy/2-calendars.groovy";
        }

        @Override
        public int priority() {
            return 2;
        }
    }

    @AutoService(InitScript.class)
    public static class CountMetrics implements InitScript {
        @Override
        public String getScriptPath() {
            return "groovy/4-count-metrics.groovy";
        }

        @Override
        public int priority() {
            return 4;
        }
    }

}
