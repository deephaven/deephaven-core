//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.base.Pair;
import io.deephaven.chunk.attributes.Any;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryCompilerImpl;
import io.deephaven.engine.context.QueryCompilerRequest;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.Context;
import io.deephaven.engine.table.SharedContext;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.QueryCompilerRequestProcessor;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import io.deephaven.engine.table.impl.util.codegen.CodeGenerator;
import io.deephaven.engine.context.QueryScopeParam;
import io.deephaven.engine.util.PyCallableWrapper;
import io.deephaven.time.TimeLiteralReplacedExpression;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.chunk.*;
import io.deephaven.engine.rowset.chunkattributes.OrderedRowKeys;
import io.deephaven.util.SafeCloseableList;
import io.deephaven.util.datastructures.LongSizedDataStructure;
import io.deephaven.util.text.Indenter;
import io.deephaven.util.type.TypeUtils;
import groovy.json.StringEscapeUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jpy.PyObject;

import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

import static io.deephaven.engine.table.impl.select.DhFormulaColumn.COLUMN_SUFFIX;

/**
 * A condition filter evaluates a formula against a table.
 */
public class ConditionFilter extends AbstractConditionFilter {
    public static final int CHUNK_SIZE = 4096;
    protected static final String CLASS_NAME = "GeneratedFilterKernel";
    private static final String I_USAGE = "ConditionFilter i usage";

    private Future<Class<?>> filterKernelClassFuture = null;
    /**
     * The columns and special variables used by this filter, paired with the types the generated kernel consumes them
     * as. Assigned by {@link #getClassBody}, which {@link AbstractConditionFilter#checkAndInitializeVectorization}
     * skips for a vectorizable Python function (it installs a chunk filter and marks the filter initialized instead).
     * Never null, so that {@link #permitParallelization()} is answerable on that path too.
     */
    private List<Pair<String, Class<?>>> usedInputs = List.of();
    private String classBody;
    private volatile BoundFilter filter = null;
    private boolean pythonFilter = false;
    private boolean filterValidForCopy = true;

    private ConditionFilter(@NotNull String formula) {
        super(formula);
    }

    private ConditionFilter(@NotNull String formula, Map<String, String> renames,
            @Nullable Set<String> formulaColumns, @Nullable Map<String, Object> formulaVariables) {
        super(formula, renames, formulaColumns, formulaVariables);
    }

    public static WhereFilter createConditionFilter(@NotNull String formula, FormulaParserConfiguration parser) {
        switch (parser) {
            case Deephaven:
                return new ConditionFilter(formula);
            case Numba:
                throw new UnsupportedOperationException("Python condition filter should be created from python");
            default:
                throw new UnsupportedOperationException("Unknown parser type " + parser);
        }
    }

    public static WhereFilter createConditionFilter(@NotNull String formula) {
        return createConditionFilter(formula, FormulaParserConfiguration.parser);
    }

    /**
     * Return an {@link Optional} containing the {@link ConditionFilter} that implements the provided filter: the filter
     * itself when it is a {@link ConditionFilter}, or the {@link ConditionFilter} that a {@link MatchFilter} or
     * {@link RangeFilter} is implemented by. Otherwise returns {@code Optional.empty()}.
     *
     * @param filter an initialized filter
     * @return the {@link ConditionFilter} that implements {@code filter}, if any
     */
    public static Optional<ConditionFilter> extractConditionFilter(@NotNull final WhereFilter filter) {
        if (filter instanceof ConditionFilter) {
            return Optional.of((ConditionFilter) filter);
        }
        if (filter instanceof MatchFilter) {
            return Optional.ofNullable(((MatchFilter) filter).getFailoverFilter());
        }
        if (filter instanceof RangeFilter && ((RangeFilter) filter).getRealFilter() instanceof ConditionFilter) {
            return Optional.of((ConditionFilter) ((RangeFilter) filter).getRealFilter());
        }
        return Optional.empty();
    }

    public static WhereFilter createStateless(@NotNull String formula) {
        return new ConditionFilter(formula) {
            @Override
            public boolean permitParallelization() {
                return true;
            }
        };
    }

    String getClassBodyStr() {
        return classBody;
    }

    /**
     * Get the number of inputs (columns and special variables) used by this filter.
     *
     * <p>
     * The count is derived from the formula analysis that {@link #init(TableDefinition)} performs, so it is answerable
     * for every initialized filter, including one initialized from a vectorizable Python function, which never runs
     * {@link #getClassBody}. Returns {@code 0} before initialization.
     * </p>
     */
    public int getNumInputsUsed() {
        if (usedColumns == null) {
            return 0;
        }
        // usedColumns holds no duplicates, but the vectorized Python path records i/ii/k in it as well as in the flags,
        // so count a flag only when its variable is not already there.
        int count = usedColumns.size();
        if (usesI && !usedColumns.contains("i")) {
            ++count;
        }
        if (usesII && !usedColumns.contains("ii")) {
            ++count;
        }
        if (usesK && !usedColumns.contains("k")) {
            ++count;
        }
        return count;
    }

    public interface FilterKernel<CONTEXT extends FilterKernel.Context> {
        class Context implements io.deephaven.engine.table.Context {
            public final WritableLongChunk<OrderedRowKeys> resultChunk;
            private final io.deephaven.engine.table.Context kernelContext;

            public Context(int maxChunkSize, io.deephaven.engine.table.Context kernelContext) {
                this.resultChunk = WritableLongChunk.makeWritableChunk(maxChunkSize);
                this.kernelContext = kernelContext;
            }

            public Context(int maxChunkSize) {
                this.resultChunk = WritableLongChunk.makeWritableChunk(maxChunkSize);
                this.kernelContext = null;
            }

            public <TYPE extends io.deephaven.engine.table.Context> TYPE getKernelContext() {
                if (kernelContext == null) {
                    throw new IllegalStateException("No kernel context registered");
                }
                // noinspection unchecked
                return (TYPE) kernelContext;
            }

            @Override
            public void close() {
                resultChunk.close();
            }
        }

        CONTEXT getContext(int maxChunkSize);

        LongChunk<OrderedRowKeys> filter(CONTEXT context, LongChunk<OrderedRowKeys> indices, Chunk... inputChunks);

        int filter(
                CONTEXT context,
                Chunk[] inputChunks,
                int chunkSize,
                WritableBooleanChunk<Values> results);

        int filterAnd(
                CONTEXT context,
                Chunk[] inputChunks,
                int chunkSize,
                WritableBooleanChunk<Values> results);
    }


    @FunctionalInterface
    public interface ChunkGetter {
        Chunk getChunk(@NotNull Context context, @NotNull RowSequence rowSequence);
    }

    @FunctionalInterface
    public interface ContextGetter {
        Context getContext(int chunkSize);
    }

    interface ChunkGetterWithContext extends ChunkGetter, ContextGetter {
    }

    public static class IndexLookup implements ChunkGetterWithContext {

        protected final RowSet inverted;
        private final RowSequence.Iterator invertedIterator;

        IndexLookup(RowSet fullSet, RowSet selection) {
            this.inverted = fullSet.invert(selection);
            this.invertedIterator = inverted.getRowSequenceIterator();
        }

        static class Context implements io.deephaven.engine.table.Context {
            private final WritableLongChunk<OrderedRowKeys> chunk;

            Context(int chunkSize) {
                this.chunk = WritableLongChunk.makeWritableChunk(chunkSize);
            }

            @Override
            public void close() {
                chunk.close();
            }
        }

        public Context getContext(int chunkSize) {
            return new Context(chunkSize);
        }

        @Override
        public Chunk getChunk(@NotNull io.deephaven.engine.table.Context context,
                @NotNull RowSequence rowSequence) {
            final WritableLongChunk<OrderedRowKeys> wlc = ((Context) context).chunk;
            final RowSequence valuesForChunk = invertedIterator.getNextRowSequenceWithLength(rowSequence.size());
            valuesForChunk.fillRowKeyChunk(wlc);
            return wlc;
        }
    }

    public static final class ColumnILookup extends IndexLookup {
        ColumnILookup(RowSet fullSet, RowSet selection) {
            super(fullSet, selection);
        }

        static class IntegerContext extends IndexLookup.Context {
            private final WritableIntChunk<Any> intChunk;

            private IntegerContext(int chunkSize) {
                super(chunkSize);
                intChunk = WritableIntChunk.makeWritableChunk(chunkSize);
            }


            @Override
            public void close() {
                super.close();
                intChunk.close();
            }
        }

        @Override
        public Context getContext(int chunkSize) {
            return new IntegerContext(chunkSize);
        }

        @Override
        public Chunk getChunk(@NotNull io.deephaven.engine.table.Context context,
                @NotNull RowSequence rowSequence) {
            final LongChunk lc = super.getChunk(context, rowSequence).asLongChunk();
            final WritableIntChunk<Any> wic = ((IntegerContext) context).intChunk;
            wic.setSize(lc.size());
            for (int ii = 0; ii < lc.size(); ++ii) {
                wic.set(ii, LongSizedDataStructure.intSize(I_USAGE, lc.get(ii)));
            }
            return wic;
        }
    }

    public static abstract class IndexCount implements ChunkGetterWithContext {
        private final ChunkType chunkType;

        IndexCount(ChunkType chunkType) {
            this.chunkType = chunkType;
        }

        class Context implements io.deephaven.engine.table.Context {
            private final WritableChunk chunk;
            long pos = 0;

            Context(int chunkSize) {
                this.chunk = chunkType.makeWritableChunk(chunkSize);
            }

            @Override
            public void close() {
                chunk.close();
            }
        }

        public Context getContext(int chunkSize) {
            return new Context(chunkSize);
        }
    }


    public static final class ColumnIICount extends IndexCount {

        ColumnIICount() {
            super(ChunkType.Long);
        }

        @Override
        public Chunk getChunk(@NotNull io.deephaven.engine.table.Context context,
                @NotNull RowSequence rowSequence) {
            final Context ctx = (Context) context;
            final WritableLongChunk wlc = ctx.chunk.asWritableLongChunk();
            for (int i = 0; i < rowSequence.size(); i++) {
                wlc.set(i, ctx.pos++);
            }
            return wlc;
        }
    }

    public static final class ColumnICount extends IndexCount {

        ColumnICount() {
            super(ChunkType.Int);
        }

        @Override
        public Chunk getChunk(@NotNull io.deephaven.engine.table.Context context,
                @NotNull RowSequence rowSequence) {
            final Context ctx = (Context) context;
            final WritableIntChunk wic = ctx.chunk.asWritableIntChunk();
            for (int ii = 0; ii < rowSequence.size(); ii++) {
                wic.set(ii, LongSizedDataStructure.intSize(I_USAGE, ctx.pos++));
            }
            return wic;
        }
    }

    static class RowSequenceChunkGetter implements ChunkGetterWithContext {
        private static final Context nullContext = new Context() {};

        @Override
        public Chunk getChunk(@NotNull Context context, @NotNull RowSequence rowSequence) {
            return rowSequence.asRowKeyChunk();
        }

        @Override
        public Context getContext(int chunkSize) {
            return nullContext;
        }
    }

    public static class ChunkFilter implements Filter {

        private final FilterKernel filterKernel;
        private final String[] columnNames;
        private final int chunkSize;

        public ChunkFilter(FilterKernel filterKernel, String[] columnNames, int chunkSize) {
            this.filterKernel = filterKernel;
            this.columnNames = columnNames;
            this.chunkSize = chunkSize;
        }

        private SharedContext populateChunkGettersAndContexts(
                final RowSet selection, final RowSet fullSet, final Table table, final boolean usePrev,
                final ChunkGetter[] chunkGetters, final Context[] sourceContexts) {
            final SharedContext sharedContext = (columnNames.length > 1) ? SharedContext.makeSharedContext() : null;
            // the selection is a subset of fullSet, so it is all of fullSet when it has as many rows, and a row's
            // position in fullSet is its position in the selection
            final boolean selectionIsFullSet = selection.size() == fullSet.size();
            for (int i = 0; i < columnNames.length; i++) {
                final String columnName = columnNames[i];
                final ChunkGetterWithContext chunkGetterWithContext;
                switch (columnName) {
                    case "i":
                        chunkGetterWithContext =
                                (selectionIsFullSet ? new ColumnICount() : new ColumnILookup(fullSet, selection));
                        chunkGetters[i] = chunkGetterWithContext;
                        sourceContexts[i] = chunkGetterWithContext.getContext(chunkSize);
                        break;
                    case "ii":
                        chunkGetterWithContext =
                                (selectionIsFullSet ? new ColumnIICount() : new IndexLookup(fullSet, selection));
                        chunkGetters[i] = chunkGetterWithContext;
                        sourceContexts[i] = chunkGetterWithContext.getContext(chunkSize);
                        break;
                    case "k":
                        chunkGetterWithContext = new RowSequenceChunkGetter();
                        chunkGetters[i] = chunkGetterWithContext;
                        sourceContexts[i] = chunkGetterWithContext.getContext(chunkSize);
                        break;
                    default: {
                        final ColumnSource columnSource = table.getColumnSource(columnName);
                        chunkGetters[i] = usePrev
                                ? (context, RowSequence) -> columnSource.getPrevChunk((ColumnSource.GetContext) context,
                                        RowSequence)
                                : (context, RowSequence) -> columnSource.getChunk((ColumnSource.GetContext) context,
                                        RowSequence);
                        sourceContexts[i] = columnSource.makeGetContext(chunkSize, sharedContext);
                    }
                }
            }
            return sharedContext;
        }

        @Override
        public WritableRowSet filter(final RowSet selection, final RowSet fullSet, final Table table,
                final boolean usePrev,
                String formula, final QueryScopeParam... params) {
            try (final SafeCloseableList toClose = new SafeCloseableList()) {
                final FilterKernel.Context context = toClose.add(filterKernel.getContext(chunkSize));
                final RowSequence.Iterator rsIterator = toClose.add(selection.getRowSequenceIterator());
                final ChunkGetter[] chunkGetters = new ChunkGetter[columnNames.length];
                final Context[] sourceContexts = toClose.addArray(new Context[columnNames.length]);
                final SharedContext sharedContext = toClose.add(populateChunkGettersAndContexts(selection, fullSet,
                        table, usePrev, chunkGetters, sourceContexts));
                final RowSetBuilderSequential resultBuilder = RowSetFactory.builderSequential();
                final Chunk[] inputChunks = new Chunk[columnNames.length];
                while (rsIterator.hasMore()) {
                    final RowSequence currentChunkRowSequence = rsIterator.getNextRowSequenceWithLength(chunkSize);
                    for (int i = 0; i < chunkGetters.length; i++) {
                        final ChunkGetter chunkFiller = chunkGetters[i];
                        inputChunks[i] = chunkFiller.getChunk(sourceContexts[i], currentChunkRowSequence);
                    }
                    if (sharedContext != null) {
                        sharedContext.reset();
                    }
                    try {
                        // noinspection unchecked
                        final LongChunk<OrderedRowKeys> matchedIndices =
                                filterKernel.filter(context, currentChunkRowSequence.asRowKeyChunk(), inputChunks);
                        resultBuilder.appendOrderedRowKeysChunk(matchedIndices);
                    } catch (Exception e) {
                        throw new FormulaEvaluationException(e.getClass().getName() + " encountered in filter={ "
                                + StringEscapeUtils.escapeJava(truncateLongFormula(formula)) + " }", e);
                    }
                }
                return resultBuilder.build();
            }
        }

        @Override
        public FilterKernel.Context getContext(int chunkSize) {
            return filterKernel.getContext(chunkSize);
        }

        @Override
        public LongChunk<OrderedRowKeys> filter(
                final FilterKernel.Context context,
                final LongChunk<OrderedRowKeys> inputKeys,
                final Chunk<? extends Values>[] valueChunks) {
            return filterKernel.filter(context, inputKeys, valueChunks);
        }

        @Override
        public int filter(
                final FilterKernel.Context context,
                final Chunk<? extends Values>[] valueChunks,
                final int chunkSize,
                final WritableBooleanChunk<Values> results) {
            return filterKernel.filter(context, valueChunks, chunkSize, results);
        }

        @Override
        public int filterAnd(
                final FilterKernel.Context context,
                final Chunk<? extends Values>[] valueChunks,
                final int chunkSize,
                final WritableBooleanChunk<Values> results) {
            return filterKernel.filterAnd(context, valueChunks, chunkSize, results);
        }
    }

    private static String toTitleCase(String input) {
        return Character.toUpperCase(input.charAt(0)) + input.substring(1);
    }

    @Override
    protected void generateFilterCode(
            @NotNull final TableDefinition tableDefinition,
            @NotNull final TimeLiteralReplacedExpression timeConversionResult,
            @NotNull final QueryLanguageParser.Result result,
            @NotNull final QueryCompilerRequestProcessor compilationProcessor) {
        final StringBuilder classBody = getClassBody(tableDefinition, timeConversionResult, result);
        if (classBody == null) {
            return;
        }

        final List<Class<?>> paramClasses = new ArrayList<>();
        final Consumer<Class<?>> addParamClass = (cls) -> {
            if (cls != null) {
                paramClasses.add(cls);
            }
        };
        for (String usedColumn : usedColumns) {
            usedColumn = outerToInnerNames.getOrDefault(usedColumn, usedColumn);
            final ColumnDefinition<?> column = tableDefinition.getColumn(usedColumn);
            addParamClass.accept(column.getDataType());
            addParamClass.accept(column.getComponentType());
        }
        for (String usedColumn : usedColumnArrays) {
            usedColumn = outerToInnerNames.getOrDefault(usedColumn, usedColumn);
            final ColumnDefinition<?> column = tableDefinition.getColumn(usedColumn);
            addParamClass.accept(column.getDataType());
            addParamClass.accept(column.getComponentType());
        }
        for (final QueryScopeParam<?> param : params) {
            addParamClass.accept(QueryScopeParamTypeUtil.getDeclaredClass(param.getValue()));
        }

        this.classBody = classBody.toString();

        filterKernelClassFuture = compilationProcessor.submit(QueryCompilerRequest.builder()
                .description("Filter Expression: " + formula)
                .className(CLASS_NAME)
                .classBody(this.classBody)
                .packageNameRoot(QueryCompilerImpl.FORMULA_CLASS_PREFIX)
                .putAllParameterClasses(QueryScopeParamTypeUtil.expandParameterClasses(paramClasses))
                .build());
    }

    @Nullable
    private StringBuilder getClassBody(
            @NotNull final TableDefinition tableDefinition,
            @NotNull final TimeLiteralReplacedExpression timeConversionResult,
            @NotNull final QueryLanguageParser.Result result) {
        if (filterKernelClassFuture != null) {
            return null;
        }
        usedInputs = new ArrayList<>();
        for (String usedColumn : usedColumns) {
            final String innerName = outerToInnerNames.getOrDefault(usedColumn, usedColumn);
            final ColumnDefinition<?> column = tableDefinition.getColumn(innerName);
            final Class<?> columnType = column.getDataType();
            usedInputs.add(new Pair<>(usedColumn, columnType));
        }
        if (usesI) {
            usedInputs.add(new Pair<>("i", int.class));
        }
        if (usesII) {
            usedInputs.add(new Pair<>("ii", long.class));
        }
        if (usesK) {
            usedInputs.add(new Pair<>("k", long.class));
        }
        final StringBuilder classBody = new StringBuilder();
        classBody
                .append(CodeGenerator
                        .create(ExecutionContext.getContext().getQueryLibrary().getImportStrings().toArray()).build())
                .append("\n\npublic class ").append(CLASS_NAME).append(" implements ")
                .append(FilterKernel.class.getCanonicalName()).append("<FilterKernel.Context>{\n");
        classBody.append("\n").append(timeConversionResult.getInstanceVariablesString()).append("\n");
        final Indenter indenter = new Indenter();
        for (QueryScopeParam<?> param : params) {
            /*
             * @formatter:off
             * adding context param fields like:
             *
             * final int p1;
             * final float p2;
             * final String p3;
             * @formatter:on
             */
            classBody.append(indenter).append("private final ")
                    .append(QueryScopeParamTypeUtil.getDeclaredTypeName(param.getValue()))
                    .append(" ").append(param.getName()).append(";\n");
        }
        if (!usedColumnArrays.isEmpty()) {
            classBody.append(indenter).append("// Array Column Variables\n");
            for (String columnName : usedColumnArrays) {
                final String innerColumnName = outerToInnerNames.getOrDefault(columnName, columnName);
                final ColumnDefinition<?> column = tableDefinition.getColumn(innerColumnName);
                if (column == null) {
                    throw new RuntimeException("Column \"" + innerColumnName + "\" doesn't exist in this table");
                }
                final Class<?> dataType = column.getDataType();
                final Class<?> columnType = DhFormulaColumn.getVectorType(dataType);

                /*
                 * Adding array column fields.
                 */
                classBody.append(indenter).append("private final ").append(columnType.getCanonicalName())
                        .append(TypeUtils.isConvertibleToPrimitive(dataType) ? ""
                                : "<" + dataType.getCanonicalName() + ">")
                        .append(" ").append(columnName).append(COLUMN_SUFFIX).append(";\n");
            }
            classBody.append("\n");
        }

        classBody.append("\n").append(indenter).append("public ").append(CLASS_NAME)
                .append("(Table __table, RowSet __fullSet, QueryScopeParam... __params) {\n");
        indenter.increaseLevel();
        for (int i = 0; i < params.length; i++) {
            final QueryScopeParam<?> param = params[i];
            /*
             * @formatter:off
             * Initializing context parameters:
             *
             * this.p1 = (int) __params[0].getValue();
             * this.p2 = (float) __params[1].getValue();
             * this.p3 = (String) __params[2].getValue();
             * @formatter:on
             */
            final String name = param.getName();
            classBody.append(indenter).append("this.").append(name).append(" = (")
                    .append(QueryScopeParamTypeUtil.getDeclaredTypeName(param.getValue()))
                    .append(") __params[").append(i).append("].getValue();\n");
        }

        if (!usedColumnArrays.isEmpty()) {
            classBody.append("\n");
            classBody.append(indenter).append("// Array Column Variables\n");
            for (String columnName : usedColumnArrays) {
                final String innerColumnName = outerToInnerNames.getOrDefault(columnName, columnName);
                final ColumnDefinition<?> column = tableDefinition.getColumn(innerColumnName);
                if (column == null) {
                    throw new RuntimeException("Column \"" + innerColumnName + "\" doesn't exist in this table");
                }
                final Class<?> dataType = column.getDataType();
                final Class<?> columnType = DhFormulaColumn.getVectorType(dataType);

                final String arrayType = columnType.getCanonicalName().replace(
                        "io.deephaven.vector",
                        "io.deephaven.engine.table.vectors") + "ColumnWrapper";

                /*
                 * Adding array column fields.
                 */
                classBody.append(indenter).append(columnName).append(COLUMN_SUFFIX).append(" = new ")
                        .append(arrayType).append("(__table.getColumnSource(\"").append(innerColumnName)
                        .append("\"), __fullSet);\n");
            }
        }

        indenter.decreaseLevel();

        indenter.indent(classBody, "}\n" +
                "@Override\n" +
                "public Context getContext(int __maxChunkSize) {\n" +
                "    return new Context(__maxChunkSize);\n" +
                "}\n" +
                "\n" +
                "@Override\n" +
                "public LongChunk<OrderedRowKeys> filter(Context __context, LongChunk<OrderedRowKeys> __indices, Chunk... __inputChunks) {\n");
        indenter.increaseLevel();
        insertChunks(classBody, indenter);
        indenter.indent(classBody, "final int __size = __indices.size();\n" +
                "__context.resultChunk.setSize(0);\n" +
                "for (int __my_i__ = 0; __my_i__ < __size; __my_i__++) {\n");
        indenter.increaseLevel();
        insertChunkValues(classBody, indenter);
        classBody.append("" +
                "            if (").append(result.getConvertedExpression()).append(") {\n" +
                        "                __context.resultChunk.add(__indices.get(__my_i__));\n" +
                        "            }\n" +
                        "        }\n" +
                        "        return __context.resultChunk;\n" +
                        "    }\n");
        indenter.decreaseLevel();
        indenter.decreaseLevel();

        //////////////////////////////////

        indenter.indent(classBody, "\n" +
                "@Override\n" +
                "public int filter(final Context __context, final Chunk[] __inputChunks, final int __chunkSize, final WritableBooleanChunk<Values> __results) {\n");
        indenter.increaseLevel();
        insertChunks(classBody, indenter);

        indenter.indent(classBody, "" +
                "__results.setSize(__chunkSize);\n" +
                "int __count = 0;\n" +
                "for (int __my_i__ = 0; __my_i__ < __chunkSize; __my_i__++) {");
        indenter.increaseLevel();
        insertChunkValues(classBody, indenter);
        indenter.indent(classBody, "" +
                "final boolean __newResult = " + result.getConvertedExpression() + ";\n" +
                "__results.set(__my_i__, __newResult);\n" +
                "// count every true value\n" +
                "__count += __newResult ? 1 : 0;\n");
        indenter.decreaseLevel();
        indenter.indent(classBody, "" +
                "}\n" +
                "return __count;");
        indenter.decreaseLevel();
        indenter.indent(classBody, "" +
                "}\n");

        //////////////////////////////////

        indenter.indent(classBody, "\n" +
                "@Override\n" +
                "public int filterAnd(final Context __context, final Chunk[] __inputChunks, final int __chunkSize, final WritableBooleanChunk<Values> __results) {\n");
        indenter.increaseLevel();
        insertChunks(classBody, indenter);

        indenter.indent(classBody, "" +
                "__results.setSize(__chunkSize);\n" +
                "int __count = 0;\n" +
                "for (int __my_i__ = 0; __my_i__ < __chunkSize; __my_i__++) {\n");
        indenter.increaseLevel();
        indenter.indent(classBody, "" +
                "final boolean __result = __results.get(__my_i__);\n" +
                "if (!__result) {\n" +
                "    // already false, no need to compute or increment the count\n" +
                "    continue;\n" +
                "}");
        insertChunkValues(classBody, indenter);
        indenter.indent(classBody, "" +
                "final boolean __newResult = " + result.getConvertedExpression() + ";\n" +
                "__results.set(__my_i__, __newResult);\n" +
                "// increment the count if the new result is TRUE\n" +
                "__count += __newResult ? 1 : 0;\n");

        indenter.decreaseLevel();
        indenter.indent(classBody, "" +
                "}\n" +
                "return __count;");
        indenter.decreaseLevel();
        indenter.indent(classBody, "" +
                "}\n\n");

        //////////////////////////////////

        indenter.decreaseLevel();
        indenter.indent(classBody, "" +
                "}\n\n");

        return classBody;
    }

    private void insertChunkValues(StringBuilder classBody, Indenter indenter) {
        for (int i = 0; i < usedInputs.size(); i++) {
            final Pair<String, Class<?>> usedInput = usedInputs.get(i);
            final Class<?> columnType = usedInput.second;
            final String canonicalName = columnType.getCanonicalName();
            classBody.append(indenter).append("final ").append(canonicalName).append(" ").append(usedInput.first)
                    .append(" =  (").append(canonicalName).append(")__columnChunk").append(i)
                    .append(".get(__my_i__);\n");
        }
    }

    private void insertChunks(StringBuilder classBody, Indenter indenter) {
        for (int i = 0; i < usedInputs.size(); i++) {
            final Class<?> columnType = usedInputs.get(i).second;
            final String chunkType;
            if (columnType.isPrimitive() && columnType != boolean.class) {
                chunkType = toTitleCase(columnType.getSimpleName()) + "Chunk";
            } else {
                // TODO: Reinterpret Boolean and Instant to byte and long
                chunkType = "ObjectChunk";
            }
            classBody.append(indenter).append("final ").append(chunkType).append(" __columnChunk").append(i)
                    .append(" = __inputChunks[").append(i).append("].as").append(chunkType).append("();\n");
        }
    }

    @Override
    @NotNull
    public Filter getFilter(Table table, RowSet fullSet)
            throws InstantiationException, IllegalAccessException, NoSuchMethodException, InvocationTargetException {
        BoundFilter localFilter = filter;
        if (localFilter == null || !localFilter.serves(table, fullSet)) {
            Class<?> filterKernelClass;
            try {
                filterKernelClass = filterKernelClassFuture.get(0, TimeUnit.SECONDS);
            } catch (InterruptedException | TimeoutException e) {
                throw new IllegalStateException("Formula factory not already compiled!", e);
            } catch (ExecutionException e) {
                throw new FormulaCompilationException("Formula compilation error for: " + formula, e.getCause());
            }

            final FilterKernel<?> filterKernel = (FilterKernel<?>) filterKernelClass
                    .getConstructor(Table.class, RowSet.class, QueryScopeParam[].class)
                    .newInstance(table, fullSet, (Object) params);
            final String[] columnNames = usedInputs.stream()
                    .map(p -> outerToInnerNames.getOrDefault(p.first, p.first))
                    .toArray(String[]::new);
            final ChunkFilter chunkFilter = new ChunkFilter(filterKernel, columnNames, CHUNK_SIZE);
            localFilter = usedColumnArrays.isEmpty()
                    ? new BoundFilter(chunkFilter, null, null)
                    : new BoundFilter(chunkFilter, table, fullSet);
            filter = localFilter;
            // note this filter is not valid for use in other contexts, as it captures references from the source table
            filterValidForCopy = false;
        }
        return localFilter.filter;
    }

    @Override
    protected void setPythonFilter(Filter filter) {
        this.filter = new BoundFilter(filter, null, null);
        this.pythonFilter = true;
    }

    /**
     * A {@link Filter} with the table and row set its column arrays read, if it reads any.
     */
    private static final class BoundFilter {
        private final Filter filter;
        /**
         * The table whose columns the filter's column arrays wrap, or null if the filter serves any table.
         */
        @Nullable
        private final Table table;
        /**
         * The row set the filter's column arrays span, or null if the filter serves any table.
         */
        @Nullable
        private final RowSet fullSet;

        private BoundFilter(@NotNull final Filter filter, @Nullable final Table table, @Nullable final RowSet fullSet) {
            this.filter = filter;
            this.table = table;
            this.fullSet = fullSet;
        }

        private boolean serves(@NotNull final Table table, @NotNull final RowSet fullSet) {
            return this.table == null || (this.table == table && this.fullSet == fullSet);
        }
    }

    @Override
    public ConditionFilter copy() {
        final ConditionFilter copy = new ConditionFilter(formula, outerToInnerNames, formulaColumns, formulaVariables);
        onCopy(copy);
        if (initialized) {
            copy.filterKernelClassFuture = filterKernelClassFuture;
            copy.usedInputs = usedInputs;
            copy.classBody = classBody;
            // The copy is a Python filter iff this one is; permitParallelization() consults the marker to decide
            // whether the interpreter's threading model allows parallel evaluation.
            copy.pythonFilter = pythonFilter;
            if (filterValidForCopy) {
                copy.filter = filter;
            }
        }
        return copy;
    }

    @Override
    public Optional<WhereFilter> renamedFilter(Map<String, String> renames) {
        if (!initialized) {
            throw new IllegalStateException("Filter must be initialized to invoke renamedFilter: " + formula);
        }
        if (hasConstantArrayAccess()) {
            // shifted columns read other rows of the table being filtered, so the filter stays after the view
            return Optional.empty();
        }
        // renames maps the columns this filter reads to the table being filtered, and outerToInnerNames maps formula
        // names to the columns this filter reads; compose the two into a map from formula names to the table being
        // filtered. A formula name absent from outerToInnerNames reads the column of the same name, so renames
        // applies to that formula name directly.
        final Map<String, String> composed = new HashMap<>(renames);
        // A formula name in outerToInnerNames follows outerToInnerNames first, then renames, and replaces any entry of
        // renames under the same name: after a swap of A and B, formula name A reads column B, so the entry of renames
        // for column A must not apply to formula name A.
        outerToInnerNames.forEach((outerName, innerName) -> composed.put(outerName,
                renames.getOrDefault(innerName, innerName)));
        // the renamed filter may resolve as columns only the names this filter resolved as columns
        final Set<String> resolvedColumns = new HashSet<>(usedColumns);
        resolvedColumns.addAll(usedColumnArrays);
        // the renamed filter reads the query-scope variables this filter read, with the values this filter read, even
        // when initialized under another query scope
        final Map<String, Object> readVariables = new HashMap<>();
        for (final QueryScopeParam<?> param : params) {
            readVariables.put(param.getName(), param.getValue());
        }
        return Optional.of(new ConditionFilter(formula, composed, Collections.unmodifiableSet(resolvedColumns),
                Collections.unmodifiableMap(readVariables)));
    }

    @Override
    public boolean permitParallelization() {
        // If we have a vectorizable Python function or any Python inputs, then we must check for free-threaded Python
        // before using the default value of statelessness.
        final boolean usesPython =
                pythonFilter || usedInputs.stream().anyMatch(pp -> PyCallableWrapper.class.isAssignableFrom(pp.second)
                        || PyObject.class.isAssignableFrom(pp.second));
        if (usesPython) {
            if (!PythonFreeThreadUtil.isPythonFreeThreaded()) {
                return false;
            }
        }
        return QueryTable.STATELESS_FILTERS_BY_DEFAULT;
    }
}
