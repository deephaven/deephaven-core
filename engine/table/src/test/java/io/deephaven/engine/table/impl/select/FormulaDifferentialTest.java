//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.QueryCompilerRequestProcessor;
import io.deephaven.engine.table.impl.select.FormulaDifferentialLibrary.Pt;
import io.deephaven.engine.table.impl.select.FormulaDifferentialLibrary.Tag;
import io.deephaven.engine.table.impl.util.ColumnHolder;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import io.deephaven.vector.IntVector;
import io.deephaven.vector.IntVectorDirect;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static io.deephaven.engine.util.TableTools.booleanCol;
import static io.deephaven.engine.util.TableTools.byteCol;
import static io.deephaven.engine.util.TableTools.charCol;
import static io.deephaven.engine.util.TableTools.col;
import static io.deephaven.engine.util.TableTools.doubleCol;
import static io.deephaven.engine.util.TableTools.floatCol;
import static io.deephaven.engine.util.TableTools.instantCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.longCol;
import static io.deephaven.engine.util.TableTools.shortCol;
import static io.deephaven.engine.util.TableTools.stringCol;
import static io.deephaven.util.QueryConstants.NULL_BYTE;
import static io.deephaven.util.QueryConstants.NULL_CHAR;
import static io.deephaven.util.QueryConstants.NULL_DOUBLE;
import static io.deephaven.util.QueryConstants.NULL_FLOAT;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static io.deephaven.util.QueryConstants.NULL_LONG;
import static io.deephaven.util.QueryConstants.NULL_SHORT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Differential test of formula evaluation: random and corpus expressions evaluated by pairs of evaluators whose results
 * must agree. Today the pairs are the javac and kernel formula backends, and a formula against the same expression
 * inside a filter. Later steps add oracles for the refactored parser and the new backend.
 * <p>
 * Seed and count come from the system properties {@code dh.formulaDifferential.seed} and
 * {@code dh.formulaDifferential.count}, or the environment variables {@code DH_FORMULA_DIFFERENTIAL_SEED} and
 * {@code DH_FORMULA_DIFFERENTIAL_COUNT} (Gradle does not pass {@code -D} to the test JVM). A failure lists every new
 * disagreement with the seed that produced it; add the expression to {@code formula-differential-corpus.txt} so it is
 * checked on every run. Disagreements listed in {@code formula-differential-known.txt} are printed and do not fail.
 */
public class FormulaDifferentialTest {

    private static final long SEED = Long.parseLong(setting("seed", "24517"));
    private static final int COUNT = Integer.parseInt(setting("count", "200"));
    private static final int MAX_DEPTH = 3;
    private static final int BATCH = 50;

    /** The system property dh.formulaDifferential.NAME, else the environment variable DH_FORMULA_DIFFERENTIAL_NAME. */
    private static String setting(final String name, final String defaultValue) {
        final String property = System.getProperty("dh.formulaDifferential." + name);
        if (property != null) {
            return property;
        }
        final String env = System.getenv("DH_FORMULA_DIFFERENTIAL_" + name.toUpperCase());
        return env != null ? env : defaultValue;
    }

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    @Before
    public void setUpScope() {
        ExecutionContext.getContext().getQueryLibrary().importStatic(FormulaDifferentialLibrary.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(Pt.class);
        ExecutionContext.getContext().getQueryLibrary().importClass(Tag.class);
        QueryScope.addParam("bi", Integer.valueOf(3));
        QueryScope.addParam("bl", Long.valueOf(-4L));
        QueryScope.addParam("bd", Double.valueOf(2.5));
        QueryScope.addParam("bc", Character.valueOf('q'));
        QueryScope.addParam("bz", Boolean.FALSE);
        QueryScope.addParam("bb", Byte.valueOf((byte) 2));
        QueryScope.addParam("bs", Short.valueOf((short) -3));
        QueryScope.addParam("bf", Float.valueOf(1.5f));
        // boxes holding Deephaven null values
        QueryScope.addParam("bm", Integer.valueOf(NULL_INT));
        QueryScope.addParam("bnc", Character.valueOf(NULL_CHAR));
        QueryScope.addParam("bnd", Double.valueOf(NULL_DOUBLE));
        QueryScope.addParam("pnull", null);
        QueryScope.addParam("pstr", "xy");
        QueryScope.addParam("pp", new Pt(1, 0.5));
    }

    /** Eight rows: ordinary values, negatives, nulls (row 2), zeros and -0.0, near-minimum, maximum, NaN. */
    static Table source() {
        return TableTools.newTable(
                byteCol("B", (byte) 1, (byte) -2, NULL_BYTE, (byte) 0, (byte) -127, Byte.MAX_VALUE, (byte) 3,
                        (byte) 5),
                shortCol("S", (short) 1, (short) -2, NULL_SHORT, (short) 0, (short) -32767, Short.MAX_VALUE,
                        (short) 3, (short) 5),
                intCol("I", 1, -2, NULL_INT, 0, -Integer.MAX_VALUE, Integer.MAX_VALUE, 3, 5),
                longCol("L", 1L, -2L, NULL_LONG, 0L, -Long.MAX_VALUE, Long.MAX_VALUE, 3L, 5L),
                floatCol("F", 1.5f, -2.5f, NULL_FLOAT, -0.0f, Math.nextUp(-Float.MAX_VALUE), Float.MAX_VALUE,
                        Float.NaN, 0.25f),
                doubleCol("D", 1.5, -2.5, NULL_DOUBLE, -0.0, Math.nextUp(-Double.MAX_VALUE), Double.MAX_VALUE,
                        Double.NaN, 0.25),
                charCol("C", 'a', 'B', NULL_CHAR, '0', (char) 1, (char) (Character.MAX_VALUE - 1), 'z', 'q'),
                booleanCol("Z", true, false, null, true, false, true, null, false),
                stringCol("Str", "a", "B", null, "", "ab", "zz", "aB", "q"),
                instantCol("T", Instant.ofEpochSecond(1), Instant.ofEpochSecond(-2), null, Instant.EPOCH,
                        Instant.ofEpochSecond(-1_000_000_000L), Instant.ofEpochSecond(4_000_000_000L),
                        Instant.ofEpochSecond(3), Instant.ofEpochSecond(5)),
                col("BD", new BigDecimal("1.5"), new BigDecimal("-2"), null, BigDecimal.ZERO, new BigDecimal("-1e40"),
                        new BigDecimal("1e40"), new BigDecimal("3"), new BigDecimal("0.25")),
                col("IA", new int[] {1, 2}, new int[0], null, new int[] {0}, new int[] {-1}, new int[] {5, 6, 7},
                        new int[] {3}, new int[] {9, 9}),
                new ColumnHolder<>("IV", IntVector.class, int.class, false, new IntVectorDirect(1, 2),
                        new IntVectorDirect(), null, new IntVectorDirect(0), new IntVectorDirect(-1),
                        new IntVectorDirect(5, 6, 7), new IntVectorDirect(3), new IntVectorDirect(9, 9)),
                col("P", new Pt(1, 1.5), new Pt(-2, 0.0), null, new Pt(0, -0.0), new Pt(7, 2.0),
                        new Pt(2, Double.NaN), new Pt(3, 3.0), new Pt(1, 1.5)),
                col("Tg", new Tag("a"), new Tag(""), null, new Tag("bb"), new Tag("x"), new Tag("yy"), new Tag(""),
                        new Tag("q")));
    }

    /** What one expression gave as a formula: a rejection, or its column type and each row's value or exception. */
    static final class Outcome {
        final String rejection;
        /** The whole root message of a rejection, for classifying it. */
        final String rejectionDetail;
        final Class<?> type;
        final List<Object> cells;

        private Outcome(final String rejection, final String rejectionDetail, final Class<?> type,
                final List<Object> cells) {
            this.rejection = rejection;
            this.rejectionDetail = rejectionDetail;
            this.type = type;
            this.cells = cells;
        }

        static Outcome rejected(final Throwable e) {
            Throwable root = e;
            while (root.getCause() != null && root.getCause() != root) {
                root = root.getCause();
            }
            return new Outcome(rootDescription(e), String.valueOf(root.getMessage()), null, List.of());
        }

        boolean hasErrors() {
            return cells.stream().anyMatch(c -> c instanceof Thrown);
        }

        boolean agreesWith(final Outcome other) {
            if ((rejection == null) != (other.rejection == null)) {
                return false;
            }
            if (rejection != null) {
                return true;
            }
            if (!type.equals(other.type) || cells.size() != other.cells.size()) {
                return false;
            }
            for (int i = 0; i < cells.size(); i++) {
                if (!Objects.deepEquals(cells.get(i), other.cells.get(i))) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public String toString() {
            if (rejection != null) {
                return "rejected: " + rejection;
            }
            return type.getSimpleName() + " " + cells.stream().map(FormulaDifferentialTest::cellString)
                    .collect(Collectors.joining(", ", "[", "]"));
        }
    }

    /** A row whose evaluation threw; equal when the root exception classes are. */
    static final class Thrown {
        final String rootClass;

        Thrown(final Throwable e) {
            Throwable root = e;
            while (root.getCause() != null && root.getCause() != root) {
                root = root.getCause();
            }
            rootClass = root.getClass().getSimpleName();
        }

        @Override
        public boolean equals(final Object o) {
            return o instanceof Thrown && ((Thrown) o).rootClass.equals(rootClass);
        }

        @Override
        public int hashCode() {
            return rootClass.hashCode();
        }

        @Override
        public String toString() {
            return "!" + rootClass;
        }
    }

    private static String cellString(final Object cell) {
        if (cell instanceof int[]) {
            return Arrays.toString((int[]) cell);
        }
        return String.valueOf(cell);
    }

    private static String rootDescription(final Throwable e) {
        Throwable root = e;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + String.valueOf(root.getMessage()).lines()
                .filter(l -> !l.isBlank()).findFirst().orElse("");
    }

    /** Evaluates {@code expressions} as formulas with the given formula backend, compiling in batches. */
    static Map<String, Outcome> formulaOutcomes(final Table source, final List<String> expressions,
            final boolean useKernelFormulas) {
        final boolean saved = DhFormulaColumn.useKernelFormulasProperty;
        DhFormulaColumn.useKernelFormulasProperty = useKernelFormulas;
        try {
            final Map<String, Outcome> outcomes = new LinkedHashMap<>();
            for (int start = 0; start < expressions.size(); start += BATCH) {
                final List<String> batch = expressions.subList(start, Math.min(start + BATCH, expressions.size()));
                final String[] columns = new String[batch.size()];
                for (int j = 0; j < batch.size(); j++) {
                    columns[j] = "R" + j + " = " + batch.get(j);
                }
                Table view = null;
                try {
                    view = source.updateView(columns);
                } catch (final RuntimeException batchFailure) {
                    // one bad expression rejects the batch; evaluate each alone below
                }
                for (int j = 0; j < batch.size(); j++) {
                    if (view != null) {
                        outcomes.put(batch.get(j), read(view, "R" + j));
                        continue;
                    }
                    try {
                        outcomes.put(batch.get(j), read(source.updateView("R = " + batch.get(j)), "R"));
                    } catch (final RuntimeException e) {
                        outcomes.put(batch.get(j), Outcome.rejected(e));
                    }
                }
            }
            return outcomes;
        } finally {
            DhFormulaColumn.useKernelFormulasProperty = saved;
        }
    }

    private static Outcome read(final Table view, final String column) {
        final ColumnSource<?> source = view.getColumnSource(column);
        final List<Object> cells = new ArrayList<>();
        view.getRowSet().forAllRowKeys(k -> {
            try {
                cells.add(source.get(k));
            } catch (final RuntimeException e) {
                cells.add(new Thrown(e));
            }
        });
        return new Outcome(null, null, source.getType(), cells);
    }

    /** One disagreement between two evaluators, with its known kind or null if new. */
    static final class Finding {
        final String oracle;
        final String expression;
        final String detail;
        final String kind;

        Finding(final String oracle, final String expression, final String detail, final String kind) {
            this.oracle = oracle;
            this.expression = expression;
            this.detail = detail;
            this.kind = kind;
        }

        @Override
        public String toString() {
            return oracle + " | " + expression + " | " + detail + (kind == null ? "" : " | known: " + kind);
        }
    }

    /** A pair of evaluators that must agree on every expression. Steps 4 and 5 add implementations. */
    interface Oracle {
        String name();

        List<Finding> check(Table source, List<String> expressions);
    }

    /** The javac formula backend against the kernel formula backend: same rejections, types, values, exceptions. */
    static final class FormulaBackendOracle implements Oracle {
        @Override
        public String name() {
            return "javac vs kernel";
        }

        @Override
        public List<Finding> check(final Table source, final List<String> expressions) {
            final Map<String, Outcome> javac = formulaOutcomes(source, expressions, false);
            final Map<String, Outcome> kernel = formulaOutcomes(source, expressions, true);
            final List<Finding> findings = new ArrayList<>();
            for (final String expression : expressions) {
                final Outcome j = javac.get(expression);
                final Outcome k = kernel.get(expression);
                if (!j.agreesWith(k)) {
                    final boolean mixedArrays = j.rejection == null && k.rejection != null
                            && k.rejectionDetail
                                    .contains("VectorColumnWrapper cannot be cast to class io.deephaven.vector.");
                    findings.add(new Finding(name(), expression, "javac " + j + " / kernel " + k,
                            mixedArrays ? KERNEL_MIXED_ARRAYS : null));
                }
            }
            return findings;
        }
    }

    /**
     * Kernel formulas reading column arrays of two element types throw ClassCastException where javac formulas work
     * ({@code I_[0] + D_[0]}). Wrong, but permitted for now; kernels get no new work (Colin, 2026-12-11).
     */
    static final String KERNEL_MIXED_ARRAYS = "kernel-mixed-column-arrays";

    /**
     * A conditional typed wider by the parser than by javac fills the formula's column by plain Java widening, so a
     * null short becomes -32768, not null, while the filter sees the null. The parser narrows a branch beside an int
     * literal as javac does, but not beside a wider constant expression: {@code c ? S : 1 + 1} is int to the parser,
     * short to javac. Known (Colin, 2026-12-11; narrowing beside a literal, 2026-12-22).
     */
    static final String CONDITIONAL_NULL_WIDENING = "conditional-null-widening";

    /** The values a narrower type's Deephaven null value has once widened plainly. */
    private static final Set<Object> WIDENED_NULLS = Set.of(
            (int) NULL_BYTE, (int) NULL_SHORT, (int) NULL_CHAR,
            (long) NULL_BYTE, (long) NULL_SHORT, (long) NULL_CHAR, (long) NULL_INT,
            (double) NULL_FLOAT);

    /** True when every row the equality filter dropped holds, in the formula, a narrower type's widened null. */
    private static boolean losesNarrowerNull(final Outcome formula, final Object kept) {
        if (!(kept instanceof List)) {
            return false;
        }
        boolean any = false;
        for (int r = 0; r < formula.cells.size(); r++) {
            if (!((List<?>) kept).contains((long) r)) {
                if (!WIDENED_NULLS.contains(formula.cells.get(r))) {
                    return false;
                }
                any = true;
            }
        }
        return any;
    }

    /**
     * A formula against the same expression inside a filter. Without row errors, the filter comparing the expression
     * with the formula's value (equal, or both null) keeps every row, and a {@code Boolean} expression without nulls
     * keeps exactly its true rows. With row errors, the filter throws one of the same root exceptions. A rejected
     * formula is a rejected filter, or a filter that throws the same root exception while filtering: a formula can fail
     * when it is created (a constant expression is evaluated eagerly) where the filter fails on the first row.
     * <p>
     * Same exception is agreement here. Comparing against new code (step 5), confirmed valid behavior where javac threw
     * is an acceptable replacement.
     */
    static final class FormulaFilterOracle implements Oracle {
        @Override
        public String name() {
            return "formula vs filter";
        }

        @Override
        public List<Finding> check(final Table source, final List<String> expressions) {
            final Map<String, Outcome> formulas = formulaOutcomes(source, expressions, false);
            final List<Finding> findings = new ArrayList<>();
            final List<String> clean = new ArrayList<>();
            for (final String expression : expressions) {
                final Outcome formula = formulas.get(expression);
                if (formula.rejection != null) {
                    final Object filter = filterResult(source, expression);
                    final boolean sameException = filter instanceof Thrown
                            && formula.rejection.startsWith(((Thrown) filter).rootClass + ":");
                    if (!(filter instanceof Outcome) && !sameException) {
                        findings.add(new Finding(name(), expression,
                                "formula " + formula + " / filter accepted, kept " + filter, null));
                    }
                } else if (formula.hasErrors()) {
                    final Object filter = filterResult(source, "java.util.Objects.equals((" + expression + "), null)");
                    if (!(filter instanceof Thrown) || !formula.cells.contains(filter)) {
                        findings.add(new Finding(name(), expression, "formula " + formula + " / filter " + filter,
                                null));
                    }
                } else {
                    clean.add(expression);
                }
            }
            findings.addAll(checkClean(source, clean, formulas));
            return findings;
        }

        private List<Finding> checkClean(final Table source, final List<String> expressions,
                final Map<String, Outcome> formulas) {
            final List<Finding> findings = new ArrayList<>();
            final List<Long> all = new ArrayList<>();
            for (long i = 0; i < source.size(); i++) {
                all.add(i);
            }
            for (int start = 0; start < expressions.size(); start += BATCH) {
                final List<String> batch = expressions.subList(start, Math.min(start + BATCH, expressions.size()));
                final String[] columns = new String[batch.size()];
                for (int j = 0; j < batch.size(); j++) {
                    columns[j] = "R" + j + " = " + batch.get(j);
                }
                // materialize the formula values so the filter does not evaluate the formula again
                final Table withValues = source.update(columns);
                for (int j = 0; j < batch.size(); j++) {
                    final String expression = batch.get(j);
                    final String value = "R" + j;
                    // equal, or both null, or the same number in different box types (conditional typing, pinned in
                    // FormulaConditionalTypingTest)
                    final Object kept = filterResult(withValues, "java.util.Objects.equals((" + expression + "), "
                            + value + ") || (isNull((java.lang.Object) (" + expression + ")) && isNull(" + value
                            + ")) || dlNumEq((java.lang.Object) (" + expression + "), (java.lang.Object) " + value
                            + ")");
                    if (!all.equals(kept)) {
                        findings.add(new Finding(name(), expression,
                                "formula " + formulas.get(expression) + " / equality filter kept " + kept,
                                losesNarrowerNull(formulas.get(expression), kept) ? CONDITIONAL_NULL_WIDENING
                                        : null));
                    }
                    final Outcome formula = formulas.get(expression);
                    if ((formula.type == Boolean.class || formula.type == boolean.class)
                            && formula.cells.stream().allMatch(Objects::nonNull)) {
                        final List<Long> trueRows = new ArrayList<>();
                        for (int r = 0; r < formula.cells.size(); r++) {
                            if (Boolean.TRUE.equals(formula.cells.get(r))) {
                                trueRows.add((long) r);
                            }
                        }
                        final Object predicateKept = filterResult(source, expression);
                        if (!trueRows.equals(predicateKept)) {
                            findings.add(new Finding(name(), expression,
                                    "formula " + formula + " / predicate filter kept " + predicateKept, null));
                        }
                    }
                }
            }
            return findings;
        }
    }

    /**
     * The row positions {@code predicate} keeps as a filter over {@code source}, a {@link Thrown} if evaluation threw,
     * or a rejected {@link Outcome} if it did not compile.
     */
    static Object filterResult(final Table source, final String predicate) {
        final WhereFilter filter;
        try {
            filter = ConditionFilter.createConditionFilter(predicate);
            filter.init(source.getDefinition(), QueryCompilerRequestProcessor.immediate());
        } catch (final RuntimeException e) {
            return Outcome.rejected(e);
        }
        try {
            final List<Long> kept = new ArrayList<>();
            source.where(filter).getRowSet().forAllRowKeys(kept::add);
            return kept;
        } catch (final RuntimeException e) {
            return new Thrown(e);
        }
    }

    private static final List<Oracle> ORACLES = List.of(new FormulaBackendOracle(), new FormulaFilterOracle());

    /**
     * Fails on any finding not listed in the known file, and on any listed expression that no longer disagrees. Known
     * findings are printed.
     */
    private static void assertAgree(final String what, final List<String> expressions) {
        final Table source = source();
        final List<Finding> findings = new ArrayList<>();
        for (final Oracle oracle : ORACLES) {
            findings.addAll(oracle.check(source, expressions));
        }
        final Map<String, String> knownExpressions = knownExpressions();
        final List<String> problems = new ArrayList<>();
        final List<String> known = new ArrayList<>();
        for (final Finding finding : findings) {
            final String kind = finding.kind != null ? finding.kind : knownExpressions.get(finding.expression);
            (kind == null ? problems : known)
                    .add(finding + (finding.kind == null && kind != null ? " | known: " + kind : ""));
        }
        for (final String expression : expressions) {
            if (knownExpressions.containsKey(expression)
                    && findings.stream().noneMatch(f -> f.expression.equals(expression))) {
                problems.add("listed as known (" + knownExpressions.get(expression) + ") but agrees now: "
                        + expression);
            }
        }
        System.out.println(what + ": " + known.size() + " known disagreements\n" + String.join("\n", known));
        if (!problems.isEmpty()) {
            fail(what + ": " + problems.size() + " new disagreements\n" + String.join("\n", problems));
        }
    }

    private static List<String> resourceLines(final String name) {
        final InputStream in = FormulaDifferentialTest.class.getResourceAsStream(name);
        if (in == null) {
            throw new IllegalStateException(name + " not found");
        }
        try (final BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            return reader.lines().map(String::trim).filter(l -> !l.isEmpty() && !l.startsWith("#"))
                    .collect(Collectors.toList());
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static List<String> corpus() {
        return resourceLines("formula-differential-corpus.txt");
    }

    /** Expressions with a known disagreement no classifier recognizes, mapped to the kind: "kind | expression". */
    static Map<String, String> knownExpressions() {
        final Map<String, String> known = new LinkedHashMap<>();
        for (final String line : resourceLines("formula-differential-known.txt")) {
            final int bar = line.indexOf(" | ");
            known.put(line.substring(bar + 3), line.substring(0, bar));
        }
        return known;
    }

    static List<String> generated(final long seed, final int count) {
        final FormulaExpressionGenerator generator = new FormulaExpressionGenerator(seed, MAX_DEPTH);
        final List<String> expressions = new ArrayList<>();
        while (expressions.size() < count) {
            final String expression = generator.next();
            if (!expressions.contains(expression)) {
                expressions.add(expression);
            }
        }
        return expressions;
    }

    // The harness reads values, exceptions and rejections, and notices when two outcomes differ.
    @Test
    public void harnessReadsOutcomes() {
        final Map<String, Outcome> outcomes =
                formulaOutcomes(source(), List.of("I + 1", "IA[0]", "nosuchname"), false);
        assertEquals("int [2, -1, null, 1, -2147483646, null, 4, 6]", outcomes.get("I + 1").toString());
        assertEquals("int [1, !ArrayIndexOutOfBoundsException, !NullPointerException, 0, -1, 5, 3, 9]",
                outcomes.get("IA[0]").toString());
        assertEquals("rejected", outcomes.get("nosuchname").toString().substring(0, 8));
        assertTrue(outcomes.get("I + 1").agreesWith(outcomes.get("I + 1")));
        assertFalse(outcomes.get("I + 1").agreesWith(outcomes.get("IA[0]")));
    }

    @Test
    public void corpusAgrees() {
        assertAgree("corpus", corpus());
    }

    @Test
    public void generatedExpressionsAgree() {
        assertAgree("seed " + SEED + ", " + COUNT + " expressions", generated(SEED, COUNT));
    }
}
