//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.context.QueryScope;
import io.deephaven.engine.table.impl.select.sample.Formula;
import io.deephaven.engine.table.impl.select.sample.FormulaKernel;
import io.deephaven.engine.util.TableTools;
import io.deephaven.engine.table.impl.util.ModelFileGenerator;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.util.SafeCloseable;
import org.jetbrains.annotations.NotNull;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertTrue;

public class TestFormulaColumnGeneration {
    // This is not actually a "Test", and for that reason "// @Test" is commented out.
    // The reason this is here is that this is a convenient place to put the code that
    // generates the "golden master" files tested by the "validateFiles" test. The generate
    // code only needs to be run when the formula generation code changes, and only after
    // some human believes that the code is correct. When that happens the process
    // is:
    // 1. Once the formula generation code is believed to be correct, uncomment @Test for this test case below.
    // 2. Run this test case once to generate new "golden master" files.
    // 3. Comment this "test" back out
    // 4. Confirm that the modified files pass the "validateFiles" case.
    // 4. Check in the modified "golden master" files.
    // @Test
    public void generateFiles() throws FileNotFoundException {
        final DhFormulaColumn fc = (DhFormulaColumn) getFormulaColumn();
        new ModelFileGenerator(Formula.class).generateFile(fc.generateClassBody());
        new ModelFileGenerator(FormulaKernel.class).generateFile(fc.generateKernelClassBody());
    }

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    private SafeCloseable executionContext;

    @Before
    public void setUp() {
        executionContext = ExecutionContext.newBuilder()
                .newQueryLibrary("DEFAULT")
                .captureQueryCompiler()
                .captureQueryScope()
                .build().open();
    }

    @After
    public void tearDown() {
        executionContext.close();
    }

    @Test
    public void validateFiles() throws IOException {
        final DhFormulaColumn fc = (DhFormulaColumn) getFormulaColumn();
        new ModelFileGenerator(Formula.class).validateFile(fc.generateClassBody());
        new ModelFileGenerator(FormulaKernel.class).validateFile(fc.generateKernelClassBody());
    }

    // A time literal reaches the generated class as a parameter, like a query-scope variable, not as an initializer
    // that parses the literal.
    @Test
    public void timeLiteralsAreParameters() {
        final Table table = TableTools.emptyTable(10).updateView("II=ii");
        final FormulaColumn fc = FormulaColumn.createFormulaColumn("Value", "II == 0 ? 'PT1s' : 'PT2s'");
        fc.initInputs(table.getRowSet(), table.getColumnSourceMap());
        final String body = ((DhFormulaColumn) fc).generateClassBody();
        final List<String> problems = new ArrayList<>();
        for (final String field : List.of("_duration0", "_duration1")) {
            if (!body.contains("private final java.time.Duration " + field + ";")) {
                problems.add("no parameter field " + field);
            }
        }
        if (body.contains("parseDuration")) {
            problems.add("parses a literal");
        }
        assertTrue(String.join(", ", problems) + "\n" + body, problems.isEmpty());
    }

    @NotNull
    private static FormulaColumn getFormulaColumn() {
        QueryScope.addParam("q", 7);
        final Table table = TableTools.emptyTable(10).updateView("I=i", "II=ii");
        // final DhFormulaColumn fc = new DhFormulaColumn("Value", "i + 3");
        // final DhFormulaColumn fc = new DhFormulaColumn("Value", "12345");
        // final DhFormulaColumn fc = new DhFormulaColumn("Value", "k * i * ii");
        // final DhFormulaColumn fc = new DhFormulaColumn("Value", "'2019-04-11T09:30 NY'");
        final FormulaColumn fc = FormulaColumn.createFormulaColumn("Value", "I * II + q * ii + II_[i - 1]");
        fc.initInputs(table.getRowSet(), table.getColumnSourceMap());
        return fc;
    }
}
