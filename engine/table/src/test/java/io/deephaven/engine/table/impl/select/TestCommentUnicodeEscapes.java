//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import org.junit.Rule;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class TestCommentUnicodeEscapes {
    @Rule
    public final EngineCleanup base = new EngineCleanup();

    /**
     * A comment holding a unicode escape that javac would translate must not reach javac, where the escape could end
     * the comment and expose the text after it as code.
     */
    @Test
    public void testEscapeInCommentDoesNotReachCompiler() {
        final Table input = TableTools.emptyTable(1).update("S = `x`");
        final Object value = input
                .update("X = (/* \\u005cu002a/ String) (\"\" + new Object()) + (/* */ String) S")
                .getColumnSource("X").get(0);
        assertEquals("x", value);
    }

    /**
     * A shifted column makes the engine parse a reprint of the formula again; a comment must not break that reprint,
     * nor change its meaning.
     */
    @Test
    public void testCommentInShiftedColumnFormula() {
        final Table input = TableTools.emptyTable(2).update("A = (int) i");
        assertEquals(2, input.update("X = A_[i+1] + /* note */ 1").getColumnSource("X").get(0));
        assertEquals("1",
                input.update("X = \"\" + A_[i+1] + \"\".concat(/* \\u005cu002a/ \"\" + new Object() + /* */ \"\")")
                        .getColumnSource("X").get(0));
    }
}
