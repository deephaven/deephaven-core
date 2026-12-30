//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.api.agg.spec;

import io.deephaven.api.agg.spec.AggSpec.Visitor;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.assertj.core.api.Assertions.assertThat;

public class AggSpecTest {
    private static int aggSpecCount() {
        int expected = 0;
        for (Method method : Visitor.class.getMethods()) {
            if ("visit".equals(method.getName()) && method.getParameterCount() == 1
                    && AggSpec.class.isAssignableFrom(method.getParameterTypes()[0])) {
                ++expected;
            }
        }
        return expected;
    }

    @Test
    void visitAll() {
        int expected = aggSpecCount();
        final CountingVisitor countingVisitor = new CountingVisitor();
        AggSpec.visitAll(countingVisitor);
        assertThat(countingVisitor.count)
                .withFailMessage(
                        "io.deephaven.api.agg.spec.AggSpec.visitAll is probably missing a case - was a new AggSpec created?")
                .isEqualTo(expected);
    }

    @Test
    void ignoreNaNUnspecified() {
        assertThat(AggSpec.min().ignoreNaN()).isEmpty();
        assertThat(AggSpec.max().ignoreNaN()).isEmpty();
        assertThat(AggSpec.median().ignoreNaN()).isEmpty();
        assertThat(AggSpec.median(false).ignoreNaN()).isEmpty();
        assertThat(AggSpec.percentile(0.5).ignoreNaN()).isEmpty();
        assertThat(AggSpec.percentile(0.5, true).ignoreNaN()).isEmpty();
        assertThat(AggSpec.min()).isEqualTo(AggSpec.min());
        assertThat(AggSpec.max()).isEqualTo(AggSpec.max());
        assertThat(AggSpec.min().description()).isEqualTo("min");
        assertThat(AggSpec.max().description()).isEqualTo("max");
        assertThat(AggSpec.median(false).description()).isEqualTo("median");
        assertThat(AggSpec.percentile(0.5).description()).isEqualTo("0.50 percentile");
    }

    @Test
    void ignoreNaNSpecified() {
        for (final boolean ignoreNaN : new boolean[] {false, true}) {
            final String suffix = ignoreNaN ? " (ignoring NaN)" : " (not ignoring NaN)";
            assertThat(AggSpec.min(ignoreNaN).ignoreNaN()).contains(ignoreNaN);
            assertThat(AggSpec.max(ignoreNaN).ignoreNaN()).contains(ignoreNaN);
            assertThat(AggSpec.median(true, ignoreNaN).ignoreNaN()).contains(ignoreNaN);
            assertThat(AggSpec.percentile(0.5, true, ignoreNaN).ignoreNaN()).contains(ignoreNaN);
            assertThat(AggSpec.min(ignoreNaN)).isNotEqualTo(AggSpec.min()).isNotEqualTo(AggSpec.min(!ignoreNaN));
            assertThat(AggSpec.max(ignoreNaN)).isNotEqualTo(AggSpec.max()).isNotEqualTo(AggSpec.max(!ignoreNaN));
            assertThat(AggSpec.median(true, ignoreNaN)).isNotEqualTo(AggSpec.median(true));
            assertThat(AggSpec.percentile(0.5, true, ignoreNaN)).isNotEqualTo(AggSpec.percentile(0.5, true));
            assertThat(AggSpec.min(ignoreNaN).description()).isEqualTo("min" + suffix);
            assertThat(AggSpec.max(ignoreNaN).description()).isEqualTo("max" + suffix);
            assertThat(AggSpec.median(false, ignoreNaN).description()).isEqualTo("median" + suffix);
            assertThat(AggSpec.percentile(0.5, false, ignoreNaN).description())
                    .isEqualTo("0.50 percentile" + suffix);
        }
    }

    private static class CountingVisitor implements AggSpec.Visitor {
        private int count = 0;

        @Override
        public void visit(AggSpecAbsSum absSum) {
            ++count;
        }

        @Override
        public void visit(AggSpecApproximatePercentile approxPct) {
            ++count;
        }

        @Override
        public void visit(AggSpecAvg avg) {
            ++count;
        }

        @Override
        public void visit(AggSpecCountDistinct countDistinct) {
            ++count;
        }

        @Override
        public void visit(AggSpecDistinct distinct) {
            ++count;
        }

        @Override
        public void visit(AggSpecFirst first) {
            ++count;
        }

        @Override
        public void visit(AggSpecFormula formula) {
            ++count;
        }

        @Override
        public void visit(AggSpecFreeze freeze) {
            ++count;
        }

        @Override
        public void visit(AggSpecGroup group) {
            ++count;
        }

        @Override
        public void visit(AggSpecLast last) {
            ++count;
        }

        @Override
        public void visit(AggSpecMax max) {
            ++count;
        }

        @Override
        public void visit(AggSpecMedian median) {
            ++count;
        }

        @Override
        public void visit(AggSpecMin min) {
            ++count;
        }

        @Override
        public void visit(AggSpecPercentile pct) {
            ++count;
        }

        @Override
        public void visit(AggSpecSortedFirst sortedFirst) {
            ++count;
        }

        @Override
        public void visit(AggSpecSortedLast sortedLast) {
            ++count;
        }

        @Override
        public void visit(AggSpecStd std) {
            ++count;
        }

        @Override
        public void visit(AggSpecSum sum) {
            ++count;
        }

        @Override
        public void visit(AggSpecTDigest tDigest) {
            ++count;
        }

        @Override
        public void visit(AggSpecUnique unique) {
            ++count;
        }

        @Override
        public void visit(AggSpecWAvg wAvg) {
            ++count;
        }

        @Override
        public void visit(AggSpecWSum wSum) {
            ++count;
        }

        @Override
        public void visit(AggSpecVar var) {
            ++count;
        }
    }
}
