//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl;

import io.deephaven.engine.table.Table;
import io.deephaven.engine.testutil.generator.DoubleGenerator;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.engine.util.TableTools;
import io.deephaven.engine.table.impl.select.DownsampledWhereFilter;
import org.junit.Rule;
import io.deephaven.engine.testutil.generator.SortedInstantGenerator;
import org.junit.Test;

import java.time.Instant;
import java.util.Arrays;
import java.util.Random;
import java.util.stream.IntStream;

import static io.deephaven.engine.testutil.TstUtils.*;

public class TestDownsampledWhereFilter {
    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    @Test
    public void testDownsampledWhere() {
        Random random = new Random(42);
        int size = 1000;

        final QueryTable table = getTable(false, size, random, initColumnInfos(new String[] {"Timestamp", "doubleCol"},
                new SortedInstantGenerator(DateTimeUtils.parseInstant("2015-09-11T09:30:00 NY"),
                        DateTimeUtils.parseInstant("2015-09-11T10:00:00 NY")),
                new DoubleGenerator(0, 100)));

        Table downsampled = table.where(new DownsampledWhereFilter("Timestamp", 60_000_000_000L));
        Table standardWay =
                table.updateView("TimeBin=upperBin(Timestamp, 60000000000)").lastBy("TimeBin").dropColumns("TimeBin");

        TableTools.showWithRowSet(downsampled);
        TableTools.showWithRowSet(standardWay);

        assertTableEquals(downsampled, standardWay);
    }

    @Test
    public void testDownsampledWhereLowerFirst() {
        Random random = new Random(42);
        int size = 1000;

        final QueryTable table = getTable(false, size, random, initColumnInfos(new String[] {"Timestamp", "doubleCol"},
                new SortedInstantGenerator(DateTimeUtils.parseInstant("2015-09-11T09:30:00 NY"),
                        DateTimeUtils.parseInstant("2015-09-11T10:00:00 NY")),
                new DoubleGenerator(0, 100)));

        Table downsampled = table.where(new DownsampledWhereFilter("Timestamp", 60_000_000_000L,
                DownsampledWhereFilter.SampleOrder.LOWERFIRST));
        Table standardWay =
                table.updateView("TimeBin=lowerBin(Timestamp, 60000000000)").firstBy("TimeBin").dropColumns("TimeBin");

        TableTools.showWithRowSet(downsampled);
        TableTools.showWithRowSet(standardWay);

        assertTableEquals(downsampled, standardWay);
    }

    @Test
    public void testDownsampledWhereSmallTables() {
        final Instant start = DateTimeUtils.parseInstant("2024-01-01T00:00:00 NY");
        final Instant[] timestamps = {
                start,
                DateTimeUtils.plus(start, DateTimeUtils.SECOND),
                DateTimeUtils.plus(start, 45 * DateTimeUtils.SECOND),
        };
        for (int size = 0; size <= timestamps.length; ++size) {
            final Instant[] prefix = Arrays.copyOf(timestamps, size);
            final int[] ids = IntStream.range(0, size).toArray();
            final Table table = TableTools.newTable(TableTools.instantCol("Timestamp", prefix),
                    TableTools.intCol("Id", ids));

            final Table upperLast = table.where(new DownsampledWhereFilter("Timestamp", 30 * DateTimeUtils.SECOND,
                    DownsampledWhereFilter.SampleOrder.UPPERLAST));
            assertTableEquals(
                    table.updateView("TimeBin=upperBin(Timestamp, 30 * SECOND)").lastBy("TimeBin")
                            .dropColumns("TimeBin"),
                    upperLast);

            final Table lowerFirst = table.where(new DownsampledWhereFilter("Timestamp", 30 * DateTimeUtils.SECOND,
                    DownsampledWhereFilter.SampleOrder.LOWERFIRST));
            assertTableEquals(
                    table.updateView("TimeBin=lowerBin(Timestamp, 30 * SECOND)").firstBy("TimeBin")
                            .dropColumns("TimeBin"),
                    lowerFirst);
        }
    }

    /**
     * Null timestamps form one bin, as they do for the equivalent lowerBin and firstBy, or upperBin and lastBy,
     * aggregations.
     */
    @Test
    public void testNullTimestampsFormOneBin() {
        final long minute = DateTimeUtils.MINUTE;
        final Table source = TableTools.newTable(
                TableTools.instantCol("Timestamp", null, null, DateTimeUtils.epochNanosToInstant(minute + 1),
                        DateTimeUtils.epochNanosToInstant(minute + 2),
                        DateTimeUtils.epochNanosToInstant(2 * minute + 1)),
                TableTools.intCol("Int", 1, 2, 3, 4, 5));
        for (final int size : new int[] {2, 5}) {
            final Table input = source.head(size);
            assertTableEquals(
                    input.updateView("Bin = lowerBin(Timestamp, " + minute + "L)").firstBy("Bin").dropColumns("Bin"),
                    input.where(new DownsampledWhereFilter("Timestamp", minute,
                            DownsampledWhereFilter.SampleOrder.LOWERFIRST)));
            assertTableEquals(
                    input.updateView("Bin = upperBin(Timestamp, " + minute + "L)").lastBy("Bin").dropColumns("Bin"),
                    input.where(new DownsampledWhereFilter("Timestamp", minute)));
        }
    }
}
