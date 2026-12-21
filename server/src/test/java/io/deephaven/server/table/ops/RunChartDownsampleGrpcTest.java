//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.table.ops;

import com.google.protobuf.UnknownFieldSet;
import io.deephaven.engine.util.TableTools;
import io.deephaven.proto.backplane.grpc.ExportedTableCreationResponse;
import io.deephaven.proto.backplane.grpc.RunChartDownsampleRequest;
import io.deephaven.proto.backplane.grpc.TableReference;
import io.deephaven.proto.util.ExportTicketHelper;
import io.grpc.Status.Code;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class RunChartDownsampleGrpcTest extends GrpcTableOperationTestBase<RunChartDownsampleRequest> {

    @Override
    public ExportedTableCreationResponse send(final RunChartDownsampleRequest request) {
        return channel().tableBlocking().runChartDownsample(request);
    }

    private int nextExportId = 1;

    private RunChartDownsampleRequest.Builder request() {
        final TableReference source = ref(TableTools.emptyTable(1000).view(
                "X = (long) ii",
                "T = DateTimeUtils.epochNanosToInstant(ii)",
                "Y = ii * 2.0",
                "A = new int[] {(int) ii}",
                "D = ii == 500 ? 0L : ii"));
        return RunChartDownsampleRequest.newBuilder()
                .setResultId(ExportTicketHelper.wrapExportIdInTicket(nextExportId++))
                .setSourceId(source)
                .setPixelCount(100)
                .setXColumnName("X")
                .addYColumnNames("Y");
    }

    private static RunChartDownsampleRequest.ZoomRange zoomRange(final long min, final long max) {
        return RunChartDownsampleRequest.ZoomRange.newBuilder().setMinDateNanos(min).setMaxDateNanos(max).build();
    }

    @Test
    public void downsample() {
        final ExportedTableCreationResponse response = send(request().build());
        assertThat(response.getSuccess()).isTrue();
        assertThat(response.getIsStatic()).isTrue();
        assertThat(response.getSize()).isPositive().isLessThan(1000);
    }

    @Test
    public void downsampleInstantWithZoomRange() {
        final ExportedTableCreationResponse response =
                send(request().setXColumnName("T").setZoomRange(zoomRange(100, 200)).build());
        assertThat(response.getSuccess()).isTrue();
    }

    @Test
    public void missingSourceId() {
        assertError(request().clearSourceId().build(), Code.INVALID_ARGUMENT, "must have field source_id");
    }

    @Test
    public void nonPositivePixelCount() {
        assertError(request().setPixelCount(0).build(), Code.INVALID_ARGUMENT, "Pixel count must be between");
        assertError(request().setPixelCount(-1).build(), Code.INVALID_ARGUMENT, "Pixel count must be between");
    }

    @Test
    public void hugePixelCount() {
        assertError(request().setPixelCount(Integer.MAX_VALUE).build(), Code.INVALID_ARGUMENT,
                "Pixel count must be between");
    }

    @Test
    public void emptyZoomRange() {
        assertError(request().setZoomRange(zoomRange(100, 100)).build(), Code.INVALID_ARGUMENT,
                "must be less than its end");
        assertError(request().setZoomRange(zoomRange(200, 100)).build(), Code.INVALID_ARGUMENT,
                "must be less than its end");
    }

    @Test
    public void incompleteZoomRange() {
        assertError(request().setZoomRange(RunChartDownsampleRequest.ZoomRange.newBuilder().setMinDateNanos(100))
                .build(), Code.INVALID_ARGUMENT, "Zoom range must have both");
    }

    @Test
    public void unknownZoomRangeField() {
        final RunChartDownsampleRequest.ZoomRange zoomRange = zoomRange(100, 200).toBuilder()
                .setUnknownFields(UnknownFieldSet.newBuilder()
                        .addField(99, UnknownFieldSet.Field.newBuilder().addVarint(1).build())
                        .build())
                .build();
        assertError(request().setZoomRange(zoomRange).build(), Code.INVALID_ARGUMENT, "unknown field");
    }

    @Test
    public void missingXColumn() {
        // an unset string field arrives as the empty string
        assertError(request().clearXColumnName().build(), Code.INVALID_ARGUMENT, "No X column specified");
    }

    @Test
    public void emptyYColumn() {
        assertError(request().addYColumnNames("").build(), Code.INVALID_ARGUMENT, "Empty Y column name");
    }

    @Test
    public void noYColumns() {
        assertError(request().clearYColumnNames().build(), Code.INVALID_ARGUMENT, "No Y columns specified");
    }

    @Test
    public void duplicateYColumns() {
        // a Y column named more than once is downsampled once
        final ExportedTableCreationResponse once = send(request().build());
        final ExportedTableCreationResponse twice = send(request().addYColumnNames("Y").build());
        assertThat(twice.getSuccess()).isTrue();
        assertThat(twice.getSize()).isEqualTo(once.getSize());
    }

    @Test
    public void unknownColumns() {
        // Export-time errors are sanitized to "Details Logged w/ID" with the INVALID_ARGUMENT status preserved
        assertError(request().setXColumnName("Q").build(), Code.INVALID_ARGUMENT, "Details Logged w/ID");
        assertError(request().addYColumnNames("Q").build(), Code.INVALID_ARGUMENT, "Details Logged w/ID");
    }

    @Test
    public void unsupportedColumnTypes() {
        assertError(request().setXColumnName("Y").build(), Code.INVALID_ARGUMENT, "Details Logged w/ID");
        assertError(request().addYColumnNames("A").build(), Code.INVALID_ARGUMENT, "Details Logged w/ID");
    }

    @Test
    public void unsortedXColumn() {
        // X runs 0-499, then 0, then 501-999: out of order, though the last value is above the first
        assertError(request().setXColumnName("D").build(), Code.INVALID_ARGUMENT, "Details Logged w/ID");
    }
}
