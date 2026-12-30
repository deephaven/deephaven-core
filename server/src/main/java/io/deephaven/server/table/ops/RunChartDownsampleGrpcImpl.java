//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.table.ops;

import com.google.rpc.Code;
import io.deephaven.auth.codegen.impl.TableServiceContextualAuthWiring;
import io.deephaven.base.verify.Assert;
import io.deephaven.clientsupport.plotdownsampling.RunChartDownsample;
import io.deephaven.engine.table.Table;
import io.deephaven.proto.backplane.grpc.BatchTableRequest;
import io.deephaven.proto.backplane.grpc.RunChartDownsampleRequest;
import io.deephaven.proto.util.Exceptions;
import io.deephaven.server.grpc.Common;
import io.deephaven.server.grpc.GrpcErrorHelper;
import io.deephaven.server.session.SessionState;
import io.grpc.StatusRuntimeException;

import javax.inject.Inject;
import java.util.List;

public class RunChartDownsampleGrpcImpl extends GrpcTableOperation<RunChartDownsampleRequest> {
    @Inject
    protected RunChartDownsampleGrpcImpl(final TableServiceContextualAuthWiring authWiring) {
        super(authWiring::checkPermissionRunChartDownsample, BatchTableRequest.Operation::getRunChartDownsample,
                RunChartDownsampleRequest::getResultId, RunChartDownsampleRequest::getSourceId);
    }

    @Override
    public void validateRequest(final RunChartDownsampleRequest request) throws StatusRuntimeException {
        GrpcErrorHelper.checkHasField(request, RunChartDownsampleRequest.SOURCE_ID_FIELD_NUMBER);
        GrpcErrorHelper.checkHasNoUnknownFields(request);
        Common.validate(request.getSourceId());
        if (request.hasZoomRange()) {
            final RunChartDownsampleRequest.ZoomRange zoomRange = request.getZoomRange();
            GrpcErrorHelper.checkHasNoUnknownFields(zoomRange);
            if (!zoomRange.hasMinDateNanos() || !zoomRange.hasMaxDateNanos()) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Zoom range must have both min_date_nanos and max_date_nanos");
            }
        }
        try {
            // checks the pixel count, column names and zoom range
            makeDownsample(request);
        } catch (final IllegalArgumentException e) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, e.getMessage());
        }
    }

    @Override
    public Table create(final RunChartDownsampleRequest request,
            final List<SessionState.ExportObject<Table>> sourceTables) {
        Assert.eq(sourceTables.size(), "sourceTables.size()", 1);

        final Table parent = sourceTables.get(0).get();
        return parent.apply(makeDownsample(request));
    }

    private static RunChartDownsample makeDownsample(final RunChartDownsampleRequest request) {
        final long[] zoomRange;
        if (request.hasZoomRange()) {
            zoomRange = new long[] {
                    request.getZoomRange().getMinDateNanos(),
                    request.getZoomRange().getMaxDateNanos()
            };
        } else {
            zoomRange = null;
        }
        return new RunChartDownsample(
                request.getPixelCount(),
                zoomRange,
                request.getXColumnName(),
                request.getYColumnNamesList().toArray(String[]::new));
    }
}
