//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.web;

import com.google.gwt.junit.tools.GWTTestSuite;
import io.deephaven.web.client.api.*;
import io.deephaven.web.client.api.grpc.GrpcTransportTestGwt;
import io.deephaven.web.client.api.storage.JsStorageServiceTestGwt;
import io.deephaven.web.client.api.subscription.ConcurrentTableTestGwt;
import io.deephaven.web.client.api.subscription.TableSubscriptionTestGwt;
import io.deephaven.web.client.api.subscription.ViewportDeltaTestGwt;
import io.deephaven.web.client.api.subscription.ViewportTestGwt;
import io.deephaven.web.client.api.widget.plot.ChartDataTestGwt;
import io.deephaven.web.client.api.widget.plot.JsFigureTestGwt;
import io.deephaven.web.client.fu.LazyPromiseTestGwt;
import junit.framework.Test;
import junit.framework.TestSuite;

public class ClientIntegrationTestSuite extends GWTTestSuite {
    public static Test suite() {
        TestSuite suite = new TestSuite("Deephaven JS API Integration Test Suite");

        // This test doesn't actually talk to the server.
        // Disabled for now, we don't have good toString on the FilterCondition/FilterValue types.
        // suite.addTestSuite(FilterConditionTestGwt.class);

        // Actual integration tests
        suite.addTestSuite(ViewportTestGwt.class);
        suite.addTestSuite(ViewportDeltaTestGwt.class);
        suite.addTestSuite(TableSubscriptionTestGwt.class);
        suite.addTestSuite(TableManipulationTestGwt.class);
        suite.addTestSuite(ConcurrentTableTestGwt.class);
        suite.addTestSuite(NullValueTestGwt.class);
        suite.addTestSuite(HierarchicalTableTestGwt.class);
        suite.addTestSuite(PartitionedTableTestGwt.class);
        suite.addTestSuite(JsStorageServiceTestGwt.class);
        suite.addTestSuite(InputTableTestGwt.class);
        suite.addTestSuite(ColumnStatisticsTestGwt.class);
        suite.addTestSuite(GrpcTransportTestGwt.class);
        suite.addTestSuite(ChartDataTestGwt.class);
        suite.addTestSuite(JsFigureTestGwt.class);
        suite.addTestSuite(SharedObjectTestGwt.class);
        suite.addTestSuite(RunEndEncodedTestGwt.class);
        suite.addTestSuite(DictionaryEncodedTestGwt.class);
        suite.addTestSuite(DoPutTestGwt.class);
        suite.addTestSuite(TotalsTableTestGwt.class);
        suite.addTestSuite(ImmutableTableTestGwt.class);
        suite.addTestSuite(PendingTableMisuseTestGwt.class);
        suite.addTestSuite(TableOperationsSmokeTestGwt.class);
        suite.addTestSuite(AggregationTestGwt.class);
        suite.addTestSuite(ParityTestGwt.class);

        // This should be a unit test, but it requires a browser environment to run on GWT 2.9
        // GWT 2.9 doesn't have proper bindings for Promises in HtmlUnit, so we need to use the IntegrationTest suite
        // for these tests.
        suite.addTestSuite(LazyPromiseTestGwt.class);

        return suite;
    }
}
