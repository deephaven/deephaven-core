//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.session;

import io.deephaven.appmode.ApplicationState;
import io.deephaven.appmode.Field;
import io.deephaven.auth.AuthContext;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.TestExecutionContext;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import io.deephaven.server.appmode.ApplicationTicketResolver;
import io.deephaven.server.auth.AllowAllAuthorizationProvider;
import io.deephaven.server.console.ScopeTicketResolver;
import io.deephaven.server.util.TestControlledScheduler;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.apache.arrow.flight.impl.Flight;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Flight's {@code ListFlights}, {@code GetFlightInfo} and {@code GetSchema} pass a null session to the ticket resolvers
 * when the client has not authenticated. The resolvers must not describe any table to such a caller.
 */
public class TicketResolverNoSessionTest {

    private static final String APP_ID = "test_app";
    private static final String FIELD_NAME = "app_table";
    private static final String SCOPE_NAME = "scope_table";

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    private SessionState session;
    private ApplicationTicketResolver applicationResolver;
    private ScopeTicketResolver scopeResolver;

    @Before
    public void setUp() {
        final TestControlledScheduler scheduler = new TestControlledScheduler();
        session = new SessionState(scheduler, new SessionService.ObfuscatingErrorTransformer(),
                TestExecutionContext::createForUnitTests, new AuthContext.SuperUser());

        final Table table = TableTools.emptyTable(3).update("X = ii");

        applicationResolver = new ApplicationTicketResolver(new AllowAllAuthorizationProvider());
        final ApplicationState app = new ApplicationState(new ApplicationState.Listener() {
            @Override
            public void onNewField(final ApplicationState app, final Field<?> field) {}

            @Override
            public void onRemoveField(final ApplicationState app, final Field<?> field) {}
        }, APP_ID, "Test Application");
        app.setField(FIELD_NAME, table);
        applicationResolver.onApplicationLoad(app);

        scopeResolver = new ScopeTicketResolver(new AllowAllAuthorizationProvider());
        ExecutionContext.getContext().getQueryScope().putParam(SCOPE_NAME, table);
    }

    @Test
    public void applicationForAllFlightInfo() {
        assertThat(listFlights(applicationResolver, null)).isEmpty();
        assertThat(listFlights(applicationResolver, session)).hasSize(1);
    }

    @Test
    public void applicationFlightInfoFor() {
        final Flight.FlightDescriptor descriptor =
                ApplicationTicketResolver.descriptorForName(applicationResolver.getApplicationState(APP_ID)
                        .orElseThrow(), FIELD_NAME);
        assertUnauthenticated(() -> applicationResolver.flightInfoFor(null, descriptor, "test"));
        assertThat(applicationResolver.flightInfoFor(session, descriptor, "test").get().getTotalRecords())
                .isEqualTo(3);
    }

    @Test
    public void scopeForAllFlightInfo() {
        assertThat(listFlights(scopeResolver, null)).isEmpty();
        assertThat(listFlights(scopeResolver, session)).hasSize(1);
    }

    @Test
    public void scopeFlightInfoFor() {
        final Flight.FlightDescriptor descriptor = ScopeTicketResolver.descriptorForName(SCOPE_NAME);
        assertUnauthenticated(() -> scopeResolver.flightInfoFor(null, descriptor, "test"));
        assertThat(scopeResolver.flightInfoFor(session, descriptor, "test").get().getTotalRecords())
                .isEqualTo(3);
    }

    private static List<Flight.FlightInfo> listFlights(final TicketResolver resolver, final SessionState session) {
        final List<Flight.FlightInfo> infos = new ArrayList<>();
        resolver.forAllFlightInfo(session, infos::add);
        return infos;
    }

    private static void assertUnauthenticated(final Runnable runnable) {
        assertThatThrownBy(runnable::run)
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode())
                        .isEqualTo(Status.Code.UNAUTHENTICATED));
    }
}
