//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.notebook;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.Paths;

import static io.deephaven.server.notebook.FilesystemStorageServiceGrpcImpl.createPathFilter;
import static io.deephaven.server.notebook.FilesystemStorageServiceGrpcImpl.resolveOrThrow;
import static io.deephaven.server.notebook.FilesystemStorageServiceGrpcImpl.toStoragePath;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class FilesystemStorageServiceGrpcImplTest {

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private Path root() throws IOException {
        return folder.getRoot().toPath().normalize();
    }

    @Test
    public void resolvesStoragePathsUnderRoot() throws IOException {
        final Path root = root();
        assertThat(resolveOrThrow(root, "/layouts")).isEqualTo(root.resolve("layouts"));
        assertThat(resolveOrThrow(root, "layouts")).isEqualTo(root.resolve("layouts"));
        assertThat(resolveOrThrow(root, "/notebooks/sub/foo.py"))
                .isEqualTo(root.resolve("notebooks").resolve("sub").resolve("foo.py"));
        assertThat(resolveOrThrow(root, "/")).isEqualTo(root);
        assertThat(resolveOrThrow(root, "")).isEqualTo(root);
        assertThat(resolveOrThrow(root, "/a/../b")).isEqualTo(root.resolve("b"));
    }

    @Test
    public void rejectsPathsOutsideRoot() throws IOException {
        final Path root = root();
        assertInvalidArgument(() -> resolveOrThrow(root, "/.."));
        assertInvalidArgument(() -> resolveOrThrow(root, "/../outside"));
        assertInvalidArgument(() -> resolveOrThrow(root, "/a/../../outside"));
        assertInvalidArgument(() -> resolveOrThrow(root, "//etc/passwd"));
    }

    @Test
    public void rejectsBackslashes() throws IOException {
        final Path root = root();
        assertInvalidArgument(() -> resolveOrThrow(root, "\\notebooks"));
        assertInvalidArgument(() -> resolveOrThrow(root, "/notebooks\\foo.py"));
        assertInvalidArgument(() -> resolveOrThrow(root, "/notebooks\\..\\..\\outside"));
        assertInvalidArgument(() -> resolveOrThrow(root, "/notebooks/..\\../outside"));
        assertInvalidArgument(() -> resolveOrThrow(root, "\\\\localhost\\C$\\outside"));
    }

    @Test
    public void storagePathsUseForwardSlashes() throws IOException {
        final Path root = root();
        assertThat(toStoragePath(root, root)).isEqualTo("/");
        assertThat(toStoragePath(root, root.resolve("notebooks"))).isEqualTo("/notebooks");
        assertThat(toStoragePath(root, root.resolve("notebooks").resolve("sub").resolve("foo.py")))
                .isEqualTo("/notebooks/sub/foo.py");
    }

    @Test
    public void storagePathsRoundTrip() throws IOException {
        final Path root = root();
        for (String path : new String[] {"/", "/layouts", "/notebooks/sub/foo.py"}) {
            assertThat(toStoragePath(root, resolveOrThrow(root, path))).isEqualTo(path);
        }
    }

    @Test
    public void pathFilterMatchesWithinDirectory() {
        final PathMatcher matcher = createPathFilter("*.py");
        assertThat(matcher.matches(Paths.get("foo.py"))).isTrue();
        assertThat(matcher.matches(Paths.get("foo.txt"))).isFalse();
    }

    @Test
    public void pathFilterRejectsOtherDirectories() {
        assertInvalidArgument(() -> createPathFilter("sub/*.py"));
        assertInvalidArgument(() -> createPathFilter("**.py"));
        assertInvalidArgument(() -> createPathFilter("[unclosed"));
    }

    private static void assertInvalidArgument(final Runnable runnable) {
        assertThatThrownBy(runnable::run)
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }
}
