//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.plugin.js;

import io.deephaven.plugin.js.JsPlugin;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.ProviderNotFoundException;
import java.util.Map;

import static io.deephaven.server.plugin.js.JsPluginNpmPackageRegistration.packageRootPath;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class JsPluginNpmPackageRegistrationTest {

    private static final String[] WINDOWS_DRIVE_PATHS = {
            "C:\\plugins\\my-plugin",
            "C:/plugins/my-plugin",
            "C:/my plugins/my-plugin",
            "c:\\lower",
    };

    // A native path is only a valid local path under the host platform's rules
    private static final boolean IS_WINDOWS = File.separatorChar == '\\';

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void windowsDrivePathsAreLocalPathsOnWindows() {
        for (final String drivePath : WINDOWS_DRIVE_PATHS) {
            assertThat(packageRootPath(drivePath, true)).isEqualTo(Path.of(drivePath));
        }
    }

    @Test
    public void windowsDrivePathsAreNotSpecialOnOtherPlatforms() {
        // A one-letter scheme with no filesystem provider, or an invalid URI that looks like it has a scheme
        assertThatThrownBy(() -> packageRootPath("C:/plugins/my-plugin", false))
                .isInstanceOf(ProviderNotFoundException.class);
        assertThatThrownBy(() -> packageRootPath("C:\\plugins\\my-plugin", false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void localPathsAndFileUris() throws IOException {
        final Path dir = folder.newFolder("plugin").toPath();
        assertThat(packageRootPath(dir.toString(), IS_WINDOWS)).isEqualTo(dir);
        for (final boolean isWindows : new boolean[] {false, true}) {
            assertThat(packageRootPath(dir.toUri().toString(), isWindows)).isEqualTo(dir);
        }
    }

    @Test
    public void localPathsWithSpaces() throws IOException {
        final Path dir = folder.newFolder("my plugins", "plugin").toPath();
        assertThat(packageRootPath(dir.toString(), IS_WINDOWS)).isEqualTo(dir);
        for (final boolean isWindows : new boolean[] {false, true}) {
            // Percent-encoded spaces continue to be decoded
            assertThat(packageRootPath(dir.toUri().toString(), isWindows)).isEqualTo(dir);
            assertThat(packageRootPath(dir.toUri().getRawPath(), isWindows)).isEqualTo(dir);
        }
    }

    @Test
    public void invalidUriWithSchemeIsRejected() {
        assertThatThrownBy(() -> packageRootPath("s3://bucket/my plugins/plugin", false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> packageRootPath("file:/my plugins/plugin", true))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void jarUri() throws IOException {
        final Path zip = folder.getRoot().toPath().resolve("plugin.zip");
        final URI zipUri = URI.create("jar:" + zip.toUri());
        try (final FileSystem zipFs = FileSystems.newFileSystem(zipUri, Map.of("create", "true"))) {
            Files.createDirectories(zipFs.getPath("/pkg"));
        }
        final Path path = packageRootPath(zipUri + "!/pkg", false);
        try (final FileSystem zipFs = path.getFileSystem()) {
            assertThat(zipFs).isNotEqualTo(FileSystems.getDefault());
            assertThat(path.toString()).isEqualTo("/pkg");
            assertThat(Files.isDirectory(path)).isTrue();
        }
    }

    @Test
    public void npmPackageInDirectoryWithSpaces() throws IOException {
        final Path dir = folder.newFolder("my plugins", "my-plugin").toPath();
        Files.createDirectories(dir.resolve("dist"));
        Files.writeString(dir.resolve("dist").resolve("index.js"), "", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve(JsPluginNpmPackageRegistration.PACKAGE_JSON),
                "{\"name\": \"my-plugin\", \"version\": \"0.0.1\", \"main\": \"dist/index.js\"}",
                StandardCharsets.UTF_8);
        final JsPlugin plugin = JsPluginFromNpmPackage.of(packageRootPath(dir.toString(), IS_WINDOWS));
        assertThat(plugin.name()).isEqualTo("my-plugin");
        assertThat(plugin.path()).isEqualTo(dir);
    }
}
