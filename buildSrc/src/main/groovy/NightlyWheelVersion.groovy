import groovy.transform.CompileStatic
import org.gradle.api.Project
import org.gradle.api.plugins.ExtraPropertiesExtension

import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/**
 * The version that {@code -PnightlyWheels} stamps on the wheels the {@code io.deephaven.python-wheel} plugin builds.
 *
 * <p>It is a PEP 440 dev release made from the checked-out commit, such as
 * {@code 44.0.dev20261124053012+g1a2b3c4d5e6f}. Each setup.py leaves it as it is. The parts are:
 * <ul>
 * <li>the release part of {@code project.version}, {@code 44.0};</li>
 * <li>{@code .dev} and the commit's committer time in UTC, to the second. It comes from the commit, not the build
 * clock, so every build of a commit gets the same version, and anyone can compute it from the commit with
 * {@code git show -s --format=%ct <sha>}. It grows with each merge to main, so {@code pip install --pre} picks the
 * newest nightly;</li>
 * <li>{@code +g} and the first 12 hex digits of the commit hash. pip ignores this part when a pin leaves it out,
 * so {@code ==44.0.dev20261124053012} still matches.</li>
 * </ul>
 * Deephaven Enterprise's nightly CI finds Core's nightly wheels by this scheme. Changing it breaks that build.
 *
 * <p>Every wheel in one build must get the same value. deephaven-server requires deephaven-core of the same version,
 * so if the two disagree, pip cannot install them together.
 */
@CompileStatic
final class NightlyWheelVersion {
    private static final String CACHE_KEY = 'io.deephaven.nightlyWheelVersion'
    private static final DateTimeFormatter COMMIT_TIME =
            DateTimeFormatter.ofPattern('yyyyMMddHHmmss').withZone(ZoneOffset.UTC)
    private static final int HASH_LENGTH = 12

    static String of(Project project) {
        // Computed once per build and shared through the root project, so git runs once.
        ExtraPropertiesExtension extra = project.rootProject.extensions.extraProperties
        if (!extra.has(CACHE_KEY)) {
            String out = project.providers.exec { spec ->
                spec.workingDir(project.rootDir)
                spec.commandLine('git', 'show', '-s', '--format=%ct %H', 'HEAD')
            }.standardOutput.asText.get().trim()
            String[] fields = out.split(' ')
            String time = COMMIT_TIME.format(Instant.ofEpochSecond(Long.parseLong(fields[0])))
            String release = project.version.toString().split('-', 2)[0]
            extra.set(CACHE_KEY, "${release}.dev${time}+g${fields[1].substring(0, HASH_LENGTH)}".toString())
        }
        return extra.get(CACHE_KEY).toString()
    }
}
