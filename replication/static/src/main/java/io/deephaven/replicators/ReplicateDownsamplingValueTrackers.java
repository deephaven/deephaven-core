//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.replicators;


import io.deephaven.replication.ReplicatePrimitiveCode;
import io.deephaven.replication.ReplicationUtils;
import org.apache.commons.io.FileUtils;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Generates primitive value trackers from the char variant, so that only char and Object need to be manually
 * maintained. When these are changed, please run `./gradlew replicateDownsamplingValueTrackers` to regenerate the other
 * types.
 */
public class ReplicateDownsamplingValueTrackers extends ReplicatePrimitiveCode {
    private static final String TASK = "replicateDownsamplingValueTrackers";

    public static void main(String[] args) throws IOException {
        final List<String> files = charToAllButBoolean(TASK,
                "ClientSupport/src/main/java/io/deephaven/clientsupport/plotdownsampling/CharValueTracker.java");
        for (final String file : files) {
            if (file.contains("Double")) {
                missingIncludesNonFinite(file, "Double");
            } else if (file.contains("Float")) {
                missingIncludesNonFinite(file, "Float");
            }
        }
    }

    /**
     * Charts draw NaN and infinite values as gaps, like null, so the floating point trackers treat them as missing.
     */
    private static void missingIncludesNonFinite(final String file, final String type) throws IOException {
        final File updatedFile = new File(file);
        final List<String> lines = FileUtils.readLines(updatedFile, StandardCharsets.UTF_8);
        final String nullCheck = "return val == NULL_" + type.toUpperCase() + ";";
        if (lines.stream().noneMatch(line -> line.trim().equals(nullCheck))) {
            throw new IllegalStateException("Missing \"" + nullCheck + "\" in " + file);
        }
        FileUtils.writeLines(updatedFile, StandardCharsets.UTF_8.name(), ReplicationUtils.globalReplacements(lines,
                nullCheck, "return val == NULL_" + type.toUpperCase() + " || !" + type + ".isFinite(val);"));
    }
}
