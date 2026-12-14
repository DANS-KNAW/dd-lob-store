/*
 * Copyright (C) 2026 DANS - Data Archiving and Networked Services (info@dans.knaw.nl)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package nl.knaw.dans.lobstore.core;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/**
 * Runs dmftar on the local file system.
 */
@Slf4j
@RequiredArgsConstructor
public class LocalDmfTar {
    private static final String CACHE_DIR_PREFIX = "dmftar-cache.";

    private final Path executable;
    private final String invalidOn;
    private final CommandRunner commandRunner;

    /**
     * Verifies the checksums of a local dmftar.
     *
     * @param archive the dmftar directory
     * @return true if it is valid, false if dmftar reports it as invalid
     * @throws IllegalStateException if dmftar fails for another reason
     */
    public boolean verify(Path archive) {
        var result = commandRunner.run(List.of(executable.toString(), "--verify", "-f", archive.toAbsolutePath().toString()), null);
        if (result.succeeded()) {
            return true;
        }
        if (result.output().contains(invalidOn)) {
            log.warn("Verification of {} failed: {}", archive, result.outputTail());
            return false;
        }
        throw new IllegalStateException("Verification of %s failed with exit code %d: %s".formatted(archive, result.exitCode(), result.outputTail()));
    }

    /**
     * Extracts the members listed in a file from a local dmftar. The list must have the format of <code>--files-from0</code>: member names separated
     * by NUL characters, each starting with <code>./</code>, as the buckets are created with <code>.</code> as root.
     *
     * @param archive   the dmftar directory
     * @param fileList  the list of members to extract
     * @param directory the directory to extract into, used as the working directory of dmftar (it ignores <code>--directory</code> together with
     *                  <code>--files-from0</code>)
     */
    public void extract(Path archive, Path fileList, Path directory) throws IOException {
        try {
            commandRunner.runChecked(List.of(executable.toString(), "-x", "-f", archive.toAbsolutePath().toString(),
                "--files-from0=" + fileList.toAbsolutePath()), directory, "Extracting files from " + archive);
        }
        finally {
            removeCacheDirectories(directory);
        }
    }

    /**
     * Creates a dmftar from the contents of a directory (not including the directory itself).
     *
     * @param directory the directory to pack
     * @param target    the dmftar directory to create
     */
    public void create(Path directory, Path target) throws IOException {
        removeCacheDirectories(directory);
        try {
            commandRunner.runChecked(List.of(executable.toString(), "-cf", target.toAbsolutePath().toString(), "."), directory, "Creating " + target);
        }
        finally {
            removeCacheDirectories(directory);
        }
    }

    private void removeCacheDirectories(Path directory) throws IOException {
        var cacheDirs = directory.toFile().listFiles(file -> file.isDirectory() && file.getName().startsWith(CACHE_DIR_PREFIX));
        if (cacheDirs != null) {
            for (File cacheDir : cacheDirs) {
                log.warn("Removing dmftar cache directory {}", cacheDir);
                FileUtils.deleteDirectory(cacheDir);
            }
        }
    }
}
