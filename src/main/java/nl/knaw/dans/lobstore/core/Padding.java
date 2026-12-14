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

import io.dropwizard.util.DataSize;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The padding file that brings a bucket to the minimal bucket size.
 */
public class Padding {
    public static final String FILE_NAME = ".padding.bin";

    private Padding() {
    }

    /**
     * Writes a padding file: a line of text followed by the given number of NUL bytes.
     *
     * @param file              the file to write; it is overwritten if it exists
     * @param size              the number of NUL bytes
     * @param minimalBucketSize the minimal bucket size, mentioned in the text
     * @throws IOException if the file cannot be written
     */
    public static void write(Path file, long size, DataSize minimalBucketSize) throws IOException {
        var header = "This file exists only to pad the archive to at least " + minimalBucketSize + "\n";
        try (OutputStream os = Files.newOutputStream(file)) {
            os.write(header.getBytes(StandardCharsets.UTF_8));
            var zeros = new byte[8192];
            var remaining = size;
            while (remaining > 0) {
                var toWrite = (int) Math.min(zeros.length, remaining);
                os.write(zeros, 0, toWrite);
                remaining -= toWrite;
            }
        }
    }
}
