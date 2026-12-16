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

import nl.knaw.dans.lobstore.config.EraseConfig;
import nl.knaw.dans.lobstore.config.LobStoreConfig;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DmfHostTest {
    private static final Path TEST_DIR = Path.of("target/test/DmfHostTest");
    // A space and a quote in the path, to check that the arguments of the scripts reach them unchanged
    private static final Path REMOTE = TEST_DIR.resolve("lob store's dir").toAbsolutePath();
    private static final String BUCKET = "11111111-1111-1111-1111-111111111111";

    private DmfHost host;

    /**
     * The test data is left for debugging, but a test makes a directory read-only; make it writable again, so that the next run and
     * <code>mvn clean</code> can delete it.
     */
    @AfterEach
    void makeTestDataWritable() throws IOException {
        if (Files.exists(TEST_DIR)) {
            try (var paths = Files.walk(TEST_DIR)) {
                for (var path : paths.filter(Files::isDirectory).toList()) {
                    Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rwxr-xr-x"));
                }
            }
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        FileUtils.deleteDirectory(TEST_DIR.toFile());
        Files.createDirectories(REMOTE);
        var fakeSsh = Path.of(DmfHostTest.class.getResource("/erase/fake-ssh.sh").toURI());
        Files.setPosixFilePermissions(fakeSsh, PosixFilePermissions.fromString("rwxr-xr-x"));
        var config = new EraseConfig();
        config.setSshExecutable(fakeSsh);
        var lobStore = new LobStoreConfig();
        lobStore.setUser("user");
        lobStore.setHost("dmf");
        lobStore.setPath(REMOTE);
        host = new DmfHost(config, lobStore, new MoratoriumManager(), new CommandRunner());
    }

    @Test
    void shellQuote_should_quote_single_quotes() {
        assertThat(DmfHost.shellQuote("it's")).isEqualTo("'it'\\''s'");
    }

    @Test
    void swap_should_move_the_old_version_to_old_and_the_new_version_into_its_place() throws Exception {
        Files.writeString(Files.createDirectories(REMOTE.resolve(BUCKET + ".dmftar")).resolve("old"), "old");
        Files.writeString(Files.createDirectories(REMOTE.resolve(BUCKET + ".partial/" + BUCKET + ".dmftar")).resolve("new"), "new");

        host.swap(BUCKET);

        assertThat(REMOTE.resolve(BUCKET + ".dmftar/new")).exists();
        assertThat(REMOTE.resolve(BUCKET + ".old/" + BUCKET + ".dmftar/old")).exists();
        assertThat(REMOTE.resolve(BUCKET + ".partial/" + BUCKET + ".dmftar")).doesNotExist();
    }

    @Test
    void swap_should_be_a_no_op_when_done() throws Exception {
        Files.writeString(Files.createDirectories(REMOTE.resolve(BUCKET + ".dmftar")).resolve("new"), "new");

        host.swap(BUCKET);

        assertThat(REMOTE.resolve(BUCKET + ".dmftar/new")).exists();
    }

    @Test
    void swap_should_fail_without_new_and_old_version() {
        assertThatThrownBy(() -> host.swap(BUCKET))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageStartingWith("Swapping the old and the new version of bucket " + BUCKET + " failed");
    }

    @Test
    void delete_should_delete_read_only_directories_and_skip_missing_names() throws Exception {
        var old = Files.createDirectories(REMOTE.resolve(BUCKET + ".old"));
        Files.writeString(old.resolve("file"), "content");
        Files.setPosixFilePermissions(old, PosixFilePermissions.fromString("r-xr-xr-x"));

        host.delete(List.of(BUCKET + ".old", BUCKET + ".partial"));

        assertThat(old).doesNotExist();
        assertThat(REMOTE).exists();
    }

    @Test
    void delete_should_refuse_names_outside_the_lob_store_directory() throws Exception {
        var outside = Files.createDirectories(TEST_DIR.resolve("outside"));

        assertThatThrownBy(() -> host.delete(List.of("../outside")))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Refusing to delete '../outside'");
        assertThat(outside).exists();
    }
}
