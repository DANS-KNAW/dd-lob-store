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
package nl.knaw.dans.lobstore.config;

import io.dropwizard.util.Duration;
import lombok.Data;

import javax.validation.Valid;
import javax.validation.constraints.Min;
import javax.validation.constraints.NotNull;
import java.nio.file.Path;

@Data
public class EraseConfig {
    /**
     * Whether files may be erased from the LOB stores. Disabled by default, because erasing is irreversible.
     */
    private boolean enabled = false;

    @NotNull
    private Duration pollingInterval = Duration.seconds(10);

    @Min(1)
    private int maxParallelJobs = 1;

    /**
     * Local directory in which the erase jobs download, unpack and repack buckets, each in a subdirectory named after the job.
     */
    @NotNull
    private Path workDirectory = Path.of("/data/lob-transfer/erase");

    /**
     * The local dmftar executable.
     */
    @NotNull
    private Path dmftarExecutable = Path.of("/usr/local/bin/dmftar");

    /**
     * The dmftar command on the DMF host.
     */
    @NotNull
    private String remoteDmftarExecutable = "dmftar";

    @NotNull
    private Path sshExecutable = Path.of("/usr/bin/ssh");

    @NotNull
    private Path rsyncExecutable = Path.of("/usr/bin/rsync");

    /**
     * Whether to verify the downloaded copy of the old bucket before extracting it.
     */
    private boolean verifyDownloadedCopy = true;

    /**
     * If this text is in the output of dmftar --verify, the dmftar is invalid.
     */
    @NotNull
    private String invalidOn = "checksum failure";

    /**
     * Number of threads that compute the SHA-1 checksums of the extracted files of one job.
     */
    @Min(1)
    private int checksumThreads = 4;

    /**
     * How long to wait before retrying a step that failed with an error that may be temporary, or before trying again to claim disk space.
     */
    @NotNull
    private Duration retryDelay = Duration.minutes(5);

    @Valid
    @NotNull
    private EraseRecallConfig recall = new EraseRecallConfig();

    @Valid
    @NotNull
    private MoratoriumConfig moratorium = defaultMoratorium();

    private static MoratoriumConfig defaultMoratorium() {
        var moratorium = new MoratoriumConfig();
        moratorium.setTriggerOn("Connection refused");
        moratorium.setDuration(Duration.minutes(15));
        return moratorium;
    }
}
