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

import javax.validation.constraints.NotNull;
import java.util.List;

/**
 * How to recall a bucket from tape. The commands are shell commands that are run on the DMF host over ssh. Placeholders: <code>${path}</code> (the
 * path of the LOB store on the DMF host), <code>${bucketname}</code> (the name of the bucket, without <code>.dmftar</code>) and, only in the request
 * command, <code>${pattern}</code> (a <code>find -name</code> pattern for the files to recall: <code>*</code> for the whole bucket,
 * <code>*.idx</code> for its index files only).
 */
@Data
public class EraseRecallConfig {
    /**
     * Requests the recall. Must return as soon as the recall is requested, without waiting for it to complete.
     */
    @NotNull
    private String requestCommand = "find '${path}/${bucketname}.dmftar' -type f -name '${pattern}' -print0 | xargs -0 -r daget";

    /**
     * Lists the files of the bucket with their state, one per line, e.g. "/path/to/file (OFL)". Must exit with 0.
     */
    @NotNull
    private String statusCommand = "test -d '${path}/${bucketname}.dmftar' && dafind '${path}/${bucketname}.dmftar' -type f -print-state";

    /**
     * Java regular expressions: the files are considered recalled when none of them matches anywhere in the output of the status command. When only
     * the index files are recalled, only the lines of the output with <code>.idx</code> are considered. The defaults match a file that is not on disk
     * (any state other than REG, DUL or MIG), and output that does not list any file of the dmftar.
     */
    @NotNull
    private List<String> notRecalledOn = List.of("(?m)\\.dmftar/(?!.*\\((?:REG|DUL|MIG)\\)\\s*$)", "\\A(?![\\s\\S]*\\.dmftar/)");

    /**
     * How long to wait between checks of the status of a recall.
     */
    @NotNull
    private Duration checkInterval = Duration.minutes(5);

    /**
     * If a recall has not completed this long after it was requested, the job fails; a retry requests the recall again.
     */
    @NotNull
    private Duration maxRecallWait = Duration.days(3);
}
