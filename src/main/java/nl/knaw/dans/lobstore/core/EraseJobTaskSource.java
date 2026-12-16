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
import nl.knaw.dans.lib.util.pollingtaskexec.TaskSource;
import nl.knaw.dans.lobstore.db.EraseJobDao;

import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

/**
 * Picks the next erase job to run: a job that is not DONE or FAILED, not running, and not waiting; at most <code>maxParallelJobs</code> at a time.
 * Jobs that were interrupted by a restart of the service are resumed in their current step.
 */
@Slf4j
@RequiredArgsConstructor
public class EraseJobTaskSource implements TaskSource<UUID> {
    private final EraseJobDao eraseJobDao;
    private final ActiveTaskRegistry activeTaskRegistry;
    private final MoratoriumManager moratoriumManager;
    private final int maxParallelJobs;

    @Override
    public Optional<UUID> nextInput() {
        if (moratoriumManager.isUnderMoratorium() || activeTaskRegistry.size() >= maxParallelJobs) {
            return Optional.empty();
        }
        var now = OffsetDateTime.now();
        for (var job : eraseJobDao.findRunnable()) {
            if (job.getNotBefore() != null && now.isBefore(job.getNotBefore())) {
                continue;
            }
            if (activeTaskRegistry.add(job.getId())) {
                log.debug("Running erase job {} in step {}", job.getId(), job.getStatus());
                return Optional.of(job.getId());
            }
        }
        return Optional.empty();
    }
}
