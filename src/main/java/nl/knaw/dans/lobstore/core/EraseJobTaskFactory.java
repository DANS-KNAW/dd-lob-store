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
import lombok.RequiredArgsConstructor;
import nl.knaw.dans.lib.util.pollingtaskexec.TaskFactory;
import nl.knaw.dans.lobstore.config.DataStationConfig;
import nl.knaw.dans.lobstore.config.EraseConfig;

import java.util.Map;
import java.util.UUID;

@RequiredArgsConstructor
public class EraseJobTaskFactory implements TaskFactory<UUID> {
    private final EraseJobStore store;
    private final EraseConfig config;
    private final Map<String, DataStationConfig> datastations;
    private final MoratoriumManager moratoriumManager;
    private final QuotaManager quotaManager;
    private final DataSize minimalBucketSize;
    private final ActiveTaskRegistry activeTaskRegistry;

    @Override
    public Runnable create(UUID jobId) {
        var commandRunner = new CommandRunner();
        var task = new EraseJobTask(jobId, store, config, datastations,
            new LocalDmfTar(config.getDmftarExecutable(), config.getInvalidOn(), commandRunner),
            moratoriumManager, commandRunner, quotaManager, minimalBucketSize);
        return () -> {
            try {
                task.run();
            }
            finally {
                activeTaskRegistry.remove(jobId);
            }
        };
    }
}
