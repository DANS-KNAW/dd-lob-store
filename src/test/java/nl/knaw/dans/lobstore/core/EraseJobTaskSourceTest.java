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

import nl.knaw.dans.lobstore.db.EraseJobDao;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class EraseJobTaskSourceTest {
    private EraseJobDao dao;
    private ActiveTaskRegistry registry;
    private MoratoriumManager moratoriumManager;

    @BeforeEach
    void setUp() {
        dao = mock(EraseJobDao.class);
        registry = new ActiveTaskRegistry();
        moratoriumManager = new MoratoriumManager();
    }

    private static EraseJob job(OffsetDateTime notBefore) {
        return EraseJob.builder().id(UUID.randomUUID()).status(EraseJobStatus.RECALLING).notBefore(notBefore).build();
    }

    @Test
    void nextInput_should_return_the_first_job_that_is_not_running_or_waiting() {
        var running = job(null);
        var waiting = job(OffsetDateTime.now().plusMinutes(5));
        var due = job(OffsetDateTime.now().minusMinutes(1));
        registry.add(running.getId());
        when(dao.findRunnable()).thenReturn(List.of(running, waiting, due));

        assertThat(new EraseJobTaskSource(dao, registry, moratoriumManager, 2).nextInput()).contains(due.getId());
        assertThat(registry.contains(due.getId())).isTrue();
    }

    @Test
    void nextInput_should_return_nothing_if_the_maximum_number_of_jobs_is_running() {
        registry.add(UUID.randomUUID());
        when(dao.findRunnable()).thenReturn(List.of(job(null)));

        assertThat(new EraseJobTaskSource(dao, registry, moratoriumManager, 1).nextInput()).isEmpty();
    }

    @Test
    void nextInput_should_return_nothing_under_a_moratorium() {
        moratoriumManager.setMoratorium(Duration.ofMinutes(5));
        when(dao.findRunnable()).thenReturn(List.of(job(null)));

        assertThat(new EraseJobTaskSource(dao, registry, moratoriumManager, 1).nextInput()).isEmpty();
    }
}
