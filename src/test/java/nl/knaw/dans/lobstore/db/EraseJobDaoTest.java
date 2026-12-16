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
package nl.knaw.dans.lobstore.db;

import io.dropwizard.testing.junit5.DAOTestExtension;
import io.dropwizard.testing.junit5.DropwizardExtensionsSupport;
import nl.knaw.dans.lobstore.core.EraseItem;
import nl.knaw.dans.lobstore.core.EraseJob;
import nl.knaw.dans.lobstore.core.EraseJobStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(DropwizardExtensionsSupport.class)
class EraseJobDaoTest {

    private final DAOTestExtension db = DAOTestExtension.newBuilder()
        .addEntityClass(EraseJob.class)
        .addEntityClass(EraseItem.class)
        .build();

    private EraseJobDao dao;

    @BeforeEach
    void setUp() {
        dao = new EraseJobDao(db.getSessionFactory());
    }

    private static EraseJob job(String datastation, String bucket, EraseJobStatus status, OffsetDateTime created, String... sha1Sums) {
        var job = EraseJob.builder()
            .id(UUID.randomUUID())
            .datastation(datastation)
            .bucket(bucket)
            .activeBucket(status == EraseJobStatus.DONE ? null : bucket)
            .status(status)
            .reason("test")
            .created(created)
            .build();
        for (var sha1Sum : sha1Sums) {
            job.addItem(EraseItem.builder()
                .datastation(datastation)
                .sha1Sum(sha1Sum)
                .erased(status == EraseJobStatus.DONE ? created.plusHours(1) : null)
                .build());
        }
        return job;
    }

    @Test
    void save_should_store_the_job_with_its_items() {
        var job = job("ds1", "bucket1", EraseJobStatus.PENDING, OffsetDateTime.now(), "a", "b");
        db.inTransaction(() -> dao.save(job));
        db.getSessionFactory().getCurrentSession().clear();

        // Checked with queries rather than by loading the job and its items: in H2 the UUID key is a fixed-length binary column, padded with zeros,
        // so that a lookup by id or a join on it fails once the session cache is cleared. (PostgreSQL has a native uuid type.)
        assertThat(dao.find("ds1", List.of())).extracting(EraseJob::getBucket).containsExactly("bucket1");
        assertThat(dao.findItems("ds1", "a")).hasSize(1);
        assertThat(dao.findItems("ds1", "b")).hasSize(1);
    }

    @Test
    void findUnfinishedByBucket_should_find_an_unfinished_job_also_if_it_failed() {
        db.inTransaction(() -> {
            dao.save(job("ds1", "bucket1", EraseJobStatus.FAILED, OffsetDateTime.now(), "a"));
            dao.save(job("ds1", "bucket2", EraseJobStatus.DONE, OffsetDateTime.now(), "b"));
        });

        assertThat(dao.findUnfinishedByBucket("ds1", "bucket1")).isPresent();
        assertThat(dao.findUnfinishedByBucket("ds1", "bucket2")).isEmpty();
        assertThat(dao.findUnfinishedByBucket("ds2", "bucket1")).isEmpty();
    }

    @Test
    void save_should_refuse_a_second_unfinished_job_for_the_same_bucket() {
        db.inTransaction(() -> dao.save(job("ds1", "bucket1", EraseJobStatus.PENDING, OffsetDateTime.now(), "a")));

        assertThatThrownBy(() -> db.inTransaction(() -> {
            dao.save(job("ds1", "bucket1", EraseJobStatus.PENDING, OffsetDateTime.now(), "b"));
            db.getSessionFactory().getCurrentSession().flush();
        })).isInstanceOf(Exception.class);
    }

    @Test
    void save_should_allow_several_finished_jobs_for_the_same_bucket() {
        db.inTransaction(() -> {
            dao.save(job("ds1", "bucket1", EraseJobStatus.DONE, OffsetDateTime.now(), "a"));
            dao.save(job("ds1", "bucket1", EraseJobStatus.DONE, OffsetDateTime.now(), "b"));
            dao.save(job("ds1", "bucket1", EraseJobStatus.PENDING, OffsetDateTime.now(), "c"));
        });

        assertThat(dao.find("ds1", List.of())).hasSize(3);
    }

    @Test
    void find_should_filter_and_return_newest_first() {
        var now = OffsetDateTime.now();
        db.inTransaction(() -> {
            dao.save(job("ds1", "bucket1", EraseJobStatus.DONE, now.minusDays(2), "a"));
            dao.save(job("ds1", "bucket2", EraseJobStatus.PENDING, now.minusDays(1), "b"));
            dao.save(job("ds2", "bucket3", EraseJobStatus.PENDING, now, "c"));
        });

        assertThat(dao.find(null, List.of())).extracting(EraseJob::getBucket).containsExactly("bucket3", "bucket2", "bucket1");
        assertThat(dao.find("ds1", List.of())).extracting(EraseJob::getBucket).containsExactly("bucket2", "bucket1");
        assertThat(dao.find(null, List.of(EraseJobStatus.PENDING))).extracting(EraseJob::getBucket).containsExactly("bucket3", "bucket2");
        assertThat(dao.find("ds1", List.of(EraseJobStatus.DONE))).extracting(EraseJob::getBucket).containsExactly("bucket1");
        assertThat(dao.find(null, List.of(EraseJobStatus.DONE, EraseJobStatus.PENDING))).extracting(EraseJob::getBucket)
            .containsExactly("bucket3", "bucket2", "bucket1");
        assertThat(dao.find("ds2", List.of(EraseJobStatus.DONE, EraseJobStatus.PENDING))).extracting(EraseJob::getBucket).containsExactly("bucket3");
    }

    @Test
    void findItems_should_return_the_items_of_all_jobs_for_the_file() {
        db.inTransaction(() -> {
            dao.save(job("ds1", "bucket1", EraseJobStatus.DONE, OffsetDateTime.now(), "a"));
            dao.save(job("ds1", "bucket2", EraseJobStatus.PENDING, OffsetDateTime.now(), "a", "b"));
            dao.save(job("ds2", "bucket3", EraseJobStatus.PENDING, OffsetDateTime.now(), "a"));
        });

        assertThat(dao.findItems("ds1", "a")).hasSize(2);
        assertThat(dao.findItems("ds1", "c")).isEmpty();
    }

    @Test
    void findLatestErasure_should_only_return_erased_items_newest_first() {
        var now = OffsetDateTime.now();
        var older = job("ds1", "bucket1", EraseJobStatus.DONE, now.minusDays(2), "a");
        var newer = job("ds1", "bucket2", EraseJobStatus.DONE, now.minusDays(1), "a");
        db.inTransaction(() -> {
            dao.save(older);
            dao.save(newer);
            dao.save(job("ds1", "bucket3", EraseJobStatus.PENDING, now, "a", "b"));
        });

        assertThat(dao.findLatestErasure("ds1", "a")).get().extracting(item -> item.getJob().getId()).isEqualTo(newer.getId());
        assertThat(dao.findLatestErasure("ds1", "b")).isEmpty();
        assertThat(dao.findLatestErasure("ds2", "a")).isEmpty();
    }
}
