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

import io.dropwizard.testing.junit5.DAOTestExtension;
import io.dropwizard.testing.junit5.DropwizardExtensionsSupport;
import nl.knaw.dans.lobstore.db.EraseJobDao;
import nl.knaw.dans.lobstore.db.LocationDao;
import nl.knaw.dans.lobstore.db.TransferRequestDao;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(DropwizardExtensionsSupport.class)
class ErasePlannerTest {
    private static final String DS = "ds1";

    private final DAOTestExtension db = DAOTestExtension.newBuilder()
        .addEntityClass(Location.class)
        .addEntityClass(TransferRequest.class)
        .addEntityClass(Bucket.class)
        .addEntityClass(EraseJob.class)
        .addEntityClass(EraseItem.class)
        .build();

    private LocationDao locationDao;
    private TransferRequestDao transferRequestDao;
    private EraseJobDao eraseJobDao;
    private ErasePlanner planner;

    @BeforeEach
    void setUp() {
        locationDao = new LocationDao(db.getSessionFactory());
        transferRequestDao = new TransferRequestDao(db.getSessionFactory());
        eraseJobDao = new EraseJobDao(db.getSessionFactory());
        planner = new ErasePlanner(locationDao, transferRequestDao, eraseJobDao);
    }

    private void location(String datastation, String sha1Sum, String bucket) {
        db.inTransaction(() -> locationDao.save(Location.builder().datastation(datastation).sha1Sum(sha1Sum).bucketName(bucket).build()));
    }

    private void transfer(String datastation, String sha1Sum, TransferRequestStatus status) {
        db.inTransaction(() -> transferRequestDao.save(TransferRequest.builder()
            .id(UUID.randomUUID())
            .dataverseFileId(1L)
            .sha1Sum(sha1Sum)
            .datastation(datastation)
            .status(status)
            .created(OffsetDateTime.now())
            .build()));
    }

    private void eraseJob(String bucket, EraseJobStatus status, String sha1Sum) {
        var job = EraseJob.builder()
            .id(UUID.randomUUID())
            .datastation(DS)
            .bucket(bucket)
            .activeBucket(status == EraseJobStatus.DONE ? null : bucket)
            .status(status)
            .reason("test")
            .created(OffsetDateTime.now())
            .build();
        job.addItem(EraseItem.builder().datastation(DS).sha1Sum(sha1Sum).erased(status == EraseJobStatus.DONE ? OffsetDateTime.now() : null).build());
        db.inTransaction(() -> eraseJobDao.save(job));
    }

    private ErasePlanner.Plan plan(String... sha1Sums) {
        return db.inTransaction(() -> planner.plan(DS, List.of(sha1Sums)));
    }

    @Test
    void plan_should_group_the_files_per_bucket_and_list_the_other_files_of_each_bucket() {
        location(DS, "a", "bucket1");
        location(DS, "b", "bucket1");
        location(DS, "c", "bucket1");
        location(DS, "d", "bucket2");
        location("ds2", "e", "bucket1");

        var plan = plan("a", "b", "d");

        assertThat(plan.notFound()).isEmpty();
        assertThat(plan.hasConflicts()).isFalse();
        assertThat(plan.buckets()).containsExactly(
            new ErasePlanner.BucketPlan("bucket1", List.of("a", "b"), List.of("c")),
            new ErasePlanner.BucketPlan("bucket2", List.of("d"), List.of()));
        assertThat(plan.buckets().get(0).expectedOutcome()).isEqualTo(EraseOutcome.REWRITTEN);
        assertThat(plan.buckets().get(1).expectedOutcome()).isEqualTo(EraseOutcome.DELETED);
    }

    @Test
    void plan_should_report_files_that_are_not_in_the_lob_store() {
        location(DS, "a", "bucket1");
        location("ds2", "b", "bucket2");
        transfer(DS, "c", TransferRequestStatus.REJECTED);

        var plan = plan("a", "b", "c");

        assertThat(plan.notFound()).containsExactly("b", "c");
    }

    @Test
    void plan_should_report_files_with_a_transfer_in_progress_as_conflict_not_as_not_found() {
        transfer(DS, "a", TransferRequestStatus.DOWNLOADING);
        transfer("ds2", "b", TransferRequestStatus.DOWNLOADING);

        var plan = plan("a", "b");

        assertThat(plan.transfersInProgress()).containsExactly("a");
        assertThat(plan.notFound()).containsExactly("b");
        assertThat(plan.hasConflicts()).isTrue();
    }

    @Test
    void plan_should_report_erased_files_as_already_erased_not_as_not_found() {
        eraseJob("bucket1", EraseJobStatus.DONE, "a");

        var plan = plan("a");

        assertThat(plan.alreadyErased()).containsExactly("a");
        assertThat(plan.notFound()).isEmpty();
        assertThat(plan.hasConflicts()).isTrue();
    }

    @Test
    void plan_should_report_a_file_being_erased_through_its_busy_bucket() {
        location(DS, "b", "bucket2");
        eraseJob("bucket2", EraseJobStatus.UPLOADING, "b");

        var plan = plan("b");

        assertThat(plan.busyBuckets()).containsExactly("bucket2");
        assertThat(plan.alreadyErased()).isEmpty();
    }

    @Test
    void plan_should_accept_a_file_that_was_erased_and_stored_again() {
        eraseJob("bucket1", EraseJobStatus.DONE, "a");
        location(DS, "a", "bucket2");

        var plan = plan("a");

        assertThat(plan.hasConflicts()).isFalse();
        assertThat(plan.buckets()).extracting(ErasePlanner.BucketPlan::bucket).containsExactly("bucket2");
    }

    @Test
    void plan_should_report_buckets_with_an_unfinished_erase_job() {
        location(DS, "a", "bucket1");
        location(DS, "b", "bucket1");
        eraseJob("bucket1", EraseJobStatus.FAILED, "b");

        var plan = plan("a");

        assertThat(plan.busyBuckets()).containsExactly("bucket1");
        assertThat(plan.alreadyErased()).isEmpty();
    }

    @Test
    void createJobs_should_create_one_pending_job_per_bucket() {
        location(DS, "a", "bucket1");
        location(DS, "b", "bucket1");
        location(DS, "c", "bucket2");

        var jobs = db.inTransaction(() -> planner.createJobs(DS, planner.plan(DS, List.of("a", "b", "c")), "ticket 123"));

        assertThat(jobs).hasSize(2);
        assertThat(jobs).allSatisfy(job -> {
            assertThat(job.getStatus()).isEqualTo(EraseJobStatus.PENDING);
            assertThat(job.getActiveBucket()).isEqualTo(job.getBucket());
            assertThat(job.getReason()).isEqualTo("ticket 123");
            assertThat(job.getOutcome()).isNull();
        });
        assertThat(jobs.get(0).getItems()).extracting(EraseItem::getSha1Sum).containsExactly("a", "b");
        assertThat(jobs.get(1).getItems()).extracting(EraseItem::getSha1Sum).containsExactly("c");
        assertThat(db.inTransaction(() -> eraseJobDao.find(DS, List.of()))).hasSize(2);
    }

    @Test
    void createJobs_should_refuse_a_plan_with_problems() {
        var plan = plan("a");

        assertThatThrownBy(() -> planner.createJobs(DS, plan, "reason")).isInstanceOf(IllegalArgumentException.class);
    }
}
