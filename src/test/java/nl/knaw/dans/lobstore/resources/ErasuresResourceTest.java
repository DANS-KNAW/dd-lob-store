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
package nl.knaw.dans.lobstore.resources;

import io.dropwizard.testing.junit5.DropwizardExtensionsSupport;
import io.dropwizard.testing.junit5.ResourceExtension;
import nl.knaw.dans.lobstore.api.EraseConflictDto;
import nl.knaw.dans.lobstore.api.EraseJobDto;
import nl.knaw.dans.lobstore.api.EraseJobStatusDto;
import nl.knaw.dans.lobstore.api.EraseNotFoundDto;
import nl.knaw.dans.lobstore.api.EraseOutcomeDto;
import nl.knaw.dans.lobstore.api.ErasePlanItemDto;
import nl.knaw.dans.lobstore.api.EraseRequestDto;
import nl.knaw.dans.lobstore.core.EraseItem;
import nl.knaw.dans.lobstore.core.EraseJob;
import nl.knaw.dans.lobstore.core.EraseJobStatus;
import nl.knaw.dans.lobstore.core.ErasePlanner;
import nl.knaw.dans.lobstore.core.ErasePlanner.BucketPlan;
import nl.knaw.dans.lobstore.core.ErasePlanner.Plan;
import nl.knaw.dans.lobstore.db.EraseJobDao;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import javax.ws.rs.client.Entity;
import javax.ws.rs.core.GenericType;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(DropwizardExtensionsSupport.class)
class ErasuresResourceTest {
    private static final String SHA1_A = "a".repeat(40);
    private static final String SHA1_B = "b".repeat(40);

    private static final ErasePlanner planner = mock(ErasePlanner.class);
    private static final EraseJobDao eraseJobDao = mock(EraseJobDao.class);

    private static final ResourceExtension EXT = ResourceExtension.builder()
        .addResource(new ErasuresResource(planner, eraseJobDao, Set.of("ds1"), true))
        .build();

    private static final ResourceExtension DISABLED = ResourceExtension.builder()
        .addResource(new ErasuresResource(planner, eraseJobDao, Set.of("ds1"), false))
        .build();

    @AfterEach
    void tearDown() {
        reset(planner, eraseJobDao);
    }

    private static EraseRequestDto request(String... sha1Sums) {
        return new EraseRequestDto().datastation("ds1").sha1Sums(List.of(sha1Sums)).reason("ticket 123");
    }

    private static Plan planWithoutProblems(BucketPlan... buckets) {
        return new Plan(List.of(buckets), List.of(), List.of(), List.of(), List.of());
    }

    private static EraseJob job(String bucket, EraseJobStatus status, String... sha1Sums) {
        var job = EraseJob.builder()
            .id(UUID.randomUUID())
            .datastation("ds1")
            .bucket(bucket)
            .activeBucket(bucket)
            .status(status)
            .reason("ticket 123")
            .created(OffsetDateTime.now())
            .build();
        for (var sha1Sum : sha1Sums) {
            job.addItem(EraseItem.builder().datastation("ds1").sha1Sum(sha1Sum).build());
        }
        return job;
    }

    private static Response post(ResourceExtension ext, String path, Object body) {
        return ext.target(path).request(MediaType.APPLICATION_JSON).post(Entity.entity(body, MediaType.APPLICATION_JSON));
    }

    @Test
    void addErasures_should_return_202_with_one_job_per_bucket() {
        var plan = planWithoutProblems(new BucketPlan("bucket1", List.of(SHA1_A), List.of()), new BucketPlan("bucket2", List.of(SHA1_B), List.of()));
        when(planner.plan(eq("ds1"), any())).thenReturn(plan);
        when(planner.createJobs("ds1", plan, "ticket 123"))
            .thenReturn(List.of(job("bucket1", EraseJobStatus.PENDING, SHA1_A), job("bucket2", EraseJobStatus.PENDING, SHA1_B)));

        var response = post(EXT, "/erasures", request(SHA1_A, SHA1_B));

        assertThat(response.getStatus()).isEqualTo(202);
        var jobs = response.readEntity(new GenericType<List<EraseJobDto>>() {

        });
        assertThat(jobs).extracting(EraseJobDto::getBucket).containsExactly("bucket1", "bucket2");
        assertThat(jobs.get(0).getStatus()).isEqualTo(EraseJobStatusDto.PENDING);
        assertThat(jobs.get(0).getItems()).hasSize(1);
        assertThat(jobs.get(0).getItems().get(0).getSha1Sum()).isEqualTo(SHA1_A);
        assertThat(jobs.get(0).getItems().get(0).getJobId()).isEqualTo(jobs.get(0).getId());
    }

    @Test
    void addErasures_should_pass_each_sha1_once_and_trim_the_reason() {
        var plan = planWithoutProblems(new BucketPlan("bucket1", List.of(SHA1_A), List.of()));
        when(planner.plan(eq("ds1"), any())).thenReturn(plan);
        when(planner.createJobs(eq("ds1"), any(), anyString())).thenReturn(List.of());

        post(EXT, "/erasures", new EraseRequestDto().datastation("ds1").sha1Sums(List.of(SHA1_A, SHA1_A)).reason("  ticket 123 "));

        verify(planner).plan("ds1", Set.of(SHA1_A));
        verify(planner).createJobs("ds1", plan, "ticket 123");
    }

    @Test
    void addErasures_should_return_403_when_disabled() {
        var response = post(DISABLED, "/erasures", request(SHA1_A));

        assertThat(response.getStatus()).isEqualTo(403);
        verify(planner, never()).plan(anyString(), any());
    }

    @Test
    void addErasures_should_return_400_for_an_invalid_request() {
        assertThat(post(EXT, "/erasures", new EraseRequestDto().datastation("unknown").sha1Sums(List.of(SHA1_A)).reason("r")).getStatus()).isEqualTo(
            400);
        assertThat(post(EXT, "/erasures", new EraseRequestDto().datastation("ds1").sha1Sums(List.of()).reason("r")).getStatus()).isEqualTo(400);
        assertThat(post(EXT, "/erasures", new EraseRequestDto().datastation("ds1").sha1Sums(List.of(SHA1_A)).reason(" ")).getStatus()).isEqualTo(400);
        assertThat(post(EXT, "/erasures", new EraseRequestDto().datastation("ds1").sha1Sums(List.of("ABC")).reason("r")).getStatus()).isEqualTo(400);
        verify(planner, never()).plan(anyString(), any());
    }

    @Test
    void addErasures_should_return_422_if_a_required_property_is_missing() {
        // Checked by Dropwizard's validation of the required properties, before the resource method is called
        assertThat(post(EXT, "/erasures", new EraseRequestDto().sha1Sums(List.of(SHA1_A)).reason("r")).getStatus()).isEqualTo(422);
        verify(planner, never()).plan(anyString(), any());
    }

    @Test
    void addErasures_should_return_400_without_body() {
        var response = EXT.target("/erasures").request(MediaType.APPLICATION_JSON).post(Entity.json(""));

        assertThat(response.getStatus()).isEqualTo(400);
    }

    @Test
    void addErasures_should_return_404_for_unknown_files_and_create_no_jobs() {
        when(planner.plan(eq("ds1"), any())).thenReturn(new Plan(List.of(), List.of(SHA1_B), List.of(), List.of(), List.of()));

        var response = post(EXT, "/erasures", request(SHA1_A, SHA1_B));

        assertThat(response.getStatus()).isEqualTo(404);
        assertThat(response.readEntity(EraseNotFoundDto.class).getSha1Sums()).containsExactly(SHA1_B);
        verify(planner, never()).createJobs(anyString(), any(), anyString());
    }

    @Test
    void addErasures_should_return_409_with_the_conflicts_and_create_no_jobs() {
        when(planner.plan(eq("ds1"), any())).thenReturn(new Plan(List.of(), List.of(), List.of(SHA1_A), List.of(SHA1_B), List.of("bucket1")));

        var response = post(EXT, "/erasures", request(SHA1_A, SHA1_B));

        assertThat(response.getStatus()).isEqualTo(409);
        var conflict = response.readEntity(EraseConflictDto.class);
        assertThat(conflict.getTransfersInProgress()).containsExactly(SHA1_A);
        assertThat(conflict.getAlreadyErased()).containsExactly(SHA1_B);
        assertThat(conflict.getBusyBuckets()).containsExactly("bucket1");
        verify(planner, never()).createJobs(anyString(), any(), anyString());
    }

    @Test
    void planErasures_should_return_the_plan_also_when_disabled() {
        when(planner.plan(eq("ds1"), any())).thenReturn(planWithoutProblems(
            new BucketPlan("bucket1", List.of(SHA1_A), List.of(SHA1_B)),
            new BucketPlan("bucket2", List.of(SHA1_B), List.of())));

        var response = post(DISABLED, "/erasures/plan", request(SHA1_A));

        assertThat(response.getStatus()).isEqualTo(200);
        var items = response.readEntity(new GenericType<List<ErasePlanItemDto>>() {

        });
        assertThat(items).extracting(ErasePlanItemDto::getOutcome).containsExactly(EraseOutcomeDto.REWRITTEN, EraseOutcomeDto.DELETED);
        assertThat(items.get(0).getKeep()).containsExactly(SHA1_B);
        verify(planner, never()).createJobs(anyString(), any(), anyString());
    }

    @Test
    void getErasures_should_return_the_jobs_without_items() {
        when(eraseJobDao.find("ds1", List.of(EraseJobStatus.FAILED))).thenReturn(List.of(job("bucket1", EraseJobStatus.FAILED, SHA1_A)));

        var response = EXT.target("/erasures").queryParam("datastation", "ds1").queryParam("status", "FAILED").request().get();

        assertThat(response.getStatus()).isEqualTo(200);
        var jobs = response.readEntity(new GenericType<List<EraseJobDto>>() {

        });
        assertThat(jobs).hasSize(1);
        assertThat(jobs.get(0).getItems()).isNullOrEmpty();
    }

    @Test
    void getErasures_should_pass_all_given_statuses_and_none_if_absent() {
        when(eraseJobDao.find(null, List.of(EraseJobStatus.RECALLING, EraseJobStatus.FAILED))).thenReturn(
            List.of(job("bucket1", EraseJobStatus.FAILED, SHA1_A)));
        when(eraseJobDao.find(null, List.of())).thenReturn(List.of());

        var some = EXT.target("/erasures").queryParam("status", "RECALLING", "FAILED").request().get();
        var all = EXT.target("/erasures").request().get();

        assertThat(some.readEntity(new GenericType<List<EraseJobDto>>() {

        })).hasSize(1);
        assertThat(all.readEntity(new GenericType<List<EraseJobDto>>() {

        })).isEmpty();
    }

    @Test
    void getErasure_should_return_the_job_with_items_or_404() {
        var job = job("bucket1", EraseJobStatus.PENDING, SHA1_A);
        when(eraseJobDao.findById(job.getId())).thenReturn(Optional.of(job));

        var response = EXT.target("/erasures/" + job.getId()).request().get();

        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.readEntity(EraseJobDto.class).getItems()).hasSize(1);
        assertThat(EXT.target("/erasures/" + UUID.randomUUID()).request().get().getStatus()).isEqualTo(404);
    }

    @Test
    void retryErasure_should_set_a_failed_job_to_pending() {
        var job = job("bucket1", EraseJobStatus.FAILED, SHA1_A);
        job.setMessage("checksum failure");
        when(eraseJobDao.findById(job.getId())).thenReturn(Optional.of(job));
        when(eraseJobDao.save(job)).thenReturn(job);

        var response = post(EXT, "/erasures/" + job.getId() + "/retry", "");

        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(job.getStatus()).isEqualTo(EraseJobStatus.PENDING);
        assertThat(job.getMessage()).isNull();
    }

    @Test
    void retryErasure_should_return_409_for_a_job_that_has_not_failed() {
        var job = job("bucket1", EraseJobStatus.UPLOADING, SHA1_A);
        when(eraseJobDao.findById(job.getId())).thenReturn(Optional.of(job));

        assertThat(post(EXT, "/erasures/" + job.getId() + "/retry", "").getStatus()).isEqualTo(409);
        assertThat(job.getStatus()).isEqualTo(EraseJobStatus.UPLOADING);
    }

    @Test
    void retryErasure_should_return_403_when_disabled_and_404_for_an_unknown_job() {
        assertThat(post(DISABLED, "/erasures/" + UUID.randomUUID() + "/retry", "").getStatus()).isEqualTo(403);
        assertThat(post(EXT, "/erasures/" + UUID.randomUUID() + "/retry", "").getStatus()).isEqualTo(404);
    }
}
