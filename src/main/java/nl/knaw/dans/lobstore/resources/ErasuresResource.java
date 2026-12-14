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

import io.dropwizard.hibernate.UnitOfWork;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.lobstore.Conversions;
import nl.knaw.dans.lobstore.api.EraseConflictDto;
import nl.knaw.dans.lobstore.api.EraseJobStatusDto;
import nl.knaw.dans.lobstore.api.EraseNotFoundDto;
import nl.knaw.dans.lobstore.api.EraseRequestDto;
import nl.knaw.dans.lobstore.core.EraseJobStatus;
import nl.knaw.dans.lobstore.core.ErasePlanner;
import nl.knaw.dans.lobstore.core.ErasePlanner.Plan;
import nl.knaw.dans.lobstore.db.EraseJobDao;
import org.mapstruct.factory.Mappers;

import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.Response;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

@Slf4j
@RequiredArgsConstructor
public class ErasuresResource implements ErasuresApi {
    private static final Pattern SHA1_PATTERN = Pattern.compile("[0-9a-f]{40}");

    private final Conversions conversions = Mappers.getMapper(Conversions.class);
    private final ErasePlanner erasePlanner;
    private final EraseJobDao eraseJobDao;
    private final Set<String> datastations;
    private final boolean enabled;

    @Override
    @UnitOfWork
    public Response addErasures(EraseRequestDto eraseRequest) {
        checkEnabled();
        var sha1Sums = validate(eraseRequest);
        var plan = erasePlanner.plan(eraseRequest.getDatastation(), sha1Sums);
        checkNoProblems(plan);
        var jobs = erasePlanner.createJobs(eraseRequest.getDatastation(), plan, eraseRequest.getReason().trim());
        for (var job : jobs) {
            log.info("Created erase job {} for bucket {} of datastation {}: {} file(s); reason: {}", job.getId(), job.getBucket(),
                job.getDatastation(),
                job.getItems().size(), job.getReason());
        }
        return Response.status(Response.Status.ACCEPTED)
            .entity(jobs.stream().map(conversions::convert).toList())
            .build();
    }

    @Override
    @UnitOfWork
    public Response planErasures(EraseRequestDto eraseRequest) {
        var sha1Sums = validate(eraseRequest);
        var plan = erasePlanner.plan(eraseRequest.getDatastation(), sha1Sums);
        checkNoProblems(plan);
        return Response.ok(plan.buckets().stream().map(conversions::convert).toList()).build();
    }

    @Override
    @UnitOfWork
    public Response getErasures(String datastation, List<EraseJobStatusDto> status) {
        var statuses = status == null ? List.<EraseJobStatus> of() : status.stream().map(s -> EraseJobStatus.valueOf(s.name())).toList();
        var jobs = eraseJobDao.find(datastation, statuses);
        return Response.ok(jobs.stream().map(conversions::convertWithoutItems).toList()).build();
    }

    @Override
    @UnitOfWork
    public Response getErasure(UUID id) {
        return eraseJobDao.findById(id)
            .map(job -> Response.ok(conversions.convert(job)).build())
            .orElseThrow(() -> new WebApplicationException("Erase job not found: " + id, Response.Status.NOT_FOUND));
    }

    @Override
    @UnitOfWork
    public Response retryErasure(UUID id) {
        checkEnabled();
        var job = eraseJobDao.findById(id)
            .orElseThrow(() -> new WebApplicationException("Erase job not found: " + id, Response.Status.NOT_FOUND));
        if (job.getStatus() != EraseJobStatus.FAILED) {
            throw new WebApplicationException("Erase job " + id + " has not failed; its status is " + job.getStatus(), Response.Status.CONFLICT);
        }
        log.info("Retrying erase job {} for bucket {} of datastation {}; it failed with: {}", id, job.getBucket(), job.getDatastation(),
            job.getMessage());
        job.setStatus(EraseJobStatus.PENDING);
        job.setMessage(null);
        job.setNotBefore(null);
        return Response.ok(conversions.convert(eraseJobDao.save(job))).build();
    }

    private void checkEnabled() {
        if (!enabled) {
            throw new WebApplicationException("Erasing files is disabled in the configuration of the service", Response.Status.FORBIDDEN);
        }
    }

    /**
     * Validates the request and returns its SHA-1 hashes without duplicates, in the order given.
     */
    private Set<String> validate(EraseRequestDto eraseRequest) {
        if (eraseRequest == null) {
            throw badRequest("The request has no body");
        }
        if (isBlank(eraseRequest.getDatastation())) {
            throw badRequest("No datastation given");
        }
        if (!datastations.contains(eraseRequest.getDatastation())) {
            throw badRequest("Unknown datastation: " + eraseRequest.getDatastation());
        }
        if (eraseRequest.getSha1Sums() == null || eraseRequest.getSha1Sums().isEmpty()) {
            throw badRequest("No SHA-1 hashes given");
        }
        if (isBlank(eraseRequest.getReason())) {
            throw badRequest("No reason given");
        }
        List<String> invalid = new ArrayList<>();
        var sha1Sums = new LinkedHashSet<String>();
        for (var sha1Sum : eraseRequest.getSha1Sums()) {
            if (sha1Sum == null || !SHA1_PATTERN.matcher(sha1Sum).matches()) {
                invalid.add(String.valueOf(sha1Sum));
            }
            else {
                sha1Sums.add(sha1Sum);
            }
        }
        if (!invalid.isEmpty()) {
            throw badRequest("Not a SHA-1 hash (40 lowercase hexadecimal digits): " + String.join(", ", invalid));
        }
        return sha1Sums;
    }

    private void checkNoProblems(Plan plan) {
        if (!plan.notFound().isEmpty()) {
            throw new WebApplicationException(Response.status(Response.Status.NOT_FOUND)
                .entity(new EraseNotFoundDto()
                    .message("Not in the LOB store of the datastation, and not being transferred to it")
                    .sha1Sums(plan.notFound()))
                .build());
        }
        if (plan.hasConflicts()) {
            throw new WebApplicationException(Response.status(Response.Status.CONFLICT)
                .entity(new EraseConflictDto()
                    .message("Some files cannot be erased now")
                    .transfersInProgress(plan.transfersInProgress())
                    .alreadyErased(plan.alreadyErased())
                    .busyBuckets(plan.busyBuckets()))
                .build());
        }
    }

    private static WebApplicationException badRequest(String message) {
        return new WebApplicationException(message, Response.Status.BAD_REQUEST);
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
