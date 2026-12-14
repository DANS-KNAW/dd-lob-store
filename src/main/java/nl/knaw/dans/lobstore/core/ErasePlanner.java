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
import nl.knaw.dans.lobstore.db.EraseJobDao;
import nl.knaw.dans.lobstore.db.LocationDao;
import nl.knaw.dans.lobstore.db.TransferRequestDao;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

/**
 * Checks an erase request against the database and groups the files to erase per bucket. Used both for planning (dry run) and for creating the erase
 * jobs, so that both give the same answer.
 */
@RequiredArgsConstructor
public class ErasePlanner {
    private final LocationDao locationDao;
    private final TransferRequestDao transferRequestDao;
    private final EraseJobDao eraseJobDao;

    /**
     * The plan for one bucket.
     *
     * @param bucket the name of the bucket
     * @param erase  the files to erase from it
     * @param keep   the other files in it according to the database
     */
    public record BucketPlan(String bucket, List<String> erase, List<String> keep) {
        public EraseOutcome expectedOutcome() {
            return keep.isEmpty() ? EraseOutcome.DELETED : EraseOutcome.REWRITTEN;
        }
    }

    /**
     * The result of checking a request. If any of the lists of problems is not empty, the request must be refused as a whole.
     *
     * @param buckets             the plan per bucket, ordered by bucket name
     * @param notFound            files that are not in the LOB store and not being transferred to it
     * @param transfersInProgress files for which a transfer is in progress
     * @param alreadyErased       files that have been erased (and not stored again) or are being erased
     * @param busyBuckets         buckets that have an unfinished erase job
     */
    public record Plan(List<BucketPlan> buckets, List<String> notFound, List<String> transfersInProgress, List<String> alreadyErased,
                       List<String> busyBuckets) {
        public boolean hasConflicts() {
            return !transfersInProgress.isEmpty() || !alreadyErased.isEmpty() || !busyBuckets.isEmpty();
        }
    }

    /**
     * Checks the request and makes the plan. Does not change anything.
     *
     * @param datastation the Data Station
     * @param sha1Sums    the files to erase, without duplicates
     * @return the plan
     */
    public Plan plan(String datastation, Collection<String> sha1Sums) {
        var notFound = new TreeSet<String>();
        var transfersInProgress = new TreeSet<String>();
        var alreadyErased = new TreeSet<String>();
        var busyBuckets = new TreeSet<String>();
        Map<String, TreeSet<String>> eraseByBucket = new TreeMap<>();

        for (var sha1Sum : sha1Sums) {
            if (isTransferInProgress(datastation, sha1Sum)) {
                transfersInProgress.add(sha1Sum);
            }
            var items = eraseJobDao.findItems(datastation, sha1Sum);
            var location = locationDao.findByDatastationAndSha1Sum(datastation, sha1Sum);
            if (location.isPresent()) {
                // A file with a location can have been erased before and stored again (with force); then only an unfinished erasure is a conflict.
                if (items.stream().anyMatch(item -> item.getErased() == null)) {
                    alreadyErased.add(sha1Sum);
                }
                eraseByBucket.computeIfAbsent(location.get().getBucketName(), b -> new TreeSet<>()).add(sha1Sum);
            }
            else if (!items.isEmpty()) {
                alreadyErased.add(sha1Sum);
            }
            else if (!transfersInProgress.contains(sha1Sum)) {
                notFound.add(sha1Sum);
            }
        }

        List<BucketPlan> buckets = new ArrayList<>();
        for (var entry : eraseByBucket.entrySet()) {
            var bucket = entry.getKey();
            if (eraseJobDao.findUnfinishedByBucket(datastation, bucket).isPresent()) {
                busyBuckets.add(bucket);
            }
            var keep = new TreeSet<String>();
            for (var location : locationDao.findByBucketName(datastation, bucket)) {
                keep.add(location.getSha1Sum());
            }
            keep.removeAll(entry.getValue());
            buckets.add(new BucketPlan(bucket, List.copyOf(entry.getValue()), List.copyOf(keep)));
        }
        return new Plan(buckets, List.copyOf(notFound), List.copyOf(transfersInProgress), List.copyOf(alreadyErased), List.copyOf(busyBuckets));
    }

    /**
     * Creates and saves one PENDING erase job per bucket of the plan. The plan must have no problems.
     *
     * @param datastation the Data Station
     * @param plan        the plan, as returned by {@link #plan(String, Collection)}
     * @param reason      the reason for the erasure
     * @return the created jobs
     */
    public List<EraseJob> createJobs(String datastation, Plan plan, String reason) {
        if (!plan.notFound().isEmpty() || plan.hasConflicts()) {
            throw new IllegalArgumentException("Cannot create erase jobs for a plan with problems");
        }
        var now = OffsetDateTime.now();
        List<EraseJob> jobs = new ArrayList<>();
        for (var bucketPlan : plan.buckets()) {
            var job = EraseJob.builder()
                .id(UUID.randomUUID())
                .datastation(datastation)
                .bucket(bucketPlan.bucket())
                .activeBucket(bucketPlan.bucket())
                .status(EraseJobStatus.PENDING)
                .reason(reason)
                .created(now)
                .build();
            for (var sha1Sum : bucketPlan.erase()) {
                job.addItem(EraseItem.builder()
                    .datastation(datastation)
                    .sha1Sum(sha1Sum)
                    .build());
            }
            jobs.add(eraseJobDao.save(job));
        }
        return jobs;
    }

    private boolean isTransferInProgress(String datastation, String sha1Sum) {
        return transferRequestDao.findBySha1Sum(sha1Sum).stream()
            .filter(request -> request.getDatastation().equals(datastation))
            .anyMatch(TransferRequest::isInProgress);
    }
}
