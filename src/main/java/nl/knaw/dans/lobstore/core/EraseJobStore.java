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
import nl.knaw.dans.lobstore.db.EraseJobDao;
import nl.knaw.dans.lobstore.db.LocationDao;

import java.time.OffsetDateTime;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Reads and changes erase jobs, each call in a transaction of its own, so that the long-running steps of a job are not done inside a transaction.
 */
@Slf4j
@RequiredArgsConstructor
public class EraseJobStore {
    private static final int MAX_MESSAGE_LENGTH = 4000;

    private final EraseJobDao eraseJobDao;
    private final LocationDao locationDao;
    private final UnitOfWorkRunner unitOfWorkRunner;

    /**
     * The state of an erase job, detached from the database.
     */
    public record JobState(UUID id, String datastation, String bucket, EraseJobStatus status, EraseOutcome outcome, boolean indexOnly,
                           OffsetDateTime recallRequested, int downloadAttempts, Set<String> erase) {
    }

    public JobState get(UUID id) {
        return inTransaction(() -> {
            var job = find(id);
            var eraseItems = job.getItems().stream().map(EraseItem::getSha1Sum).collect(Collectors.toCollection(TreeSet::new));
            return new JobState(job.getId(), job.getDatastation(), job.getBucket(), job.getStatus(), job.getOutcome(),
                Boolean.TRUE.equals(job.getIndexOnly()),
                job.getRecallRequested(), job.getDownloadAttempts() == null ? 0 : job.getDownloadAttempts(), eraseItems);
        });
    }

    /**
     * Returns the SHA-1s of the files in the bucket that the job keeps, according to the database: the locations that point to the bucket, minus the
     * files to erase.
     */
    public Set<String> getKeptLocations(JobState job) {
        return inTransaction(() -> locationDao.findByBucketName(job.datastation(), job.bucket()).stream()
            .map(Location::getSha1Sum)
            .filter(sha1Sum -> !job.erase().contains(sha1Sum))
            .collect(Collectors.toCollection(TreeSet::new)));
    }

    /**
     * Changes the job. The message and the time before which the job is not resumed are cleared first, as they belong to the previous attempt.
     */
    public void update(UUID id, Consumer<EraseJob> change) {
        inTransaction(() -> {
            var job = find(id);
            job.setMessage(null);
            job.setNotBefore(null);
            change.accept(job);
            eraseJobDao.save(job);
            return null;
        });
    }

    public void setStatus(UUID id, EraseJobStatus status) {
        update(id, job -> job.setStatus(status));
    }

    /**
     * Sets the job to FAILED. It keeps its bucket, so that no other job can be started for it before this one is retried and done.
     */
    public void fail(UUID id, String message) {
        update(id, job -> {
            job.setStatus(EraseJobStatus.FAILED);
            job.setMessage(truncate(message));
        });
    }

    /**
     * Leaves the job in its step, to be resumed after the given time.
     */
    public void postpone(UUID id, String message, OffsetDateTime notBefore) {
        update(id, job -> {
            job.setMessage(truncate(message));
            job.setNotBefore(notBefore);
        });
    }

    /**
     * Deletes the locations of the erased files and marks the items of the job as erased, in one transaction, and sets the job to DELETING_OLD.
     */
    public void switchLocations(UUID id) {
        inTransaction(() -> {
            var job = find(id);
            var now = OffsetDateTime.now();
            for (var item : job.getItems()) {
                locationDao.findByDatastationAndSha1Sum(job.getDatastation(), item.getSha1Sum())
                    .filter(location -> location.getBucketName().equals(job.getBucket()))
                    .ifPresent(locationDao::delete);
                item.setErased(now);
            }
            job.setStatus(EraseJobStatus.DELETING_OLD);
            job.setMessage(null);
            job.setNotBefore(null);
            eraseJobDao.save(job);
            log.info("Erase job {}: deleted the locations of {} file(s) of bucket {}", id, job.getItems().size(), job.getBucket());
            return null;
        });
    }

    /**
     * Sets the job to DONE and releases its bucket.
     */
    public void finish(UUID id) {
        update(id, job -> {
            job.setStatus(EraseJobStatus.DONE);
            job.setFinished(OffsetDateTime.now());
            job.setActiveBucket(null);
        });
    }

    public <T> T inTransaction(Supplier<T> work) {
        return unitOfWorkRunner.call(work);
    }

    private EraseJob find(UUID id) {
        return eraseJobDao.findById(id).orElseThrow(() -> new IllegalStateException("Erase job not found: " + id));
    }

    private static String truncate(String message) {
        return message == null || message.length() <= MAX_MESSAGE_LENGTH ? message : message.substring(0, MAX_MESSAGE_LENGTH - 3) + "...";
    }
}
