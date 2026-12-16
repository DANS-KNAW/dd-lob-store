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
import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.lobstore.config.DataStationConfig;
import nl.knaw.dans.lobstore.config.EraseConfig;
import nl.knaw.dans.lobstore.core.DmfTarListing.Member;
import nl.knaw.dans.lobstore.core.EraseJobStore.JobState;
import org.apache.commons.io.FileUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Runs an erase job: removes files from a bucket by repacking the bucket without them under the same name, or deletes the bucket if it holds no other
 * files. The job goes through its steps until it is done, has failed, or has to wait (for a recall, for disk space, or after an error that may be
 * temporary); a later run resumes it from the beginning of its current step. Every step can be repeated. Errors that are not resolved by trying again
 * can only occur up to and including VERIFYING, before the old version of the bucket or the locations are touched.
 */
@Slf4j
@RequiredArgsConstructor
public class EraseJobTask implements Runnable {
    static final String QUOTA_TARGET = "erase";
    private static final String MEMBERS_FILE = "members.txt";
    private static final String EXTRACT_LIST = "extract.list";

    private final UUID jobId;
    private final EraseJobStore store;
    private final EraseConfig config;
    private final Map<String, DataStationConfig> datastations;
    private final LocalDmfTar localDmfTar;
    private final MoratoriumManager moratoriumManager;
    private final CommandRunner commandRunner;
    private final QuotaManager quotaManager;
    private final DataSize minimalBucketSize;

    @Override
    public void run() {
        try {
            runSteps();
        }
        catch (Exception e) {
            log.error("Erase job {}: unexpected error", jobId, e);
        }
    }

    private void runSteps() {
        while (true) {
            var job = store.get(jobId);
            if (job.status() == EraseJobStatus.DONE || job.status() == EraseJobStatus.FAILED || moratoriumManager.isUnderMoratorium()) {
                return;
            }
            var datastation = datastations.get(job.datastation());
            if (datastation == null) {
                store.fail(jobId, "Datastation not configured: " + job.datastation());
                return;
            }
            var host = new DmfHost(config, datastation.getLobstore(), moratoriumManager, commandRunner);
            boolean proceed;
            try {
                log.info("Erase job {}: {} (bucket {})", jobId, job.status(), job.bucket());
                proceed = runStep(job, host);
            }
            catch (EraseFailedException e) {
                log.error("Erase job {} failed in step {}: {}", jobId, job.status(), e.getMessage());
                store.fail(jobId, e.getMessage());
                return;
            }
            catch (Exception e) {
                log.warn("Erase job {}: error in step {}; retrying after {}", jobId, job.status(), config.getRetryDelay(), e);
                store.postpone(jobId, "Error in step %s, retrying after %s: %s".formatted(job.status(), config.getRetryDelay(), e.getMessage()),
                    OffsetDateTime.now().plus(config.getRetryDelay().toJavaDuration()));
                return;
            }
            if (!proceed) {
                return;
            }
        }
    }

    /**
     * @return whether to continue with the next step
     */
    private boolean runStep(JobState job, DmfHost host) throws IOException {
        return switch (job.status()) {
            case PENDING -> start(job, host);
            case RECALLING -> recall(job, host);
            case DOWNLOADING -> download(job, host);
            case VERIFYING_DOWNLOAD -> verifyDownload(job, host);
            case EXTRACTING -> extract(job);
            case PACKAGING -> pack(job);
            case UPLOADING -> upload(job, host);
            case VERIFYING -> verifyNewVersion(job, host);
            case SWAPPING -> swap(job, host);
            case SWITCHING -> switchLocations(job);
            case DELETING_OLD -> deleteOld(job, host);
            case DONE, FAILED -> false;
        };
    }

    /**
     * Cleans up what an earlier attempt may have left (after a retry), and decides whether to recall the whole bucket or only its index files.
     */
    private boolean start(JobState job, DmfHost host) throws IOException {
        deleteLocally(workDir(job));
        host.delete(List.of(job.bucket() + ".partial"));
        releaseClaim();
        var indexOnly = store.getKeptLocations(job).isEmpty();
        if (indexOnly) {
            log.info("Erase job {}: bucket {} holds only files to erase, according to the database; recalling its index files only", jobId,
                job.bucket());
        }
        store.update(jobId, j -> {
            j.setIndexOnly(indexOnly);
            j.setRecallRequested(null);
            j.setDownloadAttempts(0);
            j.setOutcome(null);
            j.setStatus(EraseJobStatus.RECALLING);
        });
        return true;
    }

    private boolean recall(JobState job, DmfHost host) throws IOException {
        if (job.recallRequested() == null) {
            host.requestRecall(job.bucket(), job.indexOnly() ? "*.idx" : "*");
            store.update(jobId, j -> j.setRecallRequested(OffsetDateTime.now()));
        }
        if (!host.isRecalled(job.bucket(), job.indexOnly())) {
            var maxWait = config.getRecall().getMaxRecallWait();
            if (job.recallRequested() != null && OffsetDateTime.now().isAfter(job.recallRequested().plus(maxWait.toJavaDuration()))) {
                throw new EraseFailedException(
                    "The recall of the %s from tape, requested at %s, did not complete within %s; retry the job to request it again"
                        .formatted(job.indexOnly() ? "index files" : "bucket", job.recallRequested(), maxWait));
            }
            var interval = config.getRecall().getCheckInterval();
            store.postpone(jobId,
                "Waiting for the recall of the %s from tape; checking again after %s".formatted(job.indexOnly() ? "index files" : "bucket",
                    interval), OffsetDateTime.now().plus(interval.toJavaDuration()));
            return false;
        }
        var members = DmfTarListing.parseFiles(host.list(host.archivePath(job.bucket())));
        var names = members.stream().map(Member::name).collect(Collectors.toSet());
        var notInBucket = difference(job.erase(), names);
        if (!notInBucket.isEmpty()) {
            throw new EraseFailedException("The bucket does not hold these files to erase: " + notInBucket);
        }
        var keptNotInBucket = difference(store.getKeptLocations(job), names);
        if (!keptNotInBucket.isEmpty()) {
            throw new EraseFailedException("The bucket does not hold these files, which the database says it holds: " + keptNotInBucket);
        }
        var keep = keptMembers(members, job);
        if (keep.isEmpty()) {
            log.info("Erase job {}: bucket {} holds no other files; it will be deleted", jobId, job.bucket());
            store.update(jobId, j -> {
                j.setOutcome(EraseOutcome.DELETED);
                j.setStatus(EraseJobStatus.SWITCHING);
            });
            return true;
        }
        if (job.indexOnly()) {
            log.warn("Erase job {}: bucket {} also holds {} file(s) without a location in the database, which are kept; recalling the whole bucket",
                jobId,
                job.bucket(), keep.size());
            store.update(jobId, j -> {
                j.setIndexOnly(false);
                j.setRecallRequested(null);
            });
            return true;
        }
        Files.createDirectories(workDir(job));
        writeMembers(workDir(job).resolve(MEMBERS_FILE), members);
        store.update(jobId, j -> {
            j.setOutcome(EraseOutcome.REWRITTEN);
            j.setStatus(EraseJobStatus.DOWNLOADING);
        });
        return true;
    }

    private boolean download(JobState job, DmfHost host) throws IOException {
        var members = readMembers(workDir(job).resolve(MEMBERS_FILE));
        // Room for the download plus the extracted files, then for the extracted files plus the new version
        var needed = 2 * members.stream().mapToLong(Member::size).sum() + minimalBucketSize.toBytes();
        if (!store.inTransaction(() -> quotaManager.ensureClaimed(claimId(), QUOTA_TARGET, needed))) {
            var delay = config.getRetryDelay();
            store.postpone(jobId, "Waiting for %d bytes of disk space; trying again after %s".formatted(needed, delay),
                OffsetDateTime.now().plus(delay.toJavaDuration()));
            return false;
        }
        Files.createDirectories(downloadDir(job));
        host.download(job.bucket(), downloadDir(job));
        store.setStatus(jobId, config.isVerifyDownloadedCopy() ? EraseJobStatus.VERIFYING_DOWNLOAD : EraseJobStatus.EXTRACTING);
        return true;
    }

    /**
     * Verifies the downloaded copy. If it is invalid, it is downloaded once more; if that copy is invalid too, the bucket is verified on the DMF host
     * to tell a damaged bucket from a transfer problem.
     */
    @SuppressWarnings("SameReturnValue")
    private boolean verifyDownload(JobState job, DmfHost host) throws IOException {
        if (localDmfTar.verify(downloadedArchive(job))) {
            store.setStatus(jobId, EraseJobStatus.EXTRACTING);
            return true;
        }
        var attempts = job.downloadAttempts() + 1;
        if (attempts < 2) {
            log.warn("Erase job {}: the downloaded copy of bucket {} is invalid; downloading it again", jobId, job.bucket());
            deleteLocally(downloadDir(job));
            store.update(jobId, j -> {
                j.setDownloadAttempts(attempts);
                j.setStatus(EraseJobStatus.DOWNLOADING);
            });
            return true;
        }
        if (host.verify(host.archivePath(job.bucket()))) {
            throw new EraseFailedException("The downloaded copy of the bucket failed verification twice, while the bucket on the DMF host passed it; "
                + "probably a transfer problem");
        }
        throw new EraseFailedException("The bucket on the DMF host failed verification; it is damaged. Nothing was changed.");
    }

    /**
     * Extracts the files to keep, checks their SHA-1s against their names, and deletes the downloaded copy.
     */
    private boolean extract(JobState job) throws IOException {
        var members = readMembers(workDir(job).resolve(MEMBERS_FILE));
        var keep = keptMembers(members, job);
        var newDir = newDir(job);
        deleteLocally(newDir);
        Files.createDirectories(newDir);
        var extractList = workDir(job).resolve(EXTRACT_LIST);
        Files.writeString(extractList, keep.stream().map(member -> "./" + member.name() + "\0").collect(Collectors.joining()),
            StandardCharsets.UTF_8);
        localDmfTar.extract(downloadedArchive(job), extractList, newDir);
        checkExtractedFiles(newDir, keep);
        deleteLocally(downloadDir(job));
        Files.delete(extractList);
        store.setStatus(jobId, EraseJobStatus.PACKAGING);
        return true;
    }

    private boolean pack(JobState job) throws IOException {
        var newDir = newDir(job);
        var newArchive = newArchive(job);
        if (!Files.exists(newDir) && Files.isDirectory(newArchive)) {
            // Interrupted after the new version was created and the extracted files deleted
            store.setStatus(jobId, EraseJobStatus.UPLOADING);
            return true;
        }
        deleteLocally(newArchive);
        var keep = keptMembers(readMembers(workDir(job).resolve(MEMBERS_FILE)), job);
        var total = keep.stream().mapToLong(Member::size).sum();
        if (total < minimalBucketSize.toBytes()) {
            Padding.write(newDir.resolve(Padding.FILE_NAME), minimalBucketSize.toBytes() - total, minimalBucketSize);
        }
        localDmfTar.create(newDir, newArchive);
        deleteLocally(newDir);
        store.setStatus(jobId, EraseJobStatus.UPLOADING);
        return true;
    }

    private boolean upload(JobState job, DmfHost host) {
        host.upload(newArchive(job), job.bucket());
        store.setStatus(jobId, EraseJobStatus.VERIFYING);
        return true;
    }

    /**
     * Verifies the new version on the DMF host, and checks that it holds exactly the files to keep.
     */
    private boolean verifyNewVersion(JobState job, DmfHost host) throws IOException {
        var archive = host.partialArchivePath(job.bucket());
        if (!host.verify(archive)) {
            throw new EraseFailedException("The new version of the bucket failed verification on the DMF host");
        }
        var expected = keptMembers(readMembers(workDir(job).resolve(MEMBERS_FILE)), job).stream().map(Member::name).collect(Collectors.toSet());
        var actual = DmfTarListing.parseFiles(host.list(archive)).stream().map(Member::name).filter(name -> !name.equals(Padding.FILE_NAME))
            .collect(Collectors.toSet());
        if (!actual.equals(expected)) {
            throw new EraseFailedException("The new version of the bucket does not hold the expected files; missing: %s, unexpected: %s".formatted(
                difference(expected, actual), difference(actual, expected)));
        }
        store.setStatus(jobId, EraseJobStatus.SWAPPING);
        return true;
    }

    private boolean swap(JobState job, DmfHost host) {
        host.swap(job.bucket());
        store.setStatus(jobId, EraseJobStatus.SWITCHING);
        return true;
    }

    private boolean switchLocations(JobState job) {
        store.switchLocations(jobId);
        return true;
    }

    private boolean deleteOld(JobState job, DmfHost host) throws IOException {
        if (job.outcome() == EraseOutcome.DELETED) {
            host.delete(List.of(job.bucket() + ".dmftar", job.bucket() + ".partial", job.bucket() + ".old"));
        }
        else {
            host.delete(List.of(job.bucket() + ".old", job.bucket() + ".partial"));
        }
        deleteLocally(workDir(job));
        releaseClaim();
        store.finish(jobId);
        log.info("Erase job {}: done; bucket {} was {}", jobId, job.bucket(), job.outcome() == EraseOutcome.DELETED ? "deleted" : "rewritten");
        return false;
    }

    private void checkExtractedFiles(Path newDir, List<Member> keep) throws IOException {
        var expected = keep.stream().map(Member::name).collect(Collectors.toCollection(TreeSet::new));
        try (var files = Files.list(newDir)) {
            var unexpected = files.map(path -> path.getFileName().toString()).filter(name -> !expected.contains(name)).sorted().toList();
            if (!unexpected.isEmpty()) {
                throw new EraseFailedException("Unexpected files after extraction: " + unexpected);
            }
        }
        var executor = Executors.newFixedThreadPool(config.getChecksumThreads());
        try {
            var results = new LinkedHashMap<String, Future<String>>();
            for (var member : keep) {
                results.put(member.name(), executor.submit(() -> checkFile(newDir.resolve(member.name()), member)));
            }
            var problems = new ArrayList<String>();
            for (var entry : results.entrySet()) {
                var problem = entry.getValue().get();
                if (problem != null) {
                    problems.add(problem);
                }
            }
            if (!problems.isEmpty()) {
                throw new EraseFailedException("Extracted files do not match their names or sizes: " + problems);
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while checking the extracted files", e);
        }
        catch (ExecutionException e) {
            throw new IllegalStateException("Could not check the extracted files", e.getCause());
        }
        finally {
            executor.shutdownNow();
        }
    }

    /**
     * @return a description of the problem, or null if the file is correct
     */
    private static String checkFile(Path file, Member member) throws IOException {
        if (!Files.isRegularFile(file)) {
            return member.name() + ": not extracted";
        }
        if (Files.size(file) != member.size()) {
            return "%s: size %d instead of %d".formatted(member.name(), Files.size(file), member.size());
        }
        var sha1 = sha1(file);
        return sha1.equals(member.name()) ? null : "%s: SHA-1 %s".formatted(member.name(), sha1);
    }

    private static String sha1(Path file) throws IOException {
        try (InputStream in = Files.newInputStream(file)) {
            var digest = MessageDigest.getInstance("SHA-1");
            var buffer = new byte[1024 * 1024];
            int read;
            while ((read = in.read(buffer)) != -1) {
                digest.update(buffer, 0, read);
            }
            return HexFormat.of().formatHex(digest.digest());
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static List<Member> keptMembers(List<Member> members, JobState job) {
        return members.stream().filter(member -> !job.erase().contains(member.name()) && !member.name().equals(Padding.FILE_NAME)).toList();
    }

    private static Set<String> difference(Set<String> a, Set<String> b) {
        return a.stream().filter(element -> !b.contains(element)).collect(Collectors.toCollection(TreeSet::new));
    }

    private static void writeMembers(Path file, List<Member> members) throws IOException {
        Files.write(file, members.stream().map(member -> member.size() + "\t" + member.name()).toList(), StandardCharsets.UTF_8);
    }

    private static List<Member> readMembers(Path file) throws IOException {
        try (Stream<String> lines = Files.lines(file, StandardCharsets.UTF_8)) {
            return lines.filter(line -> !line.isBlank()).map(line -> {
                var parts = line.split("\t", 2);
                return new Member(parts[1], Long.parseLong(parts[0]));
            }).toList();
        }
    }

    /**
     * Deletes a local directory, making it writable first, as dmftar makes its archives read-only.
     */
    private static void deleteLocally(Path path) throws IOException {
        if (!Files.exists(path)) {
            return;
        }
        try (var paths = Files.walk(path)) {
            paths.filter(Files::isDirectory).forEach(dir -> {
                try {
                    Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("rwxr-xr-x"));
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
        FileUtils.forceDelete(path.toFile());
    }

    private void releaseClaim() {
        store.inTransaction(() -> {
            quotaManager.release(claimId(), QUOTA_TARGET);
            return null;
        });
    }

    private String claimId() {
        return "erase/" + jobId;
    }

    private Path workDir(JobState job) {
        return config.getWorkDirectory().resolve(job.id().toString());
    }

    private Path downloadDir(JobState job) {
        return workDir(job).resolve("download");
    }

    private Path downloadedArchive(JobState job) {
        return downloadDir(job).resolve(job.bucket() + ".dmftar");
    }

    private Path newDir(JobState job) {
        return workDir(job).resolve("new").resolve(job.bucket());
    }

    private Path newArchive(JobState job) {
        return workDir(job).resolve("new").resolve(job.bucket() + ".dmftar");
    }
}
