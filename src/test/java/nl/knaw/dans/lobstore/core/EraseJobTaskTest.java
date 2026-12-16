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
import io.dropwizard.util.DataSize;
import io.dropwizard.util.Duration;
import nl.knaw.dans.lobstore.config.DataStationConfig;
import nl.knaw.dans.lobstore.config.EraseConfig;
import nl.knaw.dans.lobstore.config.LobStoreConfig;
import nl.knaw.dans.lobstore.db.ClaimDao;
import nl.knaw.dans.lobstore.db.EraseJobDao;
import nl.knaw.dans.lobstore.db.LocationDao;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(DropwizardExtensionsSupport.class)
class EraseJobTaskTest {
    private static final Path TEST_DIR = Path.of("target/test/EraseJobTaskTest");
    private static final Path REMOTE = TEST_DIR.resolve("remote").toAbsolutePath();
    private static final Path WORK = TEST_DIR.resolve("work").toAbsolutePath();
    private static final Path STAGE = TEST_DIR.resolve("stage").toAbsolutePath();
    private static final String DS = "ds1";
    private static final String BUCKET = "11111111-1111-1111-1111-111111111111";

    // H2 in PostgreSQL mode with the PostgreSQL dialect of production, so that the UUID keys are stored as uuid. With the H2 dialect they are
    // stored in a fixed-length binary column, padded with zeros, and an update of a job by its id would not find the row.
    private final DAOTestExtension db = DAOTestExtension.newBuilder()
        .setUrl("jdbc:h2:mem:EraseJobTaskTest-" + UUID.randomUUID() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH")
        .setProperty("hibernate.dialect", "org.hibernate.dialect.PostgreSQL95Dialect")
        .addEntityClass(Location.class)
        .addEntityClass(EraseJob.class)
        .addEntityClass(EraseItem.class)
        .addEntityClass(Claim.class)
        .build();

    private Path fakeDmftar;
    private EraseConfig config;
    private LocationDao locationDao;
    private EraseJobDao eraseJobDao;
    private ClaimDao claimDao;
    private EraseJobStore store;
    private QuotaManager quotaManager;
    private MoratoriumManager moratoriumManager;

    /**
     * The test data is left for debugging, but dmftar makes its archives read-only; make them writable again, so that <code>mvn clean</code> can
     * delete them.
     */
    @AfterEach
    void makeTestDataWritable() throws IOException {
        if (Files.exists(TEST_DIR)) {
            makeWritable(TEST_DIR);
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        if (Files.exists(TEST_DIR)) {
            makeWritable(TEST_DIR);
            FileUtils.deleteDirectory(TEST_DIR.toFile());
        }
        Files.createDirectories(REMOTE);
        Files.createDirectories(WORK);
        Files.createDirectories(STAGE);
        fakeDmftar = executable("fake-dmftar.sh");
        config = new EraseConfig();
        config.setEnabled(true);
        config.setWorkDirectory(WORK);
        config.setDmftarExecutable(fakeDmftar);
        config.setRemoteDmftarExecutable(fakeDmftar.toString());
        config.setSshExecutable(executable("fake-ssh.sh"));
        config.setRsyncExecutable(Path.of("/usr/bin/rsync"));
        config.setRetryDelay(Duration.minutes(5));
        config.getRecall().setRequestCommand("echo '${pattern}' >> '${path}/recalls.log'");
        config.getRecall().setStatusCommand("find '${path}/${bucketname}.dmftar' -type f | sed 's/$/ (REG)/'");
        locationDao = new LocationDao(db.getSessionFactory());
        eraseJobDao = new EraseJobDao(db.getSessionFactory());
        claimDao = new ClaimDao(db.getSessionFactory());
        store = new EraseJobStore(eraseJobDao, locationDao, new UnitOfWorkRunner() {

            @Override
            public <T> T call(Supplier<T> work) {
                return db.inTransaction(work::get);
            }
        });
        quotaManager = new QuotaManager(claimDao, Map.of(EraseJobTask.QUOTA_TARGET, DataSize.gigabytes(1)));
        moratoriumManager = new MoratoriumManager();
    }

    @Test
    void run_should_rewrite_the_bucket_without_the_erased_file() throws Exception {
        var a = sha1("a");
        var b = sha1("b");
        var c = sha1("c");
        createBucket(BUCKET, "a", "b", "c");
        addLocations(BUCKET, a, b, c);
        var job = createJob(BUCKET, a);

        task(job).run();

        var done = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(done.getStatus()).isEqualTo(EraseJobStatus.DONE);
        assertThat(done.getOutcome()).isEqualTo(EraseOutcome.REWRITTEN);
        assertThat(done.getFinished()).isNotNull();
        assertThat(done.getActiveBucket()).isNull();
        assertThat(done.getItems()).allSatisfy(item -> assertThat(item.getErased()).isNotNull());
        assertThat(remoteMembers(BUCKET)).containsExactlyInAnyOrder(b, c, Padding.FILE_NAME);
        assertThat(REMOTE.resolve(BUCKET + ".old")).doesNotExist();
        assertThat(REMOTE.resolve(BUCKET + ".partial")).doesNotExist();
        assertThat(locationDao.findByDatastationAndSha1Sum(DS, a)).isEmpty();
        assertThat(locationDao.findByBucketName(DS, BUCKET)).extracting(Location::getSha1Sum).containsExactlyInAnyOrder(b, c);
        assertThat(WORK.resolve(job.getId().toString())).doesNotExist();
        assertThat(claimDao.findById("erase/" + job.getId())).isEmpty();
        assertThat(recalls()).containsExactly("*");
    }

    @Test
    void run_should_delete_a_bucket_that_holds_only_erased_files_after_recalling_only_its_index() throws Exception {
        var a = sha1("a");
        createBucket(BUCKET, "a");
        addLocations(BUCKET, a);
        var job = createJob(BUCKET, a);

        task(job).run();

        var done = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(done.getStatus()).isEqualTo(EraseJobStatus.DONE);
        assertThat(done.getOutcome()).isEqualTo(EraseOutcome.DELETED);
        assertThat(REMOTE.resolve(BUCKET + ".dmftar")).doesNotExist();
        assertThat(locationDao.findByDatastationAndSha1Sum(DS, a)).isEmpty();
        assertThat(recalls()).containsExactly("*.idx");
    }

    @Test
    void run_should_recall_the_whole_bucket_if_it_also_holds_files_without_a_location() throws Exception {
        var a = sha1("a");
        var b = sha1("b");
        createBucket(BUCKET, "a", "b");
        addLocations(BUCKET, a);
        var job = createJob(BUCKET, a);

        task(job).run();

        var done = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(done.getStatus()).isEqualTo(EraseJobStatus.DONE);
        assertThat(done.getOutcome()).isEqualTo(EraseOutcome.REWRITTEN);
        assertThat(remoteMembers(BUCKET)).containsExactlyInAnyOrder(b, Padding.FILE_NAME);
        assertThat(recalls()).containsExactly("*.idx", "*");
    }

    @Test
    void run_should_fail_if_a_file_to_erase_is_not_in_the_bucket() throws Exception {
        var a = sha1("a");
        var missing = sha1("missing");
        createBucket(BUCKET, "a");
        addLocations(BUCKET, a, missing);
        var job = createJob(BUCKET, missing);

        task(job).run();

        var failed = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(failed.getStatus()).isEqualTo(EraseJobStatus.FAILED);
        assertThat(failed.getMessage()).contains("does not hold these files to erase").contains(missing);
        assertThat(failed.getActiveBucket()).isEqualTo(BUCKET);
        assertThat(remoteMembers(BUCKET)).containsExactly(a);
        assertThat(locationDao.findByBucketName(DS, BUCKET)).hasSize(2);
    }

    @Test
    void run_should_fail_without_changes_if_the_bucket_is_damaged() throws Exception {
        var a = sha1("a");
        var b = sha1("b");
        createBucket(BUCKET, "a", "b");
        addLocations(BUCKET, a, b);
        var volume = REMOTE.resolve(BUCKET + ".dmftar/0000/" + BUCKET + ".dmftar.tar");
        makeWritable(REMOTE);
        Files.setPosixFilePermissions(volume, PosixFilePermissions.fromString("rw-r--r--"));
        Files.writeString(volume, "damage", StandardOpenOption.APPEND);
        var job = createJob(BUCKET, a);

        task(job).run();

        var failed = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(failed.getStatus()).isEqualTo(EraseJobStatus.FAILED);
        assertThat(failed.getMessage()).contains("damaged");
        assertThat(failed.getDownloadAttempts()).isEqualTo(1);
        assertThat(remoteMembers(BUCKET)).containsExactlyInAnyOrder(a, b);
        assertThat(locationDao.findByBucketName(DS, BUCKET)).hasSize(2);
    }

    @Test
    void run_should_download_again_if_the_downloaded_copy_is_invalid() throws Exception {
        var a = sha1("a");
        var b = sha1("b");
        createBucket(BUCKET, "a", "b");
        addLocations(BUCKET, a, b);
        config.setDmftarExecutable(failingOnce("--verify", "checksum failure"));
        var job = createJob(BUCKET, a);

        task(job).run();

        var done = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(done.getStatus()).isEqualTo(EraseJobStatus.DONE);
        assertThat(done.getDownloadAttempts()).isEqualTo(1);
        assertThat(remoteMembers(BUCKET)).containsExactlyInAnyOrder(b, Padding.FILE_NAME);
    }

    @Test
    void run_should_resume_a_step_after_an_error_that_may_be_temporary() throws Exception {
        var a = sha1("a");
        var b = sha1("b");
        createBucket(BUCKET, "a", "b");
        addLocations(BUCKET, a, b);
        config.setDmftarExecutable(failingOnce("-cf", "No space left on device"));
        var job = createJob(BUCKET, a);

        task(job).run();

        var postponed = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(postponed.getStatus()).isEqualTo(EraseJobStatus.PACKAGING);
        assertThat(postponed.getMessage()).startsWith("Error in step PACKAGING").contains("No space left on device");

        db.inTransaction(() -> postponed.setNotBefore(null));
        task(job).run();

        assertThat(eraseJobDao.findById(job.getId()).orElseThrow().getStatus()).isEqualTo(EraseJobStatus.DONE);
        assertThat(remoteMembers(BUCKET)).containsExactlyInAnyOrder(b, Padding.FILE_NAME);
    }

    @Test
    void run_should_fail_if_an_extracted_file_does_not_match_its_name() throws Exception {
        var a = sha1("a");
        var wrong = sha1("b");
        Files.writeString(STAGE.resolve(a), "a");
        Files.writeString(STAGE.resolve(wrong), "not b");
        packBucket(BUCKET);
        addLocations(BUCKET, a, wrong);
        var job = createJob(BUCKET, a);

        task(job).run();

        var failed = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(failed.getStatus()).isEqualTo(EraseJobStatus.FAILED);
        assertThat(failed.getMessage()).contains("do not match").contains(wrong);
        assertThat(remoteMembers(BUCKET)).containsExactlyInAnyOrder(a, wrong);
    }

    @Test
    void run_should_wait_while_the_bucket_is_not_recalled() throws Exception {
        var a = sha1("a");
        createBucket(BUCKET, "a", "b");
        addLocations(BUCKET, a, sha1("b"));
        config.getRecall().setStatusCommand("find '${path}/${bucketname}.dmftar' -type f | sed 's/$/ (OFL)/'");
        var job = createJob(BUCKET, a);

        task(job).run();

        var waiting = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(waiting.getStatus()).isEqualTo(EraseJobStatus.RECALLING);
        assertThat(waiting.getRecallRequested()).isNotNull();
        assertThat(waiting.getNotBefore()).isAfter(OffsetDateTime.now());
        assertThat(waiting.getMessage()).contains("Waiting for the recall");

        // The next run does not request the recall again
        db.inTransaction(() -> waiting.setNotBefore(null));
        task(job).run();
        assertThat(recalls()).containsExactly("*");
    }

    @Test
    void run_should_fail_if_the_recall_does_not_complete_in_time_and_request_it_again_after_a_retry() throws Exception {
        var a = sha1("a");
        createBucket(BUCKET, "a", "b");
        addLocations(BUCKET, a, sha1("b"));
        config.getRecall().setStatusCommand("find '${path}/${bucketname}.dmftar' -type f | sed 's/$/ (OFL)/'");
        config.getRecall().setMaxRecallWait(Duration.hours(1));
        var job = createJob(BUCKET, a);
        task(job).run();
        db.inTransaction(() -> {
            job.setRecallRequested(OffsetDateTime.now().minusHours(2));
            job.setNotBefore(null);
        });

        task(job).run();

        var failed = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(failed.getStatus()).isEqualTo(EraseJobStatus.FAILED);
        assertThat(failed.getMessage()).contains("did not complete within 1 hour");

        // A retry starts from PENDING and requests the recall again
        db.inTransaction(() -> job.setStatus(EraseJobStatus.PENDING));
        task(job).run();
        assertThat(recalls()).containsExactly("*", "*");
    }

    @Test
    void run_should_resume_the_swap_after_the_first_move() throws Exception {
        var a = sha1("a");
        var b = sha1("b");
        createBucket(BUCKET, "a", "b");
        addLocations(BUCKET, a, b);
        // State after the first move of the swap: the old version in .old, the new version still in .partial
        Files.createDirectories(REMOTE.resolve(BUCKET + ".old"));
        Files.move(REMOTE.resolve(BUCKET + ".dmftar"), REMOTE.resolve(BUCKET + ".old/" + BUCKET + ".dmftar"));
        FileUtils.cleanDirectory(STAGE.toFile());
        Files.writeString(STAGE.resolve(b), "b");
        Files.createDirectories(REMOTE.resolve(BUCKET + ".partial"));
        runDmftar(List.of("-cf", REMOTE.resolve(BUCKET + ".partial/" + BUCKET + ".dmftar").toString(), "."), STAGE);
        var job = createJob(BUCKET, a);
        db.inTransaction(() -> {
            job.setStatus(EraseJobStatus.SWAPPING);
            job.setOutcome(EraseOutcome.REWRITTEN);
        });

        task(job).run();

        assertThat(eraseJobDao.findById(job.getId()).orElseThrow().getStatus()).isEqualTo(EraseJobStatus.DONE);
        assertThat(remoteMembers(BUCKET)).containsExactly(b);
        assertThat(REMOTE.resolve(BUCKET + ".old")).doesNotExist();
        assertThat(REMOTE.resolve(BUCKET + ".partial")).doesNotExist();
        assertThat(locationDao.findByBucketName(DS, BUCKET)).extracting(Location::getSha1Sum).containsExactly(b);
    }

    @Test
    void run_should_leave_the_job_in_its_step_after_an_error_that_may_be_temporary() throws Exception {
        var a = sha1("a");
        createBucket(BUCKET, "a");
        addLocations(BUCKET, a);
        config.setSshExecutable(TEST_DIR.resolve("no-such-ssh").toAbsolutePath());
        var job = createJob(BUCKET, a);

        task(job).run();

        var postponed = eraseJobDao.findById(job.getId()).orElseThrow();
        assertThat(postponed.getStatus()).isEqualTo(EraseJobStatus.PENDING);
        assertThat(postponed.getMessage()).startsWith("Error in step PENDING");
        assertThat(postponed.getNotBefore()).isAfter(OffsetDateTime.now());
    }

    @Test
    void run_should_not_run_a_failed_job() throws Exception {
        var a = sha1("a");
        createBucket(BUCKET, "a");
        addLocations(BUCKET, a);
        var job = createJob(BUCKET, a);
        db.inTransaction(() -> job.setStatus(EraseJobStatus.FAILED));

        task(job).run();

        assertThat(eraseJobDao.findById(job.getId()).orElseThrow().getStatus()).isEqualTo(EraseJobStatus.FAILED);
        assertThat(REMOTE.resolve("recalls.log")).doesNotExist();
    }

    private EraseJobTask task(EraseJob job) {
        var lobStore = new LobStoreConfig();
        lobStore.setUser("user");
        lobStore.setHost("host");
        lobStore.setPath(REMOTE);
        var datastation = new DataStationConfig();
        datastation.setLobstore(lobStore);
        var commandRunner = new CommandRunner();
        return new EraseJobTask(job.getId(), store, config, Map.of(DS, datastation),
            new LocalDmfTar(config.getDmftarExecutable(), config.getInvalidOn(), commandRunner),
            moratoriumManager, commandRunner, quotaManager, DataSize.kilobytes(1));
    }

    private EraseJob createJob(String bucket, String... sha1Sums) {
        var job = EraseJob.builder()
            .id(UUID.randomUUID())
            .datastation(DS)
            .bucket(bucket)
            .activeBucket(bucket)
            .status(EraseJobStatus.PENDING)
            .reason("test")
            .created(OffsetDateTime.now())
            .build();
        for (var sha1Sum : sha1Sums) {
            job.addItem(EraseItem.builder().datastation(DS).sha1Sum(sha1Sum).build());
        }
        return db.inTransaction(() -> eraseJobDao.save(job));
    }

    private void addLocations(String bucket, String... sha1Sums) {
        db.inTransaction(() -> {
            for (var sha1Sum : sha1Sums) {
                locationDao.save(Location.builder().datastation(DS).sha1Sum(sha1Sum).bucketName(bucket).build());
            }
        });
    }

    /**
     * Creates a bucket on the fake DMF host with a file for each content, named after its SHA-1.
     */
    private void createBucket(String bucket, String... contents) throws Exception {
        for (var content : contents) {
            Files.writeString(STAGE.resolve(sha1(content)), content);
        }
        packBucket(bucket);
    }

    private void packBucket(String bucket) throws Exception {
        runDmftar(List.of("-cf", REMOTE.resolve(bucket + ".dmftar").toString(), "."), STAGE);
    }

    private List<String> remoteMembers(String bucket) throws Exception {
        var output = runDmftar(List.of("-t", "-f", REMOTE.resolve(bucket + ".dmftar").toString()), null);
        return DmfTarListing.parseFiles(output).stream().map(DmfTarListing.Member::name).toList();
    }

    private String runDmftar(List<String> args, Path workingDirectory) {
        var command = new ArrayList<String>();
        command.add(fakeDmftar.toString());
        command.addAll(args);
        return new CommandRunner().runChecked(command, workingDirectory, "fake dmftar").output();
    }

    private List<String> recalls() throws IOException {
        return Files.readAllLines(REMOTE.resolve("recalls.log"));
    }

    /**
     * Creates a local dmftar that fails the first time it is called with the given first argument, printing the given output.
     */
    private Path failingOnce(String firstArg, String output) throws IOException {
        var script = TEST_DIR.resolve("dmftar-failing-once.sh").toAbsolutePath();
        var flag = TEST_DIR.resolve("failed-once").toAbsolutePath();
        Files.writeString(script, """
            #!/usr/bin/env bash
            if [ "$1" == '%s' ] && [ ! -e '%s' ]; then
              touch '%s'
              echo '%s' >&2
              exit 1
            fi
            exec '%s' "$@"
            """.formatted(firstArg, flag, flag, output, fakeDmftar));
        Files.setPosixFilePermissions(script, PosixFilePermissions.fromString("rwxr-xr-x"));
        return script;
    }

    private static String sha1(String content) {
        return DigestUtils.sha1Hex(content.getBytes(StandardCharsets.UTF_8));
    }

    private static Path executable(String name) throws Exception {
        var path = Path.of(EraseJobTaskTest.class.getResource("/erase/" + name).toURI());
        Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rwxr-xr-x"));
        return path;
    }

    private static void makeWritable(Path dir) throws IOException {
        try (var paths = Files.walk(dir)) {
            for (var path : paths.toList()) {
                Files.setPosixFilePermissions(path, PosixFilePermissions.fromString(Files.isDirectory(path) ? "rwxr-xr-x" : "rw-r--r--"));
            }
        }
    }
}
