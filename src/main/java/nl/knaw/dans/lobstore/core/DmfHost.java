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

import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.lobstore.config.EraseConfig;
import nl.knaw.dans.lobstore.config.LobStoreConfig;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The actions of an erase job on the DMF host of a LOB store, over ssh and rsync.
 */
@Slf4j
public class DmfHost {
    private static final List<String> SSH_OPTIONS = List.of("-o", "BatchMode=yes", "-o", "ConnectTimeout=10");
    private static final String SWAP_SCRIPT = loadScript("swap.sh");
    private static final String DELETE_SCRIPT = loadScript("delete.sh");

    private final EraseConfig config;
    private final LobStoreConfig lobStore;
    private final MoratoriumManager moratoriumManager;
    private final CommandRunner commandRunner;
    private final List<Pattern> notRecalledOn;

    public DmfHost(EraseConfig config, LobStoreConfig lobStore, MoratoriumManager moratoriumManager, CommandRunner commandRunner) {
        this.config = config;
        this.lobStore = lobStore;
        this.moratoriumManager = moratoriumManager;
        this.commandRunner = commandRunner;
        this.notRecalledOn = config.getRecall().getNotRecalledOn().stream().map(Pattern::compile).toList();
    }

    /**
     * @return the path of the bucket on the DMF host
     */
    public String archivePath(String bucket) {
        return "%s/%s.dmftar".formatted(lobStore.getPath(), bucket);
    }

    /**
     * @return the path of the new version of the bucket, while it is uploaded and verified
     */
    public String partialArchivePath(String bucket) {
        return "%s/%s.partial/%s.dmftar".formatted(lobStore.getPath(), bucket, bucket);
    }

    public void requestRecall(String bucket, String pattern) {
        runRemote(substitute(config.getRecall().getRequestCommand(), bucket, Map.of("pattern", pattern)),
            "Requesting the recall of bucket " + bucket);
    }

    /**
     * Checks whether the files of the bucket are on disk.
     *
     * @param bucket    the bucket
     * @param indexOnly only check the index files
     * @return true if they are on disk
     */
    public boolean isRecalled(String bucket, boolean indexOnly) {
        var output = runRemote(substitute(config.getRecall().getStatusCommand(), bucket, Map.of()),
            "Checking the recall of bucket " + bucket).output();
        var relevant = indexOnly ?
            Arrays.stream(output.split("\\R")).filter(line -> line.contains(".idx")).collect(Collectors.joining("\n")) :
            output;
        return notRecalledOn.stream().noneMatch(pattern -> pattern.matcher(relevant).find());
    }

    /**
     * @return the output of <code>dmftar -t</code> for the dmftar on the DMF host
     */
    public String list(String archivePath) {
        return runRemote("%s -t -f '%s'".formatted(config.getRemoteDmftarExecutable(), archivePath), "Listing " + archivePath).output();
    }

    /**
     * Verifies a dmftar on the DMF host.
     *
     * @return true if it is valid, false if dmftar reports it as invalid
     * @throws IllegalStateException if the verification fails for another reason
     */
    public boolean verify(String archivePath) {
        var result = ssh("%s --verify -f '%s'".formatted(config.getRemoteDmftarExecutable(), archivePath));
        if (result.succeeded()) {
            return true;
        }
        if (result.output().contains(config.getInvalidOn())) {
            log.warn("Verification of {} on the DMF host failed: {}", archivePath, result.outputTail());
            return false;
        }
        throw failure("Verifying " + archivePath, result);
    }

    /**
     * Downloads the bucket into the directory, resuming an earlier download.
     */
    public void download(String bucket, Path directory) {
        rsync("%s@%s:%s".formatted(lobStore.getUser(), lobStore.getHost(), archivePath(bucket)), directory.toAbsolutePath() + "/",
            "Downloading bucket " + bucket);
    }

    /**
     * Uploads the new version of the bucket to <code>&lt;bucket&gt;.partial/</code> next to the bucket, resuming an earlier upload.
     */
    public void upload(Path archive, String bucket) {
        rsync(archive.toAbsolutePath().toString(),
            "%s@%s:%s/%s.partial/".formatted(lobStore.getUser(), lobStore.getHost(), lobStore.getPath(), bucket),
            "Uploading the new version of bucket " + bucket);
    }

    /**
     * Moves the old version of the bucket to <code>&lt;bucket&gt;.old/</code> and the new version from <code>&lt;bucket&gt;.partial/</code> into its
     * place. Can be resumed after each of the two moves: the state of the directories shows what is left to do.
     */
    public void swap(String bucket) {
        runRemoteScript(SWAP_SCRIPT, List.of(lobStore.getPath().toString(), bucket), "Swapping the old and the new version of bucket " + bucket);
    }

    /**
     * Deletes files or directories (names directly in the directory of the LOB store) on the DMF host, if they exist, making them writable first.
     */
    public void delete(List<String> names) {
        var args = new ArrayList<String>();
        args.add(lobStore.getPath().toString());
        args.addAll(names);
        runRemoteScript(DELETE_SCRIPT, args, "Deleting " + names + " on the DMF host");
    }

    private String substitute(String template, String bucket, Map<String, String> extra) {
        var result = template.replace("${path}", lobStore.getPath().toString()).replace("${bucketname}", bucket);
        for (var entry : extra.entrySet()) {
            result = result.replace("${" + entry.getKey() + "}", entry.getValue());
        }
        return result;
    }

    private CommandRunner.Result runRemote(String script, String description) {
        var result = ssh(script);
        if (!result.succeeded()) {
            throw failure(description, result);
        }
        return result;
    }

    /**
     * Runs a script from the resources on the DMF host. The script is sent on the standard input of <code>sh -s</code>, and the arguments are passed
     * as its positional parameters, so that they are never part of the script itself.
     */
    private void runRemoteScript(String script, List<String> args, String description) {
        var remoteCommand = "sh -s --" + args.stream().map(arg -> " " + shellQuote(arg)).collect(Collectors.joining());
        var result = checkMoratorium(commandRunner.run(sshCommand(remoteCommand), null, script));
        if (!result.succeeded()) {
            throw failure(description, result);
        }
    }

    private CommandRunner.Result ssh(String script) {
        return checkMoratorium(commandRunner.run(sshCommand(script), null));
    }

    private List<String> sshCommand(String remoteCommand) {
        var command = new ArrayList<String>();
        command.add(config.getSshExecutable().toString());
        command.addAll(SSH_OPTIONS);
        command.add(lobStore.getUser() + "@" + lobStore.getHost());
        command.add(remoteCommand);
        return command;
    }

    /**
     * Quotes a value for the shell on the DMF host. Needed because ssh passes the remote command as one string, which that shell parses again.
     */
    static String shellQuote(String value) {
        return "'" + value.replace("'", "'\\''") + "'";
    }

    /**
     * Loads a script from the resources as it is. The comments are deliberately not stripped: they cost only a few hundred bytes over ssh, the line
     * numbers in error messages of the shell then match the file, and what runs on the DMF host is exactly what is in the repository.
     */
    private static String loadScript(String name) {
        try (var in = DmfHost.class.getResourceAsStream("dmf/" + name)) {
            if (in == null) {
                throw new IllegalStateException("Script not found in the resources: dmf/" + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Could not read script dmf/" + name, e);
        }
    }

    private void rsync(String source, String target, String description) {
        var remoteShell = config.getSshExecutable() + " " + String.join(" ", SSH_OPTIONS);
        var result = checkMoratorium(
            commandRunner.run(List.of(config.getRsyncExecutable().toString(), "-a", "--partial", "--append-verify", "-e", remoteShell,
                source, target), null));
        if (!result.succeeded()) {
            throw failure(description, result);
        }
    }

    private CommandRunner.Result checkMoratorium(CommandRunner.Result result) {
        var trigger = config.getMoratorium().getTriggerOn();
        if (!result.succeeded() && trigger != null && result.output().contains(trigger)) {
            moratoriumManager.setMoratorium(config.getMoratorium().getDuration().toJavaDuration());
        }
        return result;
    }

    private static IllegalStateException failure(String description, CommandRunner.Result result) {
        return new IllegalStateException("%s failed with exit code %d: %s".formatted(description, result.exitCode(), result.outputTail()));
    }
}
