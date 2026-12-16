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
import org.apache.commons.exec.CommandLine;
import org.apache.commons.exec.DefaultExecutor;
import org.apache.commons.exec.PumpStreamHandler;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

/**
 * Runs an external command and collects its output. No shell is involved: the arguments are passed as they are.
 */
@Slf4j
public class CommandRunner {
    private static final int MAX_MESSAGE_OUTPUT = 2000;

    public record Result(int exitCode, String output) {
        public boolean succeeded() {
            return exitCode == 0;
        }

        /**
         * @return the end of the output, short enough for an error message
         */
        public String outputTail() {
            var trimmed = output.strip();
            return trimmed.length() <= MAX_MESSAGE_OUTPUT ? trimmed : "..." + trimmed.substring(trimmed.length() - MAX_MESSAGE_OUTPUT);
        }
    }

    /**
     * Runs the command and waits for it to end.
     *
     * @param command          the executable followed by its arguments
     * @param workingDirectory the working directory, or null for the working directory of the service
     * @return the exit code and the combined standard output and standard error of the command
     */
    public Result run(List<String> command, Path workingDirectory) {
        return run(command, workingDirectory, null);
    }

    /**
     * Runs the command with the given text on its standard input and waits for it to end.
     *
     * @param command          the executable followed by its arguments
     * @param workingDirectory the working directory, or null for the working directory of the service
     * @param input            the text for the standard input of the command, or null for none
     * @return the exit code and the combined standard output and standard error of the command
     */
    public Result run(List<String> command, Path workingDirectory, String input) {
        var commandLine = new CommandLine(command.get(0));
        command.stream().skip(1).forEach(arg -> commandLine.addArgument(arg, false));
        log.debug("Executing command: {}", commandLine);
        var output = new ByteArrayOutputStream();
        var builder = DefaultExecutor.builder();
        if (workingDirectory != null) {
            builder.setWorkingDirectory(workingDirectory.toFile());
        }
        var executor = builder.get();
        executor.setStreamHandler(input == null ?
            new PumpStreamHandler(output) :
            new PumpStreamHandler(output, output, new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8))));
        executor.setExitValues(null);
        try {
            var exitCode = executor.execute(commandLine);
            return new Result(exitCode, output.toString(StandardCharsets.UTF_8));
        }
        catch (IOException e) {
            throw new UncheckedIOException("Could not run command " + commandLine, e);
        }
    }

    /**
     * Runs the command and fails if it does not exit with 0.
     *
     * @param description a description of the action, for the error message
     * @return the result of the command
     * @throws IllegalStateException if the command fails
     */
    public Result runChecked(List<String> command, Path workingDirectory, String description) {
        var result = run(command, workingDirectory);
        if (!result.succeeded()) {
            throw new IllegalStateException("%s failed with exit code %d: %s".formatted(description, result.exitCode(), result.outputTail()));
        }
        return result;
    }
}
