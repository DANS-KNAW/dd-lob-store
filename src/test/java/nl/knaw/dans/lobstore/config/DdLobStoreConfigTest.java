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
package nl.knaw.dans.lobstore.config;

import com.fasterxml.jackson.databind.DeserializationFeature;
import io.dropwizard.configuration.ConfigurationFactory;
import io.dropwizard.configuration.ConfigurationValidationException;
import io.dropwizard.configuration.YamlConfigurationFactory;
import io.dropwizard.jackson.Jackson;
import org.junit.jupiter.api.Test;

import javax.validation.Validation;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class DdLobStoreConfigTest {

    private DdLobStoreConfig parseConfigurationFile(String configFile) throws Exception {
        try (var validatorFactory = Validation.buildDefaultValidatorFactory()) {
            ConfigurationFactory<DdLobStoreConfig> factory =
                new YamlConfigurationFactory<>(DdLobStoreConfig.class,
                    validatorFactory.getValidator(),
                    Jackson.newObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true), "dw");

            return factory.build(Path.of(configFile).toFile());
        }
    }

    @Test
    public void default_configuration_can_be_parsed() throws Exception {
        var defaultConfigFile = Path.of("src/main/assembly/dist/cfg/config.yml").toFile();
        DdLobStoreConfig configuration = parseConfigurationFile(defaultConfigFile.getAbsolutePath());
        assertNotNull(configuration);
        assertFalse(configuration.getErase().isEnabled());
    }

    @Test
    public void debug_etc_configuration_can_be_parsed() throws Exception {
        var devConfigFile = Path.of("src/test/resources/debug-etc/config.yml").toFile();
        DdLobStoreConfig configuration = parseConfigurationFile(devConfigFile.getAbsolutePath());
        assertNotNull(configuration);
    }

    @Test
    public void erase_enabled_without_disk_space_for_erase_should_be_refused() throws Exception {
        var dir = Path.of("target/test/DdLobStoreConfigTest");
        Files.createDirectories(dir);
        var configFile = dir.resolve("config.yml");
        var debugConfig = Files.readString(Path.of("src/test/resources/debug-etc/config.yml"));
        Files.writeString(configFile, debugConfig.replace("  erase: 1000GB\n", ""));

        assertThatThrownBy(() -> parseConfigurationFile(configFile.toString()))
            .isInstanceOf(ConfigurationValidationException.class)
            .hasMessageContaining("diskSpace must have an entry 'erase' when erasing is enabled");
    }
}
