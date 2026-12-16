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

import nl.knaw.dans.lobstore.core.DmfTarListing.Member;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DmfTarListingTest {

    @Test
    void parseFiles_should_return_only_the_regular_files_and_skip_other_lines() {
        // As dmftar 2.4.2 on the SURF Data Archive prints it
        var output = """
            [2026-12-14 13:22:09] Called by: 0 NULL, command: dmftar, PID: 28513, user: user, host: host, directory: /home/user
            [2026-12-14 13:22:09] Processing 1 files with daget
            volume #1
            drwxr-s--- dd-lob-store/dd-lob-store 0 2026-11-25 16:06 ./
            -rw-r----- dd-lob-store/dd-lob-store 1234 2026-11-25 16:06 ./9591818c07e900db7e1e0bc4b884c945e6a61b24
            -rw-r----- dd-lob-store/dd-lob-store  56 2026-11-25 16:06:12 ./.padding.bin
            """;

        assertThat(DmfTarListing.parseFiles(output)).containsExactly(
            new Member("9591818c07e900db7e1e0bc4b884c945e6a61b24", 1234),
            new Member(".padding.bin", 56));
    }
}
