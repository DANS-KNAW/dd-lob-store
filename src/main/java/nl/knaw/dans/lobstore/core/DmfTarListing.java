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

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Parses the listing of a dmftar (<code>dmftar -t</code>), which has the format of <code>tar -tv</code>, e.g.
 * <code>-rw-r--r-- user/group 1234 2026-12-14 10:00 ./0123abcd...</code>. Other lines, such as the log lines of dmftar and the
 * <code>volume #1</code> lines, are ignored.
 */
public class DmfTarListing {
    private static final Pattern MEMBER_LINE = Pattern.compile(
        "^([-dlhcbps])\\S{9}\\S*\\s+\\S+\\s+(\\d+)\\s+\\d{4}-\\d{2}-\\d{2}\\s+\\d{2}:\\d{2}(?::\\d{2})?\\s+(.+)$");

    public record Member(String name, long size) {
    }

    private DmfTarListing() {
    }

    /**
     * Returns the regular files in the listing, with the leading <code>./</code> removed from their names. Directories and other types of members are
     * left out.
     *
     * @param output the output of <code>dmftar -t</code>
     * @return the regular files
     */
    public static List<Member> parseFiles(String output) {
        var members = new ArrayList<Member>();
        for (var line : output.split("\\R")) {
            var matcher = MEMBER_LINE.matcher(line.strip());
            if (matcher.matches() && matcher.group(1).equals("-")) {
                var name = matcher.group(3);
                members.add(new Member(name.startsWith("./") ? name.substring(2) : name, Long.parseLong(matcher.group(2))));
            }
        }
        return members;
    }
}
