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

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.ToString;

import javax.persistence.CascadeType;
import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.EnumType;
import javax.persistence.Enumerated;
import javax.persistence.Id;
import javax.persistence.OneToMany;
import javax.persistence.Table;
import javax.persistence.UniqueConstraint;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * A job that erases one or more files from one bucket of the LOB store of a Data Station.
 */
@Entity
@Table(name = "erase_job", uniqueConstraints = {
    // At most one unfinished job per bucket; activeBucket is cleared when the job is DONE.
    @UniqueConstraint(columnNames = { "datastation", "active_bucket" })
})
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EraseJob {

    @Id
    @Column(name = "id")
    private UUID id;

    @Column(name = "datastation", nullable = false)
    private String datastation;

    @Column(name = "bucket", nullable = false)
    private String bucket;

    /**
     * The same as bucket while the job is unfinished, null when it is DONE. Guarantees in the database that a bucket has at most one unfinished job.
     */
    @Column(name = "active_bucket")
    private String activeBucket;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    private EraseJobStatus status;

    @Enumerated(EnumType.STRING)
    @Column(name = "outcome")
    private EraseOutcome outcome;

    @Column(name = "reason", nullable = false, length = 4000)
    private String reason;

    @Column(name = "created", nullable = false)
    private OffsetDateTime created;

    @Column(name = "finished")
    private OffsetDateTime finished;

    @Column(name = "message", length = 4000)
    private String message;

    /**
     * True while the job recalls only the index files of the bucket, because the database says that the bucket holds only files to erase.
     */
    @Column(name = "index_only")
    private Boolean indexOnly;

    /**
     * When the recall of the bucket was last requested.
     */
    @Column(name = "recall_requested")
    private OffsetDateTime recallRequested;

    /**
     * How often the downloaded copy of the bucket failed verification.
     */
    @Column(name = "download_attempts")
    private Integer downloadAttempts;

    /**
     * The job is not resumed before this time, e.g. while waiting for a recall, or after an error that may be temporary.
     */
    @Column(name = "not_before")
    private OffsetDateTime notBefore;

    @OneToMany(mappedBy = "job", cascade = CascadeType.ALL, orphanRemoval = true)
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    @Builder.Default
    private List<EraseItem> items = new ArrayList<>();

    public void addItem(EraseItem item) {
        item.setJob(this);
        items.add(item);
    }
}
