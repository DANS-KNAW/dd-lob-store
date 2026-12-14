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

import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.GeneratedValue;
import javax.persistence.GenerationType;
import javax.persistence.Id;
import javax.persistence.JoinColumn;
import javax.persistence.ManyToOne;
import javax.persistence.Table;
import java.time.OffsetDateTime;

/**
 * A file to be erased, or erased, by an erase job. Kept after the job is done, as the record of the erasure.
 */
@Entity
@Table(name = "erase_item")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EraseItem {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private Long id;

    @ManyToOne(optional = false)
    @JoinColumn(name = "erase_job_id", nullable = false)
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private EraseJob job;

    @Column(name = "datastation", nullable = false)
    private String datastation;

    @Column(name = "sha1_sum", nullable = false)
    private String sha1Sum;

    /**
     * When the location of the file was removed; null while the job is unfinished.
     */
    @Column(name = "erased")
    private OffsetDateTime erased;
}
