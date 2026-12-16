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
package nl.knaw.dans.lobstore.resources;

import io.dropwizard.testing.junit5.DropwizardExtensionsSupport;
import io.dropwizard.testing.junit5.ResourceExtension;
import nl.knaw.dans.lobstore.api.TransferRequestDto;
import nl.knaw.dans.lobstore.api.TransferResponseItemDto;
import nl.knaw.dans.lobstore.api.TransferStatusDto;
import nl.knaw.dans.lobstore.api.TransferStatusInfoDto;
import nl.knaw.dans.lobstore.core.EraseItem;
import nl.knaw.dans.lobstore.core.EraseJob;
import nl.knaw.dans.lobstore.core.Location;
import nl.knaw.dans.lobstore.core.TransferRequest;
import nl.knaw.dans.lobstore.core.TransferRequestStatus;
import nl.knaw.dans.lobstore.db.EraseJobDao;
import nl.knaw.dans.lobstore.db.LocationDao;
import nl.knaw.dans.lobstore.db.TransferRequestDao;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;

import javax.ws.rs.client.Entity;
import javax.ws.rs.core.GenericType;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(DropwizardExtensionsSupport.class)
class TransfersResourceTest {

    private static final TransferRequestDao dao = mock(TransferRequestDao.class);
    private static final LocationDao locationDao = mock(LocationDao.class);
    private static final EraseJobDao eraseJobDao = mock(EraseJobDao.class);
    private static final ResourceExtension EXT = ResourceExtension.builder()
        .addResource(new TransfersResource(dao, locationDao, eraseJobDao))
        .build();

    @BeforeEach
    void setup() {
    }

    @AfterEach
    void tearDown() {
        reset(dao);
        reset(locationDao);
        reset(eraseJobDao);
    }

    @Test
    void add_transfers_should_return_207_with_201_and_id_for_new_request() {
        TransferRequestDto dto = new TransferRequestDto()
            .dataverseFileId(123L)
            .sha1Sum("abc")
            .datastation("station1");

        when(dao.findBySha1Sum("abc")).thenReturn(Collections.emptyList());

        Response response = EXT.target("/transfers")
            .request(MediaType.APPLICATION_JSON)
            .post(Entity.entity(List.of(dto), MediaType.APPLICATION_JSON));

        assertThat(response.getStatus()).isEqualTo(207);
        List<TransferResponseItemDto> result = response.readEntity(new GenericType<List<TransferResponseItemDto>>() {

        });
        assertThat(result).hasSize(1);
        assertThat(result.get(0).getStatus()).isEqualTo(201);
        assertThat(result.get(0).getId()).isNotNull();

        ArgumentCaptor<TransferRequest> captor = ArgumentCaptor.forClass(TransferRequest.class);
        verify(dao).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(TransferRequestStatus.PENDING);
        assertThat(captor.getValue().getSha1Sum()).isEqualTo("abc");
    }

    @Test
    void add_transfers_should_return_207_with_409_if_already_in_progress_for_same_datastation() {
        TransferRequestDto dto = new TransferRequestDto()
            .dataverseFileId(123L)
            .sha1Sum("abc")
            .datastation("station1");

        TransferRequest existing = TransferRequest.builder()
            .status(TransferRequestStatus.PENDING)
            .sha1Sum("abc")
            .datastation("station1")
            .build();

        when(dao.findBySha1Sum("abc")).thenReturn(List.of(existing));

        Response response = EXT.target("/transfers")
            .request(MediaType.APPLICATION_JSON)
            .post(Entity.entity(List.of(dto), MediaType.APPLICATION_JSON));

        assertThat(response.getStatus()).isEqualTo(207);
        List<TransferResponseItemDto> result = response.readEntity(new GenericType<List<TransferResponseItemDto>>() {

        });
        assertThat(result).hasSize(1);
        assertThat(result.get(0).getStatus()).isEqualTo(409);
    }

    @Test
    void add_transfers_should_return_207_with_201_if_already_in_progress_for_different_datastation() {
        TransferRequestDto dto = new TransferRequestDto()
            .dataverseFileId(123L)
            .sha1Sum("abc")
            .datastation("station1");

        TransferRequest existing = TransferRequest.builder()
            .status(TransferRequestStatus.PENDING)
            .sha1Sum("abc")
            .datastation("station2")
            .build();

        when(dao.findBySha1Sum("abc")).thenReturn(List.of(existing));

        Response response = EXT.target("/transfers")
            .request(MediaType.APPLICATION_JSON)
            .post(Entity.entity(List.of(dto), MediaType.APPLICATION_JSON));

        assertThat(response.getStatus()).isEqualTo(207);
        List<TransferResponseItemDto> result = response.readEntity(new GenericType<List<TransferResponseItemDto>>() {

        });
        assertThat(result).hasSize(1);
        assertThat(result.get(0).getStatus()).isEqualTo(201);
    }

    @Test
    void add_transfers_should_return_207_with_303_if_already_done_for_same_datastation() {
        TransferRequestDto dto = new TransferRequestDto()
            .dataverseFileId(123L)
            .sha1Sum("abc")
            .datastation("station1");

        Location existingLocation = Location.builder()
            .datastation("station1")
            .sha1Sum("abc")
            .bucketName("bucket1")
            .build();

        when(dao.findBySha1Sum("abc")).thenReturn(Collections.emptyList());
        when(locationDao.findByDatastationAndSha1Sum("station1", "abc")).thenReturn(Optional.of(existingLocation));

        Response response = EXT.target("/transfers")
            .request(MediaType.APPLICATION_JSON)
            .post(Entity.entity(List.of(dto), MediaType.APPLICATION_JSON));

        assertThat(response.getStatus()).isEqualTo(207);
        List<TransferResponseItemDto> result = response.readEntity(new GenericType<List<TransferResponseItemDto>>() {

        });
        assertThat(result).hasSize(1);
        assertThat(result.get(0).getStatus()).isEqualTo(303);
        assertThat(result.get(0).getLocation()).endsWith("/locations/station1/abc");

        verify(dao, never()).save(any());
    }

    @Test
    void add_transfers_should_return_207_with_201_if_already_done_for_different_datastation() {
        TransferRequestDto dto = new TransferRequestDto()
            .dataverseFileId(123L)
            .sha1Sum("abc")
            .datastation("station1");

        when(dao.findBySha1Sum("abc")).thenReturn(Collections.emptyList());
        // Location for different datastation should NOT trigger 303 for THIS request
        when(locationDao.findByDatastationAndSha1Sum("station1", "abc")).thenReturn(Optional.empty());

        Response response = EXT.target("/transfers")
            .request(MediaType.APPLICATION_JSON)
            .post(Entity.entity(List.of(dto), MediaType.APPLICATION_JSON));

        assertThat(response.getStatus()).isEqualTo(207);
        List<TransferResponseItemDto> result = response.readEntity(new GenericType<List<TransferResponseItemDto>>() {

        });
        assertThat(result).hasSize(1);
        assertThat(result.get(0).getStatus()).isEqualTo(201);
    }

    @Test
    void get_transfers_by_hash_should_return_list_of_transfers() {
        TransferRequest tr1 = TransferRequest.builder()
            .sha1Sum("abc")
            .datastation("station1")
            .status(TransferRequestStatus.PENDING)
            .build();
        TransferRequest tr2 = TransferRequest.builder()
            .sha1Sum("abc")
            .datastation("station2")
            .status(TransferRequestStatus.DOWNLOADED)
            .build();

        when(dao.findBySha1Sum("abc")).thenReturn(List.of(tr1, tr2));

        Response response = EXT.target("/transfers/hash/abc")
            .request(MediaType.APPLICATION_JSON)
            .get();

        assertThat(response.getStatus()).isEqualTo(200);
        List<TransferStatusInfoDto> result = response.readEntity(new GenericType<List<TransferStatusInfoDto>>() {

        });
        assertThat(result).hasSize(2);
    }

    @Test
    void get_transfers_by_hash_with_filtering_should_return_filtered_list() {
        TransferRequest tr1 = TransferRequest.builder()
            .sha1Sum("abc")
            .datastation("station1")
            .status(TransferRequestStatus.PENDING)
            .build();
        TransferRequest tr2 = TransferRequest.builder()
            .sha1Sum("abc")
            .datastation("station2")
            .status(TransferRequestStatus.DOWNLOADED)
            .build();

        when(dao.findBySha1Sum("abc")).thenReturn(List.of(tr1, tr2));

        // Filter by datastation
        Response response = EXT.target("/transfers/hash/abc")
            .queryParam("datastation", "station1")
            .request(MediaType.APPLICATION_JSON)
            .get();

        assertThat(response.getStatus()).isEqualTo(200);
        List<TransferStatusInfoDto> result = response.readEntity(new GenericType<List<TransferStatusInfoDto>>() {

        });
        assertThat(result).hasSize(1);
        assertThat(result.get(0).getStatus()).isEqualTo(TransferStatusDto.PENDING);

        // Filter by status
        response = EXT.target("/transfers/hash/abc")
            .queryParam("status", "DOWNLOADED")
            .request(MediaType.APPLICATION_JSON)
            .get();

        assertThat(response.getStatus()).isEqualTo(200);
        result = response.readEntity(new GenericType<List<TransferStatusInfoDto>>() {

        });
        assertThat(result).hasSize(1);
        assertThat(result.get(0).getStatus()).isEqualTo(TransferStatusDto.DOWNLOADED);
    }

    @Test
    void add_transfers_should_return_410_for_an_erased_file_without_force() {
        var dto = new TransferRequestDto().dataverseFileId(123L).sha1Sum("abc").datastation("station1");
        when(dao.findBySha1Sum("abc")).thenReturn(Collections.emptyList());
        when(locationDao.findByDatastationAndSha1Sum("station1", "abc")).thenReturn(Optional.empty());
        when(eraseJobDao.findLatestErasure("station1", "abc")).thenReturn(Optional.of(erasedItem("station1", "abc")));

        Response response = EXT.target("/transfers")
            .request(MediaType.APPLICATION_JSON)
            .post(Entity.entity(List.of(dto), MediaType.APPLICATION_JSON));

        assertThat(response.getStatus()).isEqualTo(207);
        var result = response.readEntity(new GenericType<List<TransferResponseItemDto>>() {

        });
        assertThat(result.get(0).getStatus()).isEqualTo(410);
        assertThat(result.get(0).getMessage()).contains("erased").contains("force");
        verify(dao, never()).save(any());
    }

    @Test
    void add_transfers_should_return_201_for_an_erased_file_with_force() {
        var dto = new TransferRequestDto().dataverseFileId(123L).sha1Sum("abc").datastation("station1").force(true);
        when(dao.findBySha1Sum("abc")).thenReturn(Collections.emptyList());
        when(locationDao.findByDatastationAndSha1Sum("station1", "abc")).thenReturn(Optional.empty());
        when(eraseJobDao.findLatestErasure("station1", "abc")).thenReturn(Optional.of(erasedItem("station1", "abc")));

        Response response = EXT.target("/transfers")
            .request(MediaType.APPLICATION_JSON)
            .post(Entity.entity(List.of(dto), MediaType.APPLICATION_JSON));

        var result = response.readEntity(new GenericType<List<TransferResponseItemDto>>() {

        });
        assertThat(result.get(0).getStatus()).isEqualTo(201);
        verify(dao).save(any());
    }

    @Test
    void add_transfers_should_return_303_for_a_file_that_was_erased_and_stored_again() {
        var dto = new TransferRequestDto().dataverseFileId(123L).sha1Sum("abc").datastation("station1");
        when(dao.findBySha1Sum("abc")).thenReturn(Collections.emptyList());
        when(locationDao.findByDatastationAndSha1Sum("station1", "abc"))
            .thenReturn(Optional.of(Location.builder().datastation("station1").sha1Sum("abc").bucketName("bucket1").build()));
        when(eraseJobDao.findLatestErasure("station1", "abc")).thenReturn(Optional.of(erasedItem("station1", "abc")));

        Response response = EXT.target("/transfers")
            .request(MediaType.APPLICATION_JSON)
            .post(Entity.entity(List.of(dto), MediaType.APPLICATION_JSON));

        var result = response.readEntity(new GenericType<List<TransferResponseItemDto>>() {

        });
        assertThat(result.get(0).getStatus()).isEqualTo(303);
    }

    private static EraseItem erasedItem(String datastation, String sha1Sum) {
        var job = EraseJob.builder().id(UUID.randomUUID()).build();
        return EraseItem.builder().job(job).datastation(datastation).sha1Sum(sha1Sum).erased(OffsetDateTime.now()).build();
    }
}
