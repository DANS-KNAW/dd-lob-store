dd-lob-store
=============

Manages DANS Data Vault Large Object Stores

Purpose
-------
Transfers large files from Dataverse instances to a Data Vault Large Object Store.

Interfaces
----------

This service has the following interfaces:

![](img/overview.png){width="70%"}

#### Command API

* _Protocol type_: HTTP
* _Internal or external_: **internal**
* _Purpose_: to manage the service including starting transfers and erasing files

#### Admin console

* _Protocol type_: HTTP
* _Internal or external_: **internal**
* _Purpose_: application monitoring and management

### Consumed interfaces

#### Dataverse

* _Protocol type_: HTTP
* _Internal or external_: **internal**
* _Purpose_: to get metadata about files to be transferred and to get the file content.

#### DMFTAR

* _Protocol type_: Local command invocation
* _Internal or external_: **internal**
* _Purpose_: to create DMFTAR archives for buckets, and to verify and unpack a bucket that is downloaded to erase files from it.

#### rsync

* _Protocol type_: Local command invocation
* _Internal or external_: **external**
* _Purpose_: to transfer files from the local upload directory to [SURF Data Archive]{:target=_blank}, and to download a bucket from it to
  erase files from it.

#### ssh

* _Protocol type_: Local command invocation
* _Internal or external_: **external**
* _Purpose_: to call `dmftar` on the SURF Data Archive side for verification of the uploaded archive; when erasing files, also to recall a
  bucket from tape, to list it, and to swap and delete versions of it.

[SURF Data Archive]:  {{ surf_data_archive }}

Processing
----------

### Disk quotas

Before explaining the processing pipeline, note that the service manages limited disk space using quotas for the download and upload folders. A disk quota
manager ensures that tasks claim enough space before starting. Tasks use a polling mechanism to check for new work. If a task needs disk space and not enough is
available, it is not scheduled and will retry in the next polling cycle. This applies only to the [Download](#download) and [Package](#package) tasks.

### Request

The service receives requests for transfer via the API. It checks whether the SHA-1 checksum is already present in the targeted LOB-store. If so, the client
is redirected to the location of the file in the LOB store. It also checks whether a transfer request for the same SHA-1 is already present with a status other
than `FAILED`, `REJECTED`  or `DONE`. If so, the transfer request is not created and a 409 Conflict status is returned to the caller.

Otherwise, the transfer request is created as `PENDING` in the database.

### Inspect

The Inspect step retrieves the file metadata from the Dataverse instance, including the size and the SHA1-checksum. The size is stored in the transfer request
record. If the SHA-1 checksum from Dataverse does not match the one from the request, the transfer request is set to `REJECTED`. If the checksum is OK, the
transfer request is set to `INSPECTED`.

### Download

The Download step is responsible for downloading a file. Before the task is scheduled, two disk quotas are claimed in the download folder:

1. One for the size of the file (base)
2. One for the size of the file plus a margin (extra).

The task downloads chunks of a configurable size (1G by default) and concatenates them at the end. The second claim is necessary for the concatenation step. The
task then computes the SHA-1 and verifies it. If it does not match the transfer request is set to `REJECTED`. If the checksum is OK, the transfer request status
is set to `DOWNLOADED`. The second of the aforementioned claims is then released.

### Package

The Package step is responsible for packaging one or more files into an archive file using DMFTAR. It looks for `DOWNLOADED` files from older to newer adding
files until the total size exceeds the minimal package threshold. It then claims two quotas in the upload folder:

1. One for the combined sizes of the selected files (base);
2. One for the combined sizes of the selected files plus a margin (extra).

It then creates a bucket folder in the upload folder and moves the files into it. For each file the base claims on the download folder are now released.

The task now runs the configured packaging command. If that succeeds, the source files are deleted and the extra claim on the upload folder is released. The
status for the transfer requests is now set to `PACKAGED`.

!!! info "Technical note"

    The status in the individual transfer request records stays on `DOWNLOADED`, but the API will return the status of the containing bucket for all its transfer
    requests from this point on.

### Upload

The Upload step uploads the archive file to the SURF Data Archive using `rsync`. The command is retried if an interruption occurs, so providing the `--partial`
option to `rsync` implements upload-resuming. On success, the status is changed to `UPLOADED`.

### Verify

Finally, on finishing the transfer, the archive package is verified by running `dmftar --verify` on the SURF Data Archive side via `ssh`. If the verification
succeeds, the local copy is deleted and the transfer request is set to `DONE`. If it finds a checksum mismatch, the status is set to `FAILED`. If it fails
because of some other error, the status is left unchanged so that the task can be retried.

Erasing files
-------------

Files can be erased from a LOB store, for instance when their content must be removed for legal reasons. Erasing is disabled by default; it is
enabled with the setting `erase.enabled`, which also requires a disk space entry `erase` (see the [configuration](config.md)). The requests are
made with `POST /erasures` of the API, normally with the `erase` command of the CLI, which first shows what will happen and asks for
confirmation.

!!! warning "Erasing cannot be undone"

    The LOB store keeps each content only once per Data Station: a file is identified by its SHA-1 checksum. Erasing a file therefore erases the
    content of every file in the Data Station with the same checksum, also in other datasets. The service does not check this; check it in the
    database of the Data Station before erasing (see below).

The files of a Data Station with a given checksum can be found in its database with:

```sql
SELECT ds.protocol || ':' || ds.authority || '/' || ds.identifier AS dataset,
       COALESCE(dv.versionnumber || '.' || dv.minorversionnumber, 'DRAFT') AS version,
       f.id AS file_id, fm.label
FROM datafile f
JOIN filemetadata fm ON fm.datafile_id = f.id
JOIN datasetversion dv ON dv.id = fm.datasetversion_id
JOIN dvobject ds ON ds.id = dv.dataset_id
WHERE f.checksumtype = 'SHA1' AND f.checksumvalue = '<sha1>'
ORDER BY dataset, dv.versionnumber, dv.minorversionnumber;
```

### Request

A request names the Data Station, the SHA-1 checksums of the files to erase and a reason (stored with the request; it must not contain
personal data). It is carried out completely or not at all. It is refused if a file is not in the LOB store, has a transfer in progress, is
already erased, or is in a bucket that has an unfinished erase job (also if the file itself is being erased). Otherwise the service creates one
erase job per bucket, with status `PENDING`. `POST /erasures/plan` does the same checks without creating jobs, and shows per bucket which files
are erased, which are kept, and whether the bucket is rewritten or deleted.

### Erase job

An erase job repacks its bucket without the erased files under the same name, or deletes the bucket if it holds no other files. It goes through
these steps, each of which can be repeated, so that the job is resumed in its current step after an error or a restart of the service:

1. `RECALLING`: the bucket is recalled from tape and listed. If the database says that the bucket holds only files to erase, only its index files
   are recalled; the listing then shows whether that is true. If so, the job continues with `SWITCHING` and the bucket is deleted at the end.
   Otherwise the whole bucket is recalled. The job checks that the bucket holds the files to erase and all the other files the database expects in
   it.
2. `DOWNLOADING`: after claiming disk space (about twice the size of the bucket), the bucket is downloaded with `rsync`.
3. `VERIFYING_DOWNLOAD`: the downloaded copy is verified with `dmftar --verify`, because the old version of the bucket is deleted at the end. If it
   is invalid, it is downloaded once more; if that copy is invalid too, the bucket is verified on the SURF Data Archive, to tell a damaged bucket
   from a transfer problem, and the job fails.
4. `EXTRACTING`: only the files to keep are extracted. The SHA-1 checksum of each of them is computed and compared with its name: the checksums of
   dmftar only cover its volumes, and a file damaged during extraction would otherwise be stored in the new version with valid checksums.
5. `PACKAGING`: the files are packed into a new version of the bucket with the same name, with a padding file if needed to reach the minimal
   bucket size.
6. `UPLOADING`: the new version is uploaded to the directory `<bucket>.partial` next to the bucket.
7. `VERIFYING`: the new version is verified with `dmftar --verify` on the SURF Data Archive, and its listing is compared with the files to keep.
8. `SWAPPING`: the old version is moved to the directory `<bucket>.old` and the new version from `<bucket>.partial` into its place. For a moment,
   between the two moves, the bucket is not there.
9. `SWITCHING`: the locations of the erased files are deleted and the files are marked as erased, in one transaction. The locations of the kept
   files do not change.
10. `DELETING_OLD`: the old version is deleted (or the bucket itself, if it held only erased files), and so are the local copies; the job is
    `DONE`.

While a job waits for a recall or for disk space, or after an error that may be temporary (for instance a failed connection), it stays in its
step with a message, and is resumed later. A recall that has not completed within `erase.recall.maxRecallWait` (3 days by default) makes the job
fail; a retry requests the recall again. If something is found that is not resolved by trying again (a damaged bucket, a checksum that does not
match, a bucket that does not hold the expected files), the job is set to `FAILED`. This can only happen up to and including `VERIFYING`, so
before anything has changed. A failed job keeps its bucket: no other erase job can be started for the bucket until the failed job is retried with
`POST /erasures/{id}/retry`, after the cause has been fixed, and is done.

### Following the jobs

`GET /erasures` lists the jobs, optionally only those of a Data Station or with one or more statuses, and `GET /erasures/{id}` shows a job with
its files and its message, for instance the time at which it last checked a recall ([dd-lob-store-cli]{:target=_blank} offers these as
`list-erasures` and `get-erasure`). Each time a job carries out a step, the service logs a line `Erase job <id>: <step> (bucket <bucket>)`, and at
the end `Erase job <id>: done; bucket <bucket> was rewritten` (or `deleted`).

To check that the jobs are picked up again after a restart of the service:

1. Before the restart, note the unfinished jobs: all jobs with a status other than `DONE` or `FAILED`.
2. After the restart, each of them logs `Erase job <id>: <step> (bucket <bucket>)` again, in the step it was in, within `erase.pollingInterval`
   (10 seconds by default), or later if it was waiting (for a recall, see `erase.recall.checkInterval`; for disk space; or after an error, see
   `erase.retryDelay`). A job that is waiting for a recall does not request it again, but goes on checking whether the recall has completed.
3. A step that was interrupted by the restart (for instance `EXTRACTING`) may first log `error in step <step>; retrying after <delay>`. That is
   expected: the step is repeated from the start.

If no job logs anything, check that `erase.enabled` is `true` (otherwise the jobs are not run at all) and whether the log reports a moratorium
(`Service-wide moratorium set until ...`), during which all jobs wait. A job that has failed after the restart shows the cause in its message; it
can be retried with `POST /erasures/{id}/retry` after the cause has been fixed.

[dd-lob-store-cli]: {{ dd_lob_store_cli }}

### After erasing

A transfer request for an erased file is refused with item status `410 Gone`, unless the request sets `force`, and `GET /locations` returns
`410 Gone` with the date of the erasure. The erase jobs and their files remain as a record of what was erased, when and why.

Notes:

* The bags in the Data Vault refer to the files in the LOB store in their `fetch.txt`. The service does not change them. Handle the bags in the
  Data Vault first and erase the files from the LOB store after that, so that no bag refers to content that no longer exists without being
  marked as such.
* Only the bucket of the location of a file is rewritten. In rare cases the same content was stored in another bucket as well, without a location;
  it is not erased there.
* Deleting files on the SURF Data Archive frees their space on tape, but does not necessarily overwrite the data on the tapes (and on their second
  copies) right away. Ask SURF what that means for erasure, if the reason for erasing requires it.
