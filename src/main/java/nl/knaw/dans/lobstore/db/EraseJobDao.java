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
package nl.knaw.dans.lobstore.db;

import io.dropwizard.hibernate.AbstractDAO;
import nl.knaw.dans.lobstore.core.EraseItem;
import nl.knaw.dans.lobstore.core.EraseJob;
import nl.knaw.dans.lobstore.core.EraseJobStatus;
import org.hibernate.SessionFactory;

import javax.persistence.criteria.Predicate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public class EraseJobDao extends AbstractDAO<EraseJob> {

    public EraseJobDao(SessionFactory sessionFactory) {
        super(sessionFactory);
    }

    public EraseJob save(EraseJob job) {
        return persist(job);
    }

    public Optional<EraseJob> findById(UUID id) {
        return Optional.ofNullable(get(id));
    }

    /**
     * Returns the unfinished job (any status other than DONE, so also FAILED) of the given bucket, if any.
     */
    public Optional<EraseJob> findUnfinishedByBucket(String datastation, String bucket) {
        var cb = currentSession().getCriteriaBuilder();
        var cq = cb.createQuery(EraseJob.class);
        var root = cq.from(EraseJob.class);
        cq.where(
            cb.equal(root.get("datastation"), datastation),
            cb.equal(root.get("activeBucket"), bucket)
        );
        return currentSession().createQuery(cq).setMaxResults(1).uniqueResultOptional();
    }

    /**
     * Returns the jobs that are not DONE or FAILED, oldest first.
     */
    public List<EraseJob> findRunnable() {
        var cb = currentSession().getCriteriaBuilder();
        var cq = cb.createQuery(EraseJob.class);
        var root = cq.from(EraseJob.class);
        cq.where(cb.not(root.get("status").in(EraseJobStatus.DONE, EraseJobStatus.FAILED)));
        cq.orderBy(cb.asc(root.get("created")));
        return currentSession().createQuery(cq).getResultList();
    }

    /**
     * Returns the jobs, newest first, optionally only those of a Data Station and/or with one of the given statuses (all statuses if the list is
     * empty).
     */
    public List<EraseJob> find(String datastation, Collection<EraseJobStatus> statuses) {
        var cb = currentSession().getCriteriaBuilder();
        var cq = cb.createQuery(EraseJob.class);
        var root = cq.from(EraseJob.class);
        List<Predicate> predicates = new ArrayList<>();
        if (datastation != null) {
            predicates.add(cb.equal(root.get("datastation"), datastation));
        }
        if (!statuses.isEmpty()) {
            predicates.add(root.get("status").in(statuses));
        }
        cq.where(predicates.toArray(new Predicate[0]));
        cq.orderBy(cb.desc(root.get("created")));
        return currentSession().createQuery(cq).getResultList();
    }

    /**
     * Returns the items of all jobs for the given file, also those of finished jobs.
     */
    public List<EraseItem> findItems(String datastation, String sha1Sum) {
        var cb = currentSession().getCriteriaBuilder();
        var cq = cb.createQuery(EraseItem.class);
        var root = cq.from(EraseItem.class);
        cq.where(
            cb.equal(root.get("datastation"), datastation),
            cb.equal(root.get("sha1Sum"), sha1Sum)
        );
        return currentSession().createQuery(cq).getResultList();
    }

    /**
     * Returns the most recent erasure of the given file, if it was erased.
     */
    public Optional<EraseItem> findLatestErasure(String datastation, String sha1Sum) {
        var cb = currentSession().getCriteriaBuilder();
        var cq = cb.createQuery(EraseItem.class);
        var root = cq.from(EraseItem.class);
        cq.where(
            cb.equal(root.get("datastation"), datastation),
            cb.equal(root.get("sha1Sum"), sha1Sum),
            cb.isNotNull(root.get("erased"))
        );
        cq.orderBy(cb.desc(root.get("erased")));
        return currentSession().createQuery(cq).setMaxResults(1).uniqueResultOptional();
    }
}
