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

import io.dropwizard.hibernate.UnitOfWork;

import java.util.function.Supplier;

/**
 * Runs work in a unit of work (a Hibernate session with a transaction). Create it with a <code>UnitOfWorkAwareProxyFactory</code>, so that the
 * annotation takes effect.
 */
public class UnitOfWorkRunner {
    @UnitOfWork
    public <T> T call(Supplier<T> work) {
        return work.get();
    }
}
