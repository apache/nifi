/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.nifi.kafka.shared.validation;

import org.apache.nifi.components.ValidationContext;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class DynamicPropertyValidatorTest {

    private static final String PRODUCER_PROPERTY = "acks";

    private static final String CONTEXT_CLASS_LOADER_DEPENDENT_PROPERTY = "retries";

    private static final String UNKNOWN_PROPERTY = "unknown.property";

    private final ValidationContext validationContext = mock(ValidationContext.class);

    @Test
    void testConstructorDoesNotInitializeClientClassWithRequestContextClassLoader() throws IOException {
        final Thread currentThread = Thread.currentThread();
        final ClassLoader originalClassLoader = currentThread.getContextClassLoader();

        final DynamicPropertyValidator validator;
        try (URLClassLoader requestClassLoader = new URLClassLoader(new URL[0], null)) {
            currentThread.setContextClassLoader(requestClassLoader);
            validator = new DynamicPropertyValidator(ContextClassLoaderDependentConfig.class);
        } finally {
            currentThread.setContextClassLoader(originalClassLoader);
        }

        assertTrue(validator.validate(CONTEXT_CLASS_LOADER_DEPENDENT_PROPERTY, null, validationContext).isValid());
    }

    @Test
    void testValidateKnownPropertyValid() {
        final DynamicPropertyValidator validator = new DynamicPropertyValidator(ProducerTestConfig.class);

        assertTrue(validator.validate(PRODUCER_PROPERTY, null, validationContext).isValid());
    }

    @Test
    void testValidateUnknownPropertyInvalid() {
        final DynamicPropertyValidator validator = new DynamicPropertyValidator(ProducerTestConfig.class);

        assertFalse(validator.validate(UNKNOWN_PROPERTY, null, validationContext).isValid());
    }

    public static class ProducerTestConfig {
        public static final String ACKS_CONFIG = PRODUCER_PROPERTY;
    }

    /**
     * Configuration class with a static initializer that resolves a class through the Thread Context ClassLoader
     */
    public static class ContextClassLoaderDependentConfig {
        public static final String RETRIES_CONFIG;

        static {
            try {
                Class.forName(DynamicPropertyValidatorTest.class.getName(), false, Thread.currentThread().getContextClassLoader());
            } catch (final ClassNotFoundException e) {
                throw new IllegalStateException("Class not found using Thread Context ClassLoader", e);
            }
            RETRIES_CONFIG = CONTEXT_CLASS_LOADER_DEPENDENT_PROPERTY;
        }
    }
}
