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
import org.apache.nifi.components.ValidationResult;
import org.apache.nifi.components.Validator;
import org.apache.nifi.kafka.shared.property.provider.KafkaPropertyNameProvider;
import org.apache.nifi.kafka.shared.property.provider.StandardKafkaPropertyNameProvider;

import java.util.HashSet;
import java.util.Set;

import static org.apache.nifi.kafka.shared.util.SaslExtensionUtil.SASL_EXTENSION_PROPERTY_PREFIX;

/**
 * Validator for dynamic Kafka properties
 * <p>
 * Kafka client property names are resolved on the first validation instead of construction because reading static fields
 * of Kafka client configuration classes runs static initializers that can depend on the Thread Context ClassLoader
 */
public class DynamicPropertyValidator implements Validator {
    private static final String PARTITIONS_PROPERTY_PREFIX = "partitions";

    private final Class<?>[] kafkaClientClasses;

    private volatile Set<String> clientPropertyNames;

    public DynamicPropertyValidator(final Class<?>... kafkaClientClasses) {
        this.kafkaClientClasses = kafkaClientClasses.clone();
    }

    @Override
    public ValidationResult validate(final String subject, final String input, final ValidationContext context) {
        final ValidationResult.Builder builder = new ValidationResult.Builder();
        builder.subject(subject);

        if (subject.startsWith(PARTITIONS_PROPERTY_PREFIX)) {
            builder.valid(true);
        } else if (subject.startsWith(SASL_EXTENSION_PROPERTY_PREFIX)) {
            builder.valid(true);
        } else {
            final boolean valid = getClientPropertyNames().contains(subject);
            builder.valid(valid);
            builder.explanation("must be a known Kafka client configuration property or a SASL extension property");
        }

        return builder.build();
    }

    private Set<String> getClientPropertyNames() {
        Set<String> propertyNames = clientPropertyNames;
        if (propertyNames == null) {
            final Set<String> resolvedPropertyNames = new HashSet<>();
            for (final Class<?> kafkaClientClass : kafkaClientClasses) {
                final KafkaPropertyNameProvider provider = new StandardKafkaPropertyNameProvider(kafkaClientClass);
                resolvedPropertyNames.addAll(provider.getPropertyNames());
            }
            propertyNames = Set.copyOf(resolvedPropertyNames);
            clientPropertyNames = propertyNames;
        }
        return propertyNames;
    }
}
