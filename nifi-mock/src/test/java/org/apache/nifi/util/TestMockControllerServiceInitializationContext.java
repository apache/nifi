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
package org.apache.nifi.util;

import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.controller.ControllerServiceInitializationContext;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.reporting.InitializationException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class TestMockControllerServiceInitializationContext {

    private static final String SERVICE_ID = "service-id";

    private static final String OTHER_SERVICE_ID = "other-service-id";

    private static final String UNKNOWN_SERVICE_ID = "unknown-service-id";

    @Test
    void testGetControllerServiceName() {
        final MockControllerServiceInitializationContext context = new MockControllerServiceInitializationContext(new NameLookupService(), SERVICE_ID);

        assertEquals(SERVICE_ID, context.getControllerServiceName(SERVICE_ID));
        assertEquals(SERVICE_ID, context.getControllerServiceLookup().getControllerServiceName(SERVICE_ID));
        assertNull(context.getControllerServiceName(UNKNOWN_SERVICE_ID));
    }

    @Test
    void testGetControllerServiceNameFromTestRunner() throws InitializationException {
        final TestRunner runner = TestRunners.newTestRunner(new NoOpProcessor());
        runner.addControllerService(OTHER_SERVICE_ID, new NameLookupService());

        final NameLookupService service = new NameLookupService();
        runner.addControllerService(SERVICE_ID, service);

        assertEquals(OTHER_SERVICE_ID, service.otherServiceName);
        assertNull(service.unknownServiceName);
    }

    private static class NameLookupService extends AbstractControllerService {
        private volatile String otherServiceName;
        private volatile String unknownServiceName;

        @Override
        protected void init(final ControllerServiceInitializationContext context) {
            otherServiceName = context.getControllerServiceLookup().getControllerServiceName(OTHER_SERVICE_ID);
            unknownServiceName = context.getControllerServiceLookup().getControllerServiceName(UNKNOWN_SERVICE_ID);
        }
    }

    private static class NoOpProcessor extends AbstractProcessor {
        @Override
        public void onTrigger(final ProcessContext context, final ProcessSession session) {
        }
    }
}
