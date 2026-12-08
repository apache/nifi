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

import { BulletinEntity, Permissions, Position, Revision } from '../rest-api.types';
import { RemoteProcessGroupPortDTO } from './remote-process-group-entity';

/**
 * @nifi-source: nifi-framework-bundle/nifi-framework/nifi-client-dto/src/main/java/org/apache/nifi/web/api/entity/RemoteProcessGroupPortEntity.java
 * @nifi-revision: bd5a81eb07ba (2026-12-04)
 * @vetted: 2026-12-04
 * Notes: Returned only by the remote port update and run-status endpoints in `RemoteProcessGroupResource`, which build
 *        a fresh entity carrying just `revision` and `remoteProcessGroupPort`. The envelope fields inherited from
 *        `ComponentEntity` are therefore optional. `remoteProcessGroupPort` is optional because
 *        `EntityFactory.createRemoteProcessGroupPortEntity` omits it when the port is not readable.
 */
export interface RemoteProcessGroupPortEntity {
    revision: Revision;
    remoteProcessGroupPort?: RemoteProcessGroupPortDTO;
    operatePermissions?: Permissions;
    id?: string;
    uri?: string;
    position?: Position;
    permissions?: Permissions;
    bulletins?: BulletinEntity[];
    disconnectedNodeAcknowledged?: boolean;
}
