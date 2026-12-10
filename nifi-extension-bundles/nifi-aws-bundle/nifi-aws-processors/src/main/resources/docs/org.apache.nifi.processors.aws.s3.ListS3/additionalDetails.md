<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at
      http://www.apache.org/licenses/LICENSE-2.0
  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# ListS3

## Streaming Versus Batch Processing

ListS3 performs a listing of all S3 Objects that it encounters in the configured S3 bucket. There are two common,
broadly defined use cases.

### Streaming Use Case

By default, the Processor will create a separate FlowFile for each object in the bucket and add attributes for filename,
bucket, etc. A common use case is to connect ListS3 to the FetchS3 processor. These two processors used in conjunction
with one another provide the ability to easily monitor a bucket and fetch the contents of any new object as it lands in
S3 in an efficient streaming fashion.

### Batch Use Case

Another common use case is the desire to process all newly arriving objects in a given bucket, and to then perform some
action only when all objects have completed their processing. The above approach of streaming the data makes this
difficult, because NiFi is inherently a streaming platform in that there is no "job" that has a beginning and an end.
Data is simply picked up as it becomes available.

To solve this, the ListS3 Processor can optionally be configured with a Record Writer. When a Record Writer is
configured, a single FlowFile will be created that will contain a Record for each object in the bucket, instead of a
separate FlowFile per object. See the documentation for ListFile for an example of how to build a dataflow that allows
for processing all the objects before proceeding with any other step.

One important difference between the data produced by ListFile and ListS3, though, is the structure of the Records that
are emitted. The Records emitted by ListFile have a different schema than those emitted by ListS3. ListS3 emits records
that follow the following schema (in Avro format):

```json
{
  "type": "record",
  "name": "nifiRecord",
  "namespace": "org.apache.nifi",
  "fields": [
    {
      "name": "key",
      "type": "string"
    },
    {
      "name": "bucket",
      "type": "string"
    },
    {
      "name": "owner",
      "type": [
        "null",
        "string"
      ]
    },
    {
      "name": "etag",
      "type": "string"
    },
    {
      "name": "lastModified",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      }
    },
    {
      "name": "size",
      "type": "long"
    },
    {
      "name": "storageClass",
      "type": "string"
    },
    {
      "name": "latest",
      "type": "boolean"
    },
    {
      "name": "versionId",
      "type": [
        "null",
        "string"
      ]
    },
    {
      "name": "tags",
      "type": [
        "null",
        {
          "type": "map",
          "values": "string"
        }
      ]
    },
    {
      "name": "userMetadata",
      "type": [
        "null",
        {
          "type": "map",
          "values": "string"
        }
      ]
    }
  ]
}
```

## Tracking Entities Limitations

The Tracking Entities listing strategy is intended for buckets or prefixes that contain a small number of objects.

* Each run of the Processor reads only the first page of the object listing. Amazon S3 returns at most 1,000 objects in
  a page, so objects after the first 1,000 keys for the configured Prefix are not listed. Configure a Prefix that matches
  fewer objects, or use the Tracking Timestamps listing strategy, when more objects need to be listed.
* The Processor keeps every tracked object within the Entity Tracking Time Window in JVM heap memory and stores all of
  them as a single entry in the configured cache. Heap usage and the size of the cache entry grow with the number of
  objects in the window. Splitting objects across several Prefixes reduces what each run lists, but not the memory
  needed for each tracked object.
* The single cache entry holds the state for all tracked objects. An expiration configured on that entry, such as a TTL
  in a Redis cache service, removes the state for every object at once. When the Processor restores its state from the
  cache after that, it lists all objects in the Entity Tracking Time Window again.

The Tracking Timestamps listing strategy stores only the latest listed timestamp, so it can handle large numbers of
objects. An object that appears in the listing with a last modified time older than an object that was already listed
can be missed, such as a large multipart upload that completes after smaller objects were listed. Configuring a
Minimum Object Age that is longer than the time such objects need to appear in the listing avoids this, at the cost of
listing objects later.
