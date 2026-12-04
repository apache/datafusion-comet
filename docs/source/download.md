<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Download

Apache DataFusion Comet is released as source code. The official release is the source tarball below; the
Maven Central jars and any other binaries are a convenience and are not the release itself.

The current stable release is **1.2.0**.

## Source Release

Download the source tarball from a mirror, and fetch the signature and checksum files directly from
`downloads.apache.org`, never from a mirror:

- [apache-datafusion-comet-1.2.0.tar.gz](https://www.apache.org/dyn/closer.lua/datafusion/datafusion-comet-1.2.0/apache-datafusion-comet-1.2.0.tar.gz?action=download)
  (mirror)
- [apache-datafusion-comet-1.2.0.tar.gz.asc](https://downloads.apache.org/datafusion/datafusion-comet-1.2.0/apache-datafusion-comet-1.2.0.tar.gz.asc)
  (PGP signature)
- [apache-datafusion-comet-1.2.0.tar.gz.sha256](https://downloads.apache.org/datafusion/datafusion-comet-1.2.0/apache-datafusion-comet-1.2.0.tar.gz.sha256)
  and
  [apache-datafusion-comet-1.2.0.tar.gz.sha512](https://downloads.apache.org/datafusion/datafusion-comet-1.2.0/apache-datafusion-comet-1.2.0.tar.gz.sha512)
  (checksums)
- [KEYS](https://downloads.apache.org/datafusion/KEYS) (the public keys of the release managers)

To build Comet from the tarball, see [Building Comet From Source](user-guide/1.2/source.md).

## Verify the Download

Verify both the signature and the checksum before you use the tarball.

Import the release keys and check the signature:

```console
curl -O https://downloads.apache.org/datafusion/KEYS
gpg --import KEYS
gpg --verify apache-datafusion-comet-1.2.0.tar.gz.asc apache-datafusion-comet-1.2.0.tar.gz
```

Check the SHA-512 checksum. This prints `OK` when the file matches:

```console
shasum -a 512 -c apache-datafusion-comet-1.2.0.tar.gz.sha512
```

See the ASF page on [verifying a release](https://www.apache.org/info/verification.html) for more detail.

## Maven Central

Comet jars for each supported Spark and Scala version are also published to
[Maven Central](https://repo1.maven.org/maven2/org/apache/datafusion/). They are a convenience for
users. See the [installation guide](user-guide/1.2/installation.md) for the jar to use with your Spark
version.

## Older Releases

Older releases are kept on [archive.apache.org](https://archive.apache.org/dist/datafusion/).
