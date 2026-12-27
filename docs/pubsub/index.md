# Google Cloud Pub/Sub clients

[Google Cloud Pub/Sub](https://cloud.google.com/pubsub) client providing stream-based, declarative, high-level API with [zio](https://zio.dev) and [zio-streams](https://zio.dev/reference/stream) to help to concentrate on the business logic.

Released for Scala 3 targeting JVM and Native via [scala-native](https://scala-native.org) except for the JVM-only `zio-pubsub-grpc` module.
[Scala.js](https://www.scala-js.org) support could be potentially added.  

## Modules

| Name | Description | JVM | Native |
| ---- | ----------- | --- | ------ |
| `zio-pubsub` | Core components/interfaces/models | ✅ | ✅ |
| `zio-pubsub-http` | Implementation using Pub/Sub REST API based on clients from [AnyMindGroup/zio-gcp](https://github.com/AnyMindGroup/zio-gcp) | ✅ | ✅ |
| `zio-pubsub-grpc` | Uses ScalaPB and grpc-java for publishing and StreamingPull subscriptions. | ✅ | ❌ |
| `zio-pubsub-serde-zio-schema` | Provides Serializer/Deserializer using the [zio-schema](https://github.com/zio/zio-schema) binary codec | ✅ | ✅ |

## Getting started

To get started with sbt, add the following to your build.sbt file:

```scala
libraryDependencies ++= Seq(
    // core components
    "com.anymindgroup" %% "zio-pubsub"         % "@VERSION@",
    // gRPC client
    "com.anymindgroup" %% "zio-pubsub-grpc" % "@VERSION@",

    // or to use the http implementation
    // "com.anymindgroup" %% "zio-pubsub-http"  % "@VERSION@",

    // include for testing support
    "com.anymindgroup" %% "zio-pubsub-testkit" % "@VERSION@" % Test
)
```

## Using the gRPC client

Import `com.anymindgroup.pubsub.grpc.{makeTopicPublisher, makeStreamingPullSubscriber}`.
When migrating from `zio-pubsub-google`, use the `zio-pubsub-grpc` artifact and the imports above. The factory arguments are unchanged. If you refer to `GoogleTopicPublisher` explicitly, replace it with `GrpcTopicPublisher`.
The GAX helpers `createClient` and `createEmulatorSettings` have no gRPC equivalents.
Cloud connections use `zio-gcp-auth` and emulator connections use plaintext without credentials.
For topic and subscription management, use the [HTTP admin API](admin.md).
