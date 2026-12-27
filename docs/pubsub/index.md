# Google Cloud Pub/Sub clients

[Google Cloud Pub/Sub](https://cloud.google.com/pubsub) client providing stream-based, declarative, high-level API with [zio](https://zio.dev) and [zio-streams](https://zio.dev/reference/stream) to help to concentrate on the business logic.

Released for Scala 3 targeting JVM and Native via [scala-native](https://scala-native.org) except for the JVM-only `zio-pubsub-google` and `zio-pubsub-grpc` modules.
[Scala.js](https://www.scala-js.org) support could be potentially added.  

## Modules

| Name | Description | JVM | Native |
| ---- | ----------- | --- | ------ |
| `zio-pubsub` | Core components/interfaces/models | ✅ | ✅ |
| `zio-pubsub-http` | Implementation using Pub/Sub REST API based on clients from [AnyMindGroup/zio-gcp](https://github.com/AnyMindGroup/zio-gcp) | ✅ | ✅ |
| `zio-pubsub-grpc` | Uses ScalaPB and grpc-java for publishing and StreamingPull subscriptions. | ✅ | ❌ |
| `zio-pubsub-google` | Provides gRPC based client implementations via [Google's Java](https://cloud.google.com/java/docs/reference/google-cloud-pubsub/latest/overview) library by using the [StreamingPull API](https://cloud.google.com/pubsub/docs/pull#streamingpull_api) for subscriptions. | ✅ | ❌ |
| `zio-pubsub-serde-zio-schema` | Provides Serializer/Deserializer using the [zio-schema](https://github.com/zio/zio-schema) binary codec | ✅ | ✅ |

## Getting started

To get started with sbt, add the following to your build.sbt file:

```scala
libraryDependencies ++= Seq(
    // core components
    "com.anymindgroup" %% "zio-pubsub"         % "@VERSION@",
    
    // gRPC client
    "com.anymindgroup" %% "zio-pubsub-grpc" % "@VERSION@",

    // or use the Google Java client
    // "com.anymindgroup" %% "zio-pubsub-google"  % "@VERSION@",
    
    // or to use the http implementation
    // "com.anymindgroup" %% "zio-pubsub-http"  % "@VERSION@",

    // include for testing support
    "com.anymindgroup" %% "zio-pubsub-testkit" % "@VERSION@" % Test
)
```

## Using the gRPC client

Import `com.anymindgroup.pubsub.grpc.{makeTopicPublisher, makeStreamingPullSubscriber}`.
The factories accept the same arguments as the Google Java client implementation.
Cloud connections use `zio-gcp-auth` and emulator connections use plaintext without credentials.
For topic and subscription management, use the [HTTP admin API](admin.md).
