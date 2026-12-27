package com.anymindgroup.pubsub.grpc.internal

import java.util.concurrent.TimeUnit

import zio.*
import zio.stream.{Take, ZStream}

import com.anymindgroup.gcp.auth.TokenProvider
import com.anymindgroup.http.httpBackendScoped
import com.anymindgroup.pubsub.PubsubConnectionConfig
import io.grpc.{
  CallOptions,
  Channel,
  ClientCall,
  ManagedChannelBuilder,
  Metadata,
  MethodDescriptor,
  Status,
  StatusException,
}

private[pubsub] trait BidiStream[A, B]:
  def responses: ZStream[Any, Throwable, B]
  def awaitReady: Task[Unit]
  def send(request: A): Unit

private[pubsub] final class GrpcClient(channel: Channel, headers: UIO[Metadata]):
  private def attempt[A](effect: => A) =
    ZIO.attempt(effect).mapError(e => Status.fromThrowable(e).asException(Status.trailersFromThrowable(e)))

  def unary[A, B](method: MethodDescriptor[A, B], request: A): IO[StatusException, B] =
    for
      metadata <- headers
      call     <- attempt(channel.newCall(method, CallOptions.DEFAULT.withDeadlineAfter(60, TimeUnit.SECONDS)))
      result   <- ZIO.asyncInterrupt[Any, StatusException, B] { complete =>
                  val listener = new ClientCall.Listener[B]:
                    private var response                                           = Option.empty[B]
                    override def onMessage(message: B): Unit                       = response = Some(message)
                    override def onClose(status: Status, trailers: Metadata): Unit =
                      complete(if status.isOk then
                        ZIO
                          .fromOption(response)
                          .orElseFail(Status.INTERNAL.withDescription("Missing unary response").asException(trailers))
                      else ZIO.fail(status.asException(trailers)))
                  try
                    call.start(listener, metadata)
                    call.request(1)
                    call.sendMessage(request)
                    call.halfClose()
                    Left(ZIO.succeed(call.cancel("Interrupted", null)))
                  catch
                    case scala.util.control.NonFatal(e) =>
                      call.cancel("Unary request failed", e)
                      Right(ZIO.fail(Status.fromThrowable(e).asException(Status.trailersFromThrowable(e))))
                }
    yield result

  def bidi[A, B](method: MethodDescriptor[A, B], initial: A): ZIO[Scope, StatusException, BidiStream[A, B]] =
    val prefetch = 16
    for
      runtime  <- ZIO.runtime[Any]
      metadata <- headers
      // request() limits in-flight responses. A terminal event must always fit on the callback thread.
      events  <- Queue.unbounded[Take[StatusException, B]]
      ready   <- Queue.dropping[Unit](1)
      closed  <- Promise.make[Nothing, StatusException]
      call    <- attempt(channel.newCall(method, CallOptions.DEFAULT))
      listener = new ClientCall.Listener[B]:
                   private def run(effect: UIO[Unit]): Unit =
                     Unsafe.unsafe(unsafe ?=> runtime.unsafe.run(effect).getOrThrowFiberFailure())
                   override def onReady(): Unit                                   = run(ready.offer(()).unit)
                   override def onMessage(message: B): Unit                       = run(events.offer(Take.single(message)).unit)
                   override def onClose(status: Status, trailers: Metadata): Unit =
                     val error = (if status.isOk then Status.CANCELLED else status).asException(trailers)
                     run(
                       closed.succeed(error) *> ready
                         .offer(()) *> events.offer(if status.isOk then Take.end else Take.fail(error)).unit
                     )
      _ <- ZIO.addFinalizer {
             closed.isDone.flatMap { done =>
               ZIO
                 .unless(done) {
                   ZIO.attempt(call.halfClose()).ignore *> closed.await.interruptible.timeout(1.second).unit
                 }
                 .unit
             }.ensuring(ZIO.succeed(call.cancel("Stream released", null)))
           }
      _ <- attempt {
             call.start(listener, metadata)
             call.request(prefetch)
             call.sendMessage(initial)
           }.onError(_ => ZIO.succeed(call.cancel("Streaming request failed", null)))
    yield new BidiStream[A, B]:
      def responses = ZStream
        .fromQueue(events, prefetch)
        .flattenTake
        .tapChunks(chunk => ZIO.when(chunk.nonEmpty)(attempt(call.request(chunk.size))))
      def awaitReady: Task[Unit] = closed.isDone.flatMap {
        case true  => closed.await.flatMap(ZIO.fail(_))
        case false => if call.isReady then ZIO.unit else ready.take *> awaitReady
      }
      def send(request: A): Unit = call.sendMessage(request)

private[grpc] object GrpcClient:
  private val authorization = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER)

  def make(connection: PubsubConnectionConfig): RIO[Scope, GrpcClient] =
    for
      settings <- connection match
                    case PubsubConnectionConfig.Cloud =>
                      for
                        backend  <- httpBackendScoped()
                        provider <- TokenProvider.defaultAccessTokenProvider(backend, lookupComputeMetadataFirst = true)
                        headers   = provider.token.map { receipt =>
                                    val metadata = new Metadata()
                                    metadata.put(authorization, "Bearer " + receipt.token.token)
                                    metadata
                                  }
                      yield (
                        ManagedChannelBuilder.forAddress("pubsub.grpcapis.com", 443).useTransportSecurity(),
                        headers,
                      )
                    case PubsubConnectionConfig.Emulator(host, port) =>
                      ZIO.succeed(
                        (ManagedChannelBuilder.forAddress(host, port).usePlaintext(), ZIO.succeed(new Metadata()))
                      )
      (builder, headers) = settings
      channel           <- ZIO.acquireRelease(ZIO.attempt(builder.maxInboundMessageSize(20 * 1024 * 1024).build())) { channel =>
                   ZIO.attemptBlocking {
                     if !channel.shutdown().awaitTermination(5, TimeUnit.SECONDS) then { val _ = channel.shutdownNow() }
                   }.ignore
                 }
    yield new GrpcClient(channel, headers)
