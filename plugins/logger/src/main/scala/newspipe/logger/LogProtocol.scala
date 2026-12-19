package newspipe.logger

import io.circe.parser.decode
import io.circe.syntax.*
import io.grpc.stub.{ClientCalls, ServerCalls, StreamObserver}
import io.grpc.{CallOptions, Channel, MethodDescriptor, ServerServiceDefinition}

import java.io.{ByteArrayInputStream, InputStream}
import java.nio.charset.StandardCharsets

object LogProtocol:
  val ServiceName: String = "newspipe.logger.LogService"
  val EventMethodName: String = "Emit"

  private val eventMarshaller: MethodDescriptor.Marshaller[LogEvent] = new MethodDescriptor.Marshaller[LogEvent]:
    def stream(value: LogEvent): InputStream =
      new ByteArrayInputStream(value.asJson.noSpaces.getBytes(StandardCharsets.UTF_8))
    def parse(stream: InputStream): LogEvent =
      val text: String = new String(stream.readAllBytes(), StandardCharsets.UTF_8)
      decode[LogEvent](text).fold(error => throw new IllegalArgumentException(error.getMessage), identity)

  private val ackMarshaller: MethodDescriptor.Marshaller[LogAck] = new MethodDescriptor.Marshaller[LogAck]:
    def stream(value: LogAck): InputStream =
      new ByteArrayInputStream(value.asJson.noSpaces.getBytes(StandardCharsets.UTF_8))
    def parse(stream: InputStream): LogAck =
      val text: String = new String(stream.readAllBytes(), StandardCharsets.UTF_8)
      decode[LogAck](text).fold(error => throw new IllegalArgumentException(error.getMessage), identity)

  val EventMethod: MethodDescriptor[LogEvent, LogAck] =
    MethodDescriptor.newBuilder[LogEvent, LogAck]()
      .setType(MethodDescriptor.MethodType.UNARY)
      .setFullMethodName(MethodDescriptor.generateFullMethodName(ServiceName, EventMethodName))
      .setRequestMarshaller(eventMarshaller)
      .setResponseMarshaller(ackMarshaller)
      .build()

  def service(emit: LogEvent => LogAck): ServerServiceDefinition =
    ServerServiceDefinition.builder(ServiceName)
      .addMethod(
        EventMethod,
        ServerCalls.asyncUnaryCall(new ServerCalls.UnaryMethod[LogEvent, LogAck]:
          def invoke(request: LogEvent, observer: StreamObserver[LogAck]): Unit =
            observer.onNext(emit(request))
            observer.onCompleted()
        )
      )
      .build()

  def emit(channel: Channel, event: LogEvent): LogAck =
    ClientCalls.blockingUnaryCall(channel, EventMethod, CallOptions.DEFAULT, event)
