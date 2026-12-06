package org.geoconsensus.transport.grpc;

import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import java.nio.charset.StandardCharsets;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvValue;
import org.geoconsensus.transport.proto.kv.v1.KvRequest;

/** The shared wire representation of an ordered register command. */
public final class KvWire {
  private KvWire() {}

  public static KvRequest encode(KvCommand command) {
    var request =
        KvRequest.newBuilder()
            .setClientId(checkedString(command.requestId().clientId().value()))
            .setSequenceNumber(command.requestId().sequenceNumber())
            .setKey(checkedString(command.key()));
    switch (command) {
      case KvCommand.Get ignored -> request.setGet(Empty.getDefaultInstance());
      case KvCommand.Put put -> request.setPutValue(ByteString.copyFrom(put.value().bytes()));
    }
    return request.build();
  }

  public static KvCommand decode(KvRequest request) {
    var id = new RequestId(new ClientId(request.getClientId()), request.getSequenceNumber());
    return switch (request.getOperationCase()) {
      case GET -> new KvCommand.Get(id, request.getKey());
      case PUT_VALUE ->
          new KvCommand.Put(id, request.getKey(), new KvValue(request.getPutValue().toByteArray()));
      case OPERATION_NOT_SET -> throw new IllegalArgumentException("Missing register operation");
    };
  }

  private static String checkedString(String value) {
    if (!StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
      throw new IllegalArgumentException("Protobuf strings must be valid Unicode");
    }
    return value;
  }
}
