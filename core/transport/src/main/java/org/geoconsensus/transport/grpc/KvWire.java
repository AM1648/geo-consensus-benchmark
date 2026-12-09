package org.geoconsensus.transport.grpc;

import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import java.nio.charset.StandardCharsets;
import org.geoconsensus.common.ClientId;
import org.geoconsensus.common.RequestId;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.common.kv.KvValue;
import org.geoconsensus.transport.proto.kv.v1.KvRequest;
import org.geoconsensus.transport.proto.kv.v1.KvResponse;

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

  public static KvResponse encodeReply(KvResult result) {
    var reply = KvResponse.newBuilder();
    return switch (result) {
      case KvResult.Get get -> reply.setGetValue(ByteString.copyFrom(get.value().bytes())).build();
      case KvResult.Put ignored -> reply.setPutOk(Empty.getDefaultInstance()).build();
    };
  }

  public static KvResult decodeReply(KvResponse reply, KvCommand command) {
    if (reply.hasGetValue() && command instanceof KvCommand.Get) {
      return new KvResult.Get(new KvValue(reply.getGetValue().toByteArray()));
    }
    if (reply.hasPutOk() && command instanceof KvCommand.Put) {
      return KvResult.Put.OK;
    }
    throw new IllegalArgumentException("Unexpected register response");
  }

  private static String checkedString(String value) {
    if (!StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
      throw new IllegalArgumentException("Protobuf strings must be valid Unicode");
    }
    return value;
  }
}
