package org.geoconsensus.transport.grpc;

import com.google.protobuf.Empty;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import org.geoconsensus.common.NodeId;
import org.geoconsensus.common.kv.KvCommand;
import org.geoconsensus.common.kv.KvResult;
import org.geoconsensus.transport.PeerTransport;
import org.geoconsensus.transport.proto.kv.v1.KvRequest;
import org.geoconsensus.transport.proto.kv.v1.KvResponse;

/** Peer traffic and one-hop client forwarding over the same persistent channels. */
public interface RegisterPeerTransport<M> extends PeerTransport<M>, AutoCloseable {
  GrpcServer.Binding<?, Empty> binding();

  GrpcServer.Binding<KvRequest, KvResponse> forwardBinding(
      Function<KvCommand, CompletionStage<KvResult>> submitLocal);

  void validateCommandSize(KvCommand command);

  CompletionStage<KvResult> forward(NodeId leader, KvCommand command, Duration timeout);

  @Override
  void close();
}
