import com.cancache.agent.cluster.ClusterState;
import com.cancache.agent.cluster.coordination.*;
import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.config.AppProperties;
import com.cancache.agent.core.CacheEngine;
import io.vertx.core.Vertx;
import java.lang.reflect.Proxy;
import java.net.Socket;
import java.io.DataOutputStream;
import java.util.Map;

public class LegacyCasRepro {
  @SuppressWarnings("unchecked") static <T> T config(Class<T> type,Map<String,Object> values) {
    return (T)Proxy.newProxyInstance(type.getClassLoader(),new Class<?>[]{type},(p,m,a)->values.get(m.getName()));
  }
  public static void main(String[] args)throws Exception {
    Vertx vertx=Vertx.vertx(); var workers=vertx.createSharedWorkerExecutor("cas-repro",2);
    var replication=config(AppProperties.Replication.class,Map.of("bindHost","127.0.0.1","advertiseHost","127.0.0.1","port",0,"connectTimeoutMillis",1000));
    var cluster=config(AppProperties.Cluster.class,Map.of("replication",replication));
    var cancache=config(AppProperties.Cancache.class,Map.of("maxItemSizeBytes",1048576));
    var props=config(AppProperties.class,Map.of("cluster",cluster,"cancache",cancache));
    try(var engine=CacheEngine.builder(StringCodec.UTF8,StringCodec.UTF8).segments(1).maxCapacity(16).vertx(vertx).build();
        var server=new ReplicationServer(engine,new ClusterState("local",null),props,workers,vertx)) {
      var start=ReplicationServer.class.getDeclaredMethod("start");start.setAccessible(true);start.invoke(server);
      engine.set("key","current",null);
      try(var socket=new Socket("127.0.0.1",server.actualPort())) {
        socket.setSoTimeout(5000);
        var out=new DataOutputStream(socket.getOutputStream());
        out.writeByte('X');out.writeInt(3);out.writeInt(7);out.writeLong(1);out.writeLong(-1);out.writeBytes("key");out.writeBytes("expired");out.flush();
        System.out.println("expired CAS with wrong token response="+(char)socket.getInputStream().read());
        System.out.println("current after failed predicate="+engine.get("key"));
      }
    } finally {workers.close().toCompletionStage().toCompletableFuture().join();vertx.close().toCompletionStage().toCompletableFuture().join();}
  }
}
