import com.cancache.agent.cluster.*;
import com.cancache.agent.cluster.coordination.*;
import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.config.*;
import com.cancache.agent.core.CacheEngine;
import io.quarkus.runtime.configuration.DurationConverter;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.vertx.core.Vertx;
import java.io.*;
import java.net.*;
import java.lang.reflect.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

public class MemberRemovalRepro {
  static Field field(Object o,String n)throws Exception {var f=o.getClass().getDeclaredField(n);f.setAccessible(true);return f;}
  public static void main(String[] args)throws Exception {
    var properties=new SmallRyeConfigBuilder().withMapping(AppProperties.class)
      .withConverter(Duration.class,100,new DurationConverter())
      .withDefaultValue("app.cluster.replication-factor","2")
      .withDefaultValue("app.cluster.replication.connect-timeout-millis","100")
      .withDefaultValue("app.cluster.discovery.node-id","local")
      .withDefaultValue("app.agent.advertised-host","127.0.0.1")
      .build().getConfigMapping(AppProperties.class);
    Vertx vertx=Vertx.vertx();
    try(var engine=CacheEngine.builder(StringCodec.UTF8,StringCodec.UTF8).segments(1).maxCapacity(16).vertx(vertx).build();
        ServerSocket peer=new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      var local=new AppConfig(properties).localNode(engine);
      var ring=new ConsistentHashRing<Node<String,String>>(Arrays::hashCode,16);
      ring.addNode(local,local.id().getBytes(StandardCharsets.UTF_8));
      var service=new CoordinationService(ring,local,new ClusterState("local",null),new HintedHandoffService(null),engine,properties,vertx,null);
      var peerTask=Thread.startVirtualThread(()->{
        try(Socket s=peer.accept()) {
          var in=new DataInputStream(s.getInputStream());var out=new DataOutputStream(s.getOutputStream());
          while(true) {
            int cmd=in.read();if(cmd<0)break;
            if(cmd=='J') {in.readNBytes(in.readInt());in.readLong();out.writeByte('A');out.writeInt(6);out.writeBytes("remote");out.writeLong(100);}
            else if(cmd=='R')out.writeByte(0);
            else throw new AssertionError("cmd "+cmd);
            out.flush();
          }
        } catch(Exception ignored){}
      });
      try {
        field(service,"running").set(service,true);
        var packet=CoordinationService.class.getDeclaredMethod("processMembershipPacket",String.class,String.class,int.class,long.class);packet.setAccessible(true);
        packet.invoke(service,"remote","127.0.0.1",peer.getLocalPort(),100L);
        System.out.println("initial ring="+ring.nodes().stream().map(Node::id).toList());
        int unavailablePort; try(var unused=new ServerSocket(0, 50, InetAddress.getLoopbackAddress())){unavailablePort=unused.getLocalPort();}
        packet.invoke(service,"remote","127.0.0.1",unavailablePort,100L);
        System.out.println("after unreachable new endpoint="+ring.nodes().stream().map(Node::id).toList());
        packet.invoke(service,"remote","127.0.0.1",peer.getLocalPort(),100L);
        System.out.println("after valid original heartbeat="+ring.nodes().stream().map(Node::id).toList());
        var members=(Map<?,?>)field(service,"members").get(service);
        System.out.println("member still tracked="+members.keySet());
        field(members.get("remote"),"lastSeen").setLong(members.get("remote"),0);
        var prune=CoordinationService.class.getDeclaredMethod("pruneDeadMembers");prune.setAccessible(true);prune.invoke(service);
        var manager=(ConnectionPoolManager)field(service,"connectionPoolManager").get(service);
        System.out.println("after prune members="+members.size()+" retained endpoint pools="+((Map<?,?>)field(manager,"pools").get(manager)).size());
        System.out.println("removed member pool="+manager.getPool("127.0.0.1",peer.getLocalPort()).getStats());
      } finally {service.close();peerTask.join(1000);}
    } finally {vertx.close().toCompletionStage().toCompletableFuture().get(5,TimeUnit.SECONDS);}
  }
}
