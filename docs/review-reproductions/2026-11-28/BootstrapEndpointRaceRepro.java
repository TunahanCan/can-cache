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

public class BootstrapEndpointRaceRepro {
  static Field field(Object o,String n)throws Exception {var f=o.getClass().getDeclaredField(n);f.setAccessible(true);return f;}
  static Thread peer(ServerSocket listener,CountDownLatch streamStarted,CountDownLatch streamRelease) {
    return Thread.startVirtualThread(()->{
      try(Socket socket=listener.accept()) {
        var in=new DataInputStream(socket.getInputStream());var out=new DataOutputStream(socket.getOutputStream());
        while(true) {
          int cmd=in.read();if(cmd<0)break;
          if(cmd=='J'){in.readNBytes(in.readInt());in.readLong();out.writeByte('A');out.writeInt(6);out.writeBytes("remote");out.writeLong(100);}
          else if(cmd=='R'){streamStarted.countDown();streamRelease.await();out.writeByte(0);}
          else throw new AssertionError("cmd "+cmd);
          out.flush();
        }
      }catch(Exception ignored){}
    });
  }
  public static void main(String[] args)throws Exception {
    var properties=new SmallRyeConfigBuilder().withMapping(AppProperties.class)
      .withConverter(Duration.class,100,new DurationConverter())
      .withDefaultValue("app.cluster.replication-factor","2")
      .withDefaultValue("app.cluster.replication.connect-timeout-millis","1000")
      .withDefaultValue("app.cluster.discovery.node-id","local")
      .withDefaultValue("app.agent.advertised-host","127.0.0.1")
      .build().getConfigMapping(AppProperties.class);
    Vertx vertx=Vertx.vertx();
    try(var engine=CacheEngine.builder(StringCodec.UTF8,StringCodec.UTF8).segments(1).maxCapacity(16).vertx(vertx).build();
        ServerSocket oldPeer=new ServerSocket(0, 50, InetAddress.getLoopbackAddress()); ServerSocket newPeer=new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        var executor=Executors.newVirtualThreadPerTaskExecutor()) {
      var local=new AppConfig(properties).localNode(engine);
      var ring=new ConsistentHashRing<Node<String,String>>(Arrays::hashCode,16);
      ring.addNode(local,local.id().getBytes(StandardCharsets.UTF_8));
      var service=new CoordinationService(ring,local,new ClusterState("local",null),new HintedHandoffService(null),engine,properties,vertx,null);
      var oldStarted=new CountDownLatch(1);var oldRelease=new CountDownLatch(1);
      var oldTask=peer(oldPeer,oldStarted,oldRelease);var newTask=peer(newPeer,new CountDownLatch(0),new CountDownLatch(0));
      try {
        field(service,"running").set(service,true);
        var packet=CoordinationService.class.getDeclaredMethod("processMembershipPacket",String.class,String.class,int.class,long.class);packet.setAccessible(true);
        var initial=executor.submit(()->{try{packet.invoke(service,"remote","127.0.0.1",oldPeer.getLocalPort(),100L);}catch(Exception e){throw new RuntimeException(e);}});
        if(!oldStarted.await(5,TimeUnit.SECONDS))throw new AssertionError("old stream never started");
        packet.invoke(service,"remote","127.0.0.1",newPeer.getLocalPort(),100L);
        oldRelease.countDown();initial.get(5,TimeUnit.SECONDS);
        var manager=(ConnectionPoolManager)field(service,"connectionPoolManager").get(service);
        var newPool=manager.getPool("127.0.0.1",newPeer.getLocalPort());
        System.out.println("new endpoint="+newPeer.getLocalPort()+" old endpoint="+oldPeer.getLocalPort());
        System.out.println("new pool before borrow="+newPool.getStats());
        var borrowed=newPool.acquire();
        System.out.println("borrowed socket remotePort="+borrowed.socket().getPort());
        newPool.release(borrowed);
        System.out.println("old pool="+manager.getPool("127.0.0.1",oldPeer.getLocalPort()).getStats());
      } finally {oldRelease.countDown();service.close();oldTask.join(1000);newTask.join(1000);}
    }finally{vertx.close().toCompletionStage().toCompletableFuture().join();}
  }
}
