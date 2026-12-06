package com.cancache.agent.net;
import com.cancache.agent.cluster.*;
import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.config.*;
import com.cancache.agent.core.*;
import com.cancache.agent.net.protocol.*;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import java.io.*;
import java.lang.reflect.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;

public class ReviewRepro {
 static <T> T proxy(Class<T> c, Map<String,Object> v) {return c.cast(java.lang.reflect.Proxy.newProxyInstance(c.getClassLoader(),new Class[]{c},(o,m,a)->v.get(m.getName())));}
 static AppProperties config() {
  var agent=proxy(AppProperties.Agent.class,Map.of("requiredOnStartup",true,"startupWait",Duration.ofMillis(50)));
  return proxy(AppProperties.class,Map.of("agent",agent,"network",proxy(AppProperties.Network.class,Map.of("host","127.0.0.1","port",0,"backlog",128,"workerThreads",4)),"cancache",proxy(AppProperties.Cancache.class,Map.of("maxItemSizeBytes",16,"maxCasRetries",16)),"cluster",proxy(AppProperties.Cluster.class,Map.of("discovery",proxy(AppProperties.Discovery.class,Map.of("nodeId",Optional.of("test-node"))),"replication",proxy(AppProperties.Replication.class,Map.of())))));
 }
 static String cmd(CacheCommandProcessor p,String s){return ((ImmediateCommand)p.parseCommand(s)).executor().get().response().toString();}
 static String put(CacheCommandProcessor p,String header,String value){return ((StorageCommand)p.parseCommand(header)).execute(Buffer.buffer(value+"\r\n")).response().toString();}
 static String stat(String s,String key){return s.lines().filter(l->l.startsWith("STAT "+key+" ")).findFirst().orElse("missing");}
 static String wire(int port,String text) throws Exception{
  try(Socket s=new Socket("127.0.0.1",port)) {s.setSoTimeout(5000);s.getOutputStream().write((text+"quit\r\n").getBytes(StandardCharsets.US_ASCII));return new String(s.getInputStream().readAllBytes(),StandardCharsets.US_ASCII).replace("\r\n"," | ");}
 }
 public static void main(String[]args) throws Exception {
  Vertx vx=Vertx.vertx();
  try(var engine=CacheEngine.builder(StringCodec.UTF8,StringCodec.UTF8).vertx(vx).build()) {
   AppProperties cfg=config(); var connector=new CanCacheAgentConnector(vx,cfg);
   var wait=CanCacheAgentConnector.class.getDeclaredMethod("waitForAgentOnStartupIfRequired",Duration.class);wait.setAccessible(true);
   try{wait.invoke(connector,Duration.ofSeconds(1));}catch(InvocationTargetException e){System.out.println("CLAMP: "+e.getCause());}
   Node<String,String> local=new AppConfig(cfg).localNode(engine);
   var ring=new ConsistentHashRing<Node<String,String>>(Arrays::hashCode,16);ring.addNode(local,local.id().getBytes(StandardCharsets.UTF_8));
   try(var cluster=new ClusterClient(ring,1,StringCodec.UTF8,new HintedHandoffService(null));var a=new CanCachedServer(vx,cluster,cfg,engine);var b=new CanCachedServer(vx,cluster,cfg,engine)){
    a.start();b.start();
    System.out.println("OVERSIZE: "+wire(a.port(),"set guard 0 0 1\r\ng\r\nset big 0 0 17\r\nflush_all\r\nabcdef\r\nget guard\r\n"));
    System.out.println("FLUSH A: "+wire(a.port(),"set shared 0 0 1\r\nx\r\nflush_all 1\r\n"));
    Thread.sleep(1150);
    System.out.println("FLUSH B after deadline: "+wire(b.port(),"get shared\r\n"));
    System.out.println("FLUSH A wake: "+wire(a.port(),"version\r\n"));
    System.out.println("FLUSH B after A wake: "+wire(b.port(),"get shared\r\n"));
    CacheCommandProcessor p=new CacheCommandProcessor(cluster,16,16);
    long expiry=Instant.now().getEpochSecond()+1;
    StorageCommand late=(StorageCommand)p.parseCommand("set absolute 0 "+expiry+" 1");
    Thread.sleep(Math.max(1,expiry*1000-System.currentTimeMillis()+50));
    late.execute(Buffer.buffer("x\r\n"));
    System.out.println("ABSOLUTE: now="+System.currentTimeMillis()+", requestedExpiry="+(expiry*1000)+", actualExpiry="+StoredValueCodec.decode(cluster.get("absolute")).expireAt()+", response="+cmd(p,"get absolute").replace("\r\n"," | "));
    cluster.clear();CacheCommandProcessor count=new CacheCommandProcessor(cluster,16,16);
    for(int i=0;i<100;i++) put(count,"set ghost 0 -1 1","x");
    System.out.println("STATS: "+stat(cmd(count,"stats"),"curr_items")+", get="+cmd(count,"get ghost").strip()+", physicalKeys="+engine.size()+", deadlines="+engine.expirationEntryCount());
    System.out.println("FLAGS: "+cmd(count,"set flags 4294967295 0 1").strip());
    CacheCommandProcessor multi=new CacheCommandProcessor(cluster,4096,16);
    put(multi,"set m 0 0 4096","x".repeat(4096));
    String request="get"+" m".repeat(512);
    System.out.println("MULTIGET: requestBytes="+request.length()+", storedValueBytes=4096, responseBytes="+cmd(multi,request).length());
    try{put(count,"set hugeTtl 0 9223372036854775807 1","x");}catch(Exception e){System.out.println("HUGE_TTL: "+e);}
   }
  }finally{vx.close().toCompletionStage().toCompletableFuture().get();}
 }
}
