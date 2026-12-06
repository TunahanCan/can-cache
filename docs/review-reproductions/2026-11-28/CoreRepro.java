import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.core.*;
import com.cancache.agent.metric.*;
import com.cancache.agent.pubsub.Broker;
import io.vertx.core.Vertx;
import java.util.concurrent.atomic.*;
public class CoreRepro {
 public static void main(String[] args)throws Exception {
  Vertx v=Vertx.vertx();
  try {
   MetricsRegistry metrics=new MetricsRegistry();
   try(var engine=CacheEngine.builder(StringCodec.UTF8,StringCodec.UTF8).vertx(v).segments(1).maxCapacity(1).metrics(metrics).build()){
    engine.set("a","1");
    AtomicBoolean once=new AtomicBoolean();
    engine.onRemoval(k->{if(once.compareAndSet(false,true))engine.set("callback","2");});
    engine.set("b","3");
    System.out.println("CAPACITY: configured1 actual="+engine.size()+" callback="+engine.get("callback")+" b="+engine.get("b"));
    System.out.println("EVICTIONS: "+metrics.counter("cache_evictions").get());
   }
   AtomicInteger deletes=new AtomicInteger();
   Broker broker=new Broker(){public void publish(String topic,byte[] payload){if(topic.equals("keyspace:del"))deletes.incrementAndGet();}};
   try(var engine=CacheEngine.builder(StringCodec.UTF8,StringCodec.UTF8).vertx(v).broker(broker).build()){
    engine.set("a","1");engine.delete("a");System.out.println("DELETE_EVENTS: "+deletes);
   }
  }finally{v.close().toCompletionStage().toCompletableFuture().get();}
 }
}
