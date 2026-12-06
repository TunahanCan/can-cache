import com.cancache.agent.codec.StringCodec;
import com.cancache.agent.core.CacheEngine;
import io.vertx.core.Vertx;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.concurrent.*;
public class CoreDeadlockRepro {
 public static void main(String[]args)throws Exception {
  var v=Vertx.vertx();
  try(var e=CacheEngine.builder(StringCodec.UTF8,StringCodec.UTF8).vertx(v).segments(2).maxCapacity(8).cleanerPollMillis(3600000).build()){
   e.set("a","1");e.set("b","2");
   var barrier=new CountDownLatch(2);
   e.onRemoval(key->{barrier.countDown();try{if(!barrier.await(3,TimeUnit.SECONDS))throw new AssertionError("timeout");}catch(InterruptedException ex){throw new RuntimeException(ex);}e.set(key.equals("a")?"b":"a","new");});
   var a=Thread.ofPlatform().daemon(true).name("review-delete-a").start(()->e.delete("a"));
   var b=Thread.ofPlatform().daemon(true).name("review-delete-b").start(()->e.delete("b"));
   barrier.await(3,TimeUnit.SECONDS);a.join(100);b.join(100);
   long[] deadlocked=ManagementFactory.getThreadMXBean().findDeadlockedThreads();
   System.out.println("REMOVAL_DEADLOCK: threadIds="+a.threadId()+","+b.threadId()+" detected="+Arrays.toString(deadlocked));
  }finally{v.close().toCompletionStage().toCompletableFuture().get(5,TimeUnit.SECONDS);}
 }
}
