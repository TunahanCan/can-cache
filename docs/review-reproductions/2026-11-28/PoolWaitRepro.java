import com.cancache.agent.cluster.coordination.RemoteNode;
import io.vertx.core.Vertx;
import java.net.*;
import java.io.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
public class PoolWaitRepro {
  public static void main(String[] args)throws Exception {
    var vertx=Vertx.vertx();var accepted=new AtomicInteger();
    try(var server=new ServerSocket(0, 50, InetAddress.getLoopbackAddress());var remote=new RemoteNode("remote","127.0.0.1",server.getLocalPort(),100,vertx,1,4);var executor=Executors.newVirtualThreadPerTaskExecutor()) {
      var requestSeen=new CountDownLatch(1);var dropFirst=new CountDownLatch(1);
      var peer=Thread.startVirtualThread(()->{
        try {
          while(!server.isClosed())try(var socket=server.accept()) {
            int number=accepted.incrementAndGet();var in=new DataInputStream(socket.getInputStream());
            if(in.read()!='G')throw new AssertionError();in.readNBytes(in.readInt());
            if(number==1){requestSeen.countDown();dropFirst.await();}else{socket.getOutputStream().write('M');socket.getOutputStream().flush();}
          }
        }catch(Exception ignored){}
      });
      var first=executor.submit(()->remote.get("first"));requestSeen.await(5,TimeUnit.SECONDS);
      long started=System.nanoTime();var second=executor.submit(()->remote.get("second"));
      // Give the second borrower time to enter the pool wait while the first socket is held.
      Thread.sleep(250);dropFirst.countDown();
      try{first.get();}catch(ExecutionException expected){}
      try{System.out.println("second result="+second.get());}catch(ExecutionException failure){System.out.println("second failed="+failure.getCause().getMessage());}
      System.out.println("second elapsedMillis="+TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-started)+" acceptedConnections="+accepted.get());
      server.close();peer.join(1000);
    }finally {vertx.close().toCompletionStage().toCompletableFuture().join();}
  }
}
