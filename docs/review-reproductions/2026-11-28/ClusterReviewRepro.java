import com.cancache.agent.cluster.*;
import com.cancache.agent.codec.StringCodec;
import java.util.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

public class ClusterReviewRepro {
  static class Fake implements Node<String,String> {
    final String id; final Map<String,String> values=new HashMap<>(); boolean failApply;
    Fake(String id){this.id=id;}
    public String id(){return id;}
    public String get(String k){return values.get(k);}
    public boolean set(String k,String v,Duration t){values.put(k,v);return true;}
    public boolean apply(String k,String v,Duration t){if(failApply) throw new IllegalStateException("offline");return Node.super.apply(k,v,t);}
    public boolean delete(String k){return values.remove(k)!=null;}
    public boolean compareAndSwap(String k,String v,long c,Duration t){return false;}
    public void clear(){values.clear();}
  }
  public static void main(String[] args) {
    var ring=new ConsistentHashRing<Node<String,String>>(Arrays::hashCode,64);
    Fake a=new Fake("a"),b=new Fake("b"),c=new Fake("c");
    for(var node:List.of(a,b,c)) ring.addNode(node,node.id().getBytes(StandardCharsets.UTF_8));
    var hints=new HintedHandoffService(null);
    try(var cluster=new ClusterClient(ring,3,StringCodec.UTF8,hints,null,
       new ClusterClient.ReadRepairSettings(true,ReadRepairMode.FAST,false,QuorumPolicy.DEGRADED,1,4,0))) {
      b.failApply=true;
      System.out.println("set accepted="+cluster.set("key","before-flush",null)+" pending="+hints.pendingFor("b"));
      b.failApply=false;
      cluster.clear();
      System.out.println("after successful clear: "+a.values+" "+b.values+" "+c.values);
      hints.replay("b",b);
      System.out.println("after handoff replay, get(key)="+cluster.get("key"));
      System.out.println("all replicas now restored="+List.of(a,b,c).stream().allMatch(n->n.get("key")!=null));
    }
    var collisionRing=new ConsistentHashRing<Node<String,String>>(Arrays::hashCode,64);
    Fake first=new Fake("Aa"),second=new Fake("BB");
    collisionRing.addNode(first,first.id().getBytes(StandardCharsets.UTF_8));
    collisionRing.addNode(second,second.id().getBytes(StandardCharsets.UTF_8));
    System.out.println("after adding Aa and BB, ring nodes="+collisionRing.nodes().stream().map(Node::id).toList());
    collisionRing.removeNode(first,first.id().getBytes(StandardCharsets.UTF_8));
    System.out.println("after removing Aa, ring nodes="+collisionRing.nodes().stream().map(Node::id).toList());
  }
}
