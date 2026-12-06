import com.cancache.agent.cluster.*;
import com.cancache.agent.codec.StringCodec;
import java.util.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/** Simulates membership pruning by removing ring entries; does not simulate a network partition. */
public class StrictQuorumRepro {
    static final class MemoryNode implements Node<String, String> {
        final String id;
        final Map<String, String> values = new HashMap<>();
        MemoryNode(String id) { this.id = id; }
        public String id() { return id; }
        public String get(String key) { return values.get(key); }
        public boolean set(String key, String value, Duration ttl) { values.put(key, value); return true; }
        public boolean delete(String key) { return values.remove(key) != null; }
        public boolean compareAndSwap(String key, String value, long expectedCas, Duration ttl) { return false; }
        public void clear() { values.clear(); }
    }

    public static void main(String[] args) {
        var ring = new ConsistentHashRing<Node<String, String>>(Arrays::hashCode, 64);
        var a = new MemoryNode("a");
        var b = new MemoryNode("b");
        var c = new MemoryNode("c");
        for (var node : List.of(a, b, c)) {
            ring.addNode(node, node.id().getBytes(StandardCharsets.UTF_8));
        }
        var settings = new ClusterClient.ReadRepairSettings(
                true, ReadRepairMode.QUORUM, false, QuorumPolicy.STRICT, 1, 4, 0);
        try (var client = new ClusterClient(ring, 3, StringCodec.UTF8,
                new HintedHandoffService(null), null, settings)) {
            System.out.println("configured replicationFactor=3 mode=" + settings.mode()
                    + " policy=" + settings.quorumPolicy());
            System.out.println("before pruning ring=" + ring.nodes().stream().map(Node::id).toList());
            System.out.println("before pruning set=" + client.set("before", "three-node-value", null)
                    + " get=" + client.get("before"));

            ring.removeNode(b, b.id().getBytes(StandardCharsets.UTF_8));
            ring.removeNode(c, c.id().getBytes(StandardCharsets.UTF_8));
            System.out.println("after pruning ring=" + ring.nodes().stream().map(Node::id).toList());
            boolean admitted = client.set("after", "single-node-value", null);
            String read = client.get("after");
            System.out.println("after pruning set=" + admitted + " get=" + read);
            System.out.println("new key stored on remaining node=" + a.values.containsKey("after")
                    + " removed nodes contain new key="
                    + (b.values.containsKey("after") || c.values.containsKey("after")));
            if (!admitted || !"single-node-value".equals(read)) {
                throw new AssertionError("Expected current implementation to accept/read with one ring member");
            }
        }
    }
}
