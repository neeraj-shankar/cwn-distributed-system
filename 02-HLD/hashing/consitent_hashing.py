import bisect
import hashlib

class ConsistentHashRing:

    def __init__(self, nodes=None, virtual_nodes=100):
        """
        :param nodes: List of initial nodes (server names/IPs)
        :param virtual_nodes: Number of virtual nodes per physical node
        """

        self.virtaul_nodes = virtual_nodes
        self.ring = {}
        self.sorted_keys = []

        if nodes:
            for node in nodes:
                self.add_node(node)

    def _hash(self, key):
        """Returns an integer hash for a given string."""
        hashed = int(hashlib.md5(key.encode('utf-8')).hexdigest(), 16)
        # print(f"Key: {key}, Hash: {hashed}")
        return hashed
    
    def add_node(self, node):
        """Adds a node to the ring with multiple virtual spots."""

        for i in range(self.virtaul_nodes):
            # Create a unique name for each virtual node
            vnode_name = f"{node}{i}"
            h = self._hash(vnode_name)
            print(f"Virtual Node: {vnode_name} Hash Value: {h}")
            self.ring[h] = node
            bisect.insort(self.sorted_keys, h)

        print(f"Sorted Keys: {self.sorted_keys}")
        print(f"================================== Mapping ==============================")
        print(self.ring)

    def remove_node(self, node):
        """Removes all virtual nodes for a physical node."""

        for i in range(self.virtaul_nodes):
            vnode_name = f"{node}{i}"
            h = self._hash(vnode_name)
            del self.ring[h]
            self.sorted_keys.remove(h)

    def get_node(self, data_key):
        """Finds the 'first' node clockwise from the data_key's hash."""
        if not self.ring:
            return None
        
        h = self._hash(data_key)
        # Find the index where 'h' would be inserted (binary search)
        idx = bisect.bisect_right(self.sorted_keys, h)

        # If idx is at the end, wrap around to the first node (index 0)
        if idx == len(self.sorted_keys):
            idx = 0

        return self.ring[self.sorted_keys[idx]]
    

# --- Example Usage ---
servers = ["Server_A", "Server_B", "Server_C"]
ch = ConsistentHashRing(servers, virtual_nodes=5)

# 1. Map some keys
keys = ["user_101", "image_44", "order_99", "session_01"]
print("Initial Mapping:")
for k in keys:
    print(f"Key '{k}' is mapped to: {ch.get_node(k)}")

# 2. Simulate Server_B crashing
print("\n--- Server_B goes down ---")
ch.remove_node("Server_B")

for k in keys:
    print(f"Key '{k}' is now mapped to: {ch.get_node(k)}")