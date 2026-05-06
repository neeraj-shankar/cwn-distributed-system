Here are your cleaned-up notes from the Jan 18 lecture! Here's a quick orientation to what's covered:

**Section 1 — CAP Theorem** lays the foundation: any distributed system can only guarantee 2 of 3 properties (Consistency, Availability, Partition Tolerance), with examples of when each combination makes sense.

**Section 2 — Consistency types** breaks down the spectrum from strong consistency (banking) → eventual consistency (Google profile pics) → never consistent (a design flaw).

**Section 3 — PACELC** extends CAP: even without a failure, you're always trading off latency vs consistency during normal operation.

**Section 4 — Sharding** covers splitting data across machines to scale, plus the hot shard problem and why read:write ratio shapes your architecture.

**Section 5 — Master-Slave** explains how one master handles all writes and replicates to slaves for reads, including the binlog mechanism and the replication lag trade-off.

The **Quick Design Checklist** at the bottom is the most practical takeaway — those four questions will guide almost any system design decision you face in interviews!