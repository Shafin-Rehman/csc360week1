# Testing Failure Handling in Distributed Prime Computation

This guide explains how to test the fault-tolerant failure handling implementation in `primary_node.py`.

## Overview

The system now handles:
- **Crash faults**: Nodes that stop responding or crash
- **Omission faults**: Timeouts and missing responses
- **Graceful degradation**: Continues with remaining healthy nodes
- **Automatic retry**: Failed slices are retried with backup nodes

## Prerequisites

- Python 3.7+
- All files in `week01/` directory

## Test Setup

### Terminal 1: Start Primary Node

```bash
cd spring2026/week01
python3 primary_node.py --host 127.0.0.1 --port 9200 --ttl 120
```

Expected output:
```
[primary_node] listening on http://127.0.0.1:9200
  GET  /health
  GET  /nodes
  POST /register
  POST /compute
```

### Terminal 2: Start Secondary Node 1

```bash
cd spring2026/week01
python3 secondary_node.py --host 127.0.0.1 --port 9100 --node-id node1 --primary http://127.0.0.1:9200
```

### Terminal 3: Start Secondary Node 2

```bash
cd spring2026/week01
python3 secondary_node.py --host 127.0.0.1 --port 9101 --node-id node2 --primary http://127.0.0.1:9200
```

### Terminal 4: Start Secondary Node 3

```bash
cd spring2026/week01
python3 secondary_node.py --host 127.0.0.1 --port 9102 --node-id node3 --primary http://127.0.0.1:9200
```

### Terminal 5: Start Secondary Node 4

```bash
cd spring2026/week01
python3 secondary_node.py --host 127.0.0.1 --port 9103 --node-id node4 --primary http://127.0.0.1:9200
```

## Test Scenarios

### Test 1: Normal Operation (All Nodes Healthy)

Run the client with all nodes running:

```bash
cd spring2026/week01
python3 primes_cli.py --low 0 --high 1000000 --exec distributed --time --mode count --primary http://127.0.0.1:9200 --include-per-node
```

**Expected behavior:**
- All nodes complete successfully
- Response includes `"ok": true`
- `failed_nodes_count: 0`
- `failed_slices_count: 0`
- All slices completed

**Sample output:**
```
5761455
Elapsed seconds: 2.345678  (exec=distributed, nodes_used=4, secondary_exec=processes, chunk=500000)
Per-node summary:
    node1 slice=[0, 250000] primes=22044 node_elapsed=0.523s round_trip=0.525s
    node2 slice=[250000, 500000] primes=20779 node_elapsed=0.498s round_trip=0.501s
    node3 slice=[500000, 750000] primes=20273 node_elapsed=0.512s round_trip=0.515s
    node4 slice=[750000, 1000000] primes=19866 node_elapsed=0.507s round_trip=0.510s
```

### Test 2: Single Node Failure (Crash Fault)

1. Start all nodes (as above)
2. **Kill one secondary node** (e.g., node2) by pressing `Ctrl+C` in its terminal
3. Wait 2-3 seconds for the primary to detect the failure
4. Run the client:

```bash
python3 primes_cli.py --low 0 --high 1000000 --exec distributed --time --mode count --primary http://127.0.0.1:9200 --include-per-node
```

**Expected behavior:**
- Primary detects node2 failure (timeout or connection error)
- Failed slice is retried with a backup node (node1, node3, or node4)
- Response includes:
  - `"ok": true` (partial success is acceptable)
  - `"failed_nodes": ["node2"]`
  - `"failed_nodes_count": 1`
  - `"retry_rounds": 1` or `2`
  - All slices eventually complete

**Check primary node logs:**
```
[primary_node] Starting computation with 4 nodes for 4 slices
[primary_node] Node node2 failed (connection_error): ...
[primary_node] Slice [250000, 500000) failed on node node2, will retry
[primary_node] Retry round 1: 1 slices need retry
[primary_node] Retry succeeded for slice [250000, 500000) on node node1
```

### Test 3: Multiple Node Failures

1. Start all 4 nodes
2. **Kill 2 nodes** (e.g., node2 and node3)
3. Run the client:

```bash
python3 primes_cli.py --low 0 --high 1000000 --exec distributed --time --mode count --primary http://127.0.0.1:9200
```

**Expected behavior:**
- Primary detects both failures
- Failed slices are retried with remaining healthy nodes (node1, node4)
- System continues with graceful degradation
- Response shows 2 failed nodes but computation completes

### Test 4: All Nodes Fail (Extreme Case)

1. Start all 4 nodes
2. **Kill all secondary nodes**
3. Run the client:

```bash
python3 primes_cli.py --low 0 --high 1000000 --exec distributed --time --mode count --primary http://127.0.0.1:9200
```

**Expected behavior:**
- All nodes fail
- Retry attempts fail
- Response includes:
  - `"ok": false` (no slices completed)
  - `"failed_nodes_count": 4`
  - `"failed_slices_count": 4`
  - `"successful_slices_count": 0`

### Test 5: Node Timeout Detection

1. Start all nodes
2. Run a computation with a **very short timeout**:

```bash
python3 primes_cli.py --low 0 --high 10000000 --exec distributed --time --mode count --primary http://127.0.0.1:9200
```

Note: The default timeout is 60 seconds. To test timeout detection, you can modify the code temporarily or use a very large range that takes longer than 60 seconds.

**Expected behavior:**
- Nodes that take too long will timeout
- Failed slices are retried with backup nodes
- System continues with nodes that respond in time

### Test 6: Node Recovery

1. Start 3 nodes (node1, node2, node3)
2. Run a computation
3. **Kill node2** during computation
4. **Restart node2** before the next computation
5. Run another computation

**Expected behavior:**
- First computation: node2 fails, retry succeeds with backup
- Second computation: node2 is available again and can be used

### Test 7: Check Node Registry

While the primary node is running, check which nodes are registered:

```bash
curl http://127.0.0.1:9200/nodes
```

Or use Python:
```python
import urllib.request
import json
resp = urllib.request.urlopen("http://127.0.0.1:9200/nodes")
data = json.loads(resp.read().decode())
print(json.dumps(data, indent=2))
```

**Expected output:**
```json
{
  "ok": true,
  "nodes": [
    {
      "node_id": "node1",
      "host": "127.0.0.1",
      "port": 9100,
      "cpu_count": 8,
      "last_seen": 1234567890.123,
      "registered_at": 1234567890.000
    },
    ...
  ],
  "ttl_s": 120
}
```

## Understanding the Response

The response from `/compute` now includes failure tracking fields:

```json
{
  "ok": true,
  "mode": "count",
  "range": [0, 1000000],
  "nodes_used": 3,
  "nodes_total": 4,
  "total_primes": 5761455,
  "failed_nodes": ["node2"],
  "failed_nodes_count": 1,
  "failed_slices": [],
  "failed_slices_count": 0,
  "successful_slices_count": 4,
  "retry_rounds": 1,
  "elapsed_seconds": 2.456,
  ...
}
```

### Response Fields Explained:

- **`ok`**: `true` if computation completed (all or partial), `false` if no slices completed
- **`nodes_used`**: Number of unique nodes that successfully completed work
- **`nodes_total`**: Total number of nodes initially assigned
- **`failed_nodes`**: List of node IDs that failed
- **`failed_nodes_count`**: Number of failed nodes
- **`failed_slices`**: List of slice ranges that permanently failed (after retries)
- **`failed_slices_count`**: Number of permanently failed slices
- **`successful_slices_count`**: Number of successfully completed slices
- **`retry_rounds`**: Number of retry rounds executed (0, 1, or 2)

## Troubleshooting

### Issue: "no active secondary nodes registered"

**Solution:** Make sure secondary nodes are running and have registered with the primary. Check that:
- Secondary nodes are started with `--primary http://127.0.0.1:9200`
- Primary node is running
- Network connectivity is working

### Issue: All nodes fail immediately

**Solution:** Check:
- Are secondary nodes actually running?
- Are the ports correct (9100, 9101, etc.)?
- Is there a firewall blocking connections?

### Issue: Timeouts are too short/long

**Solution:** The timeout is configurable via the `node_timeout_s` parameter in the payload (default 60 seconds). You can modify the code to adjust this or add it as a client parameter.

## Advanced Testing

### Test with Different Ranges

```bash
# Small range (fast)
python3 primes_cli.py --low 0 --high 100000 --exec distributed --time --mode count --primary http://127.0.0.1:9200

# Medium range
python3 primes_cli.py --low 0 --high 10000000 --exec distributed --time --mode count --primary http://127.0.0.1:9200

# Large range (may trigger timeouts)
python3 primes_cli.py --low 0 --high 100000000 --exec distributed --time --mode count --primary http://127.0.0.1:9200
```

### Test List Mode

```bash
python3 primes_cli.py --low 0 --high 10000 --exec distributed --time --mode list --primary http://127.0.0.1:9200 --max-print 100
```

### Monitor Primary Node Logs

Watch the primary node terminal for detailed failure and retry information:
- Node completion messages
- Failure detection messages
- Retry round information
- Success/failure of retries

## Success Criteria

Your implementation is working correctly if:

1. ✅ System continues operating when 1-2 nodes fail
2. ✅ Failed slices are automatically retried with backup nodes
3. ✅ Response includes accurate failure tracking information
4. ✅ Partial results are returned even if some nodes fail
5. ✅ System gracefully handles all nodes failing (returns error, doesn't crash)
6. ✅ Timeouts are detected and handled appropriately
7. ✅ Failed nodes are tracked and avoided in retries

## Notes

- The TTL (Time To Live) for node registrations is 120 seconds by default
- Nodes send heartbeats every 3600 seconds (1 hour) by default
- Retry mechanism attempts up to 2 retry rounds per failed slice
- The system uses round-robin assignment for retry slices
- All failure information is logged to help with debugging

