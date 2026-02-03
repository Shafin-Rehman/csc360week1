#!/usr/bin/env python3
"""
primary_node.py

Primary coordinator that:
1) Maintains an in-memory registry of secondary nodes (registered by secondary_node.py)
2) Distributes prime-range computation requests to registered secondary nodes
3) Aggregates results in memory and returns a final result (count or list sample)

Endpoints
---------
GET  /health
GET  /nodes
POST /register
POST /compute
"""

from __future__ import annotations

import argparse
import json
import socket
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse


class Registry:
    def __init__(self, ttl_s: int = 3600):
        self.ttl_s = ttl_s
        self.lock = threading.Lock()
        self.nodes: Dict[str, Dict[str, Any]] = {}

    def upsert(self, node: Dict[str, Any]) -> Dict[str, Any]:
        node_id = str(node["node_id"])
        now = time.time()
        record = {
            "node_id": node_id,
            "host": str(node["host"]),
            "port": int(node["port"]),
            "cpu_count": int(node.get("cpu_count", 1)),
            "last_seen": float(node.get("ts", now)),
            "registered_at": now,
        }
        with self.lock:
            if node_id in self.nodes:
                record["registered_at"] = self.nodes[node_id].get("registered_at", now)
            self.nodes[node_id] = record
            return record

    def active_nodes(self) -> List[Dict[str, Any]]:
        now = time.time()
        with self.lock:
            stale = [nid for nid, rec in self.nodes.items() if (now - float(rec.get("last_seen", 0))) > self.ttl_s]
            for nid in stale:
                del self.nodes[nid]
            return list(self.nodes.values())


REGISTRY = Registry(ttl_s=120)


def _post_json(url: str, payload: Dict[str, Any], timeout_s: int = 60) -> Dict[str, Any]:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, method="POST")
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:
        return json.loads(resp.read().decode("utf-8"))


def split_into_slices(low: int, high: int, n: int) -> List[Tuple[int, int]]:
    if n <= 0:
        return []
    total = high - low
    base = total // n
    rem = total % n
    out = []
    start = low
    for i in range(n):
        size = base + (1 if i < rem else 0)
        end = start + size
        if start < end:
            out.append((start, end))
        start = end
    return out


def distributed_compute(payload: Dict[str, Any]) -> Dict[str, Any]:
    low = int(payload["low"])
    high = int(payload["high"])
    if high <= low:
        raise ValueError("high must be > low")

    mode = str(payload.get("mode", "count"))
    if mode not in ("count", "list"):
        raise ValueError("mode must be 'count' or 'list'")
    
    sec_exec = str(payload.get("secondary_exec", "processes"))
    if sec_exec not in ("single", "threads", "processes"):
        raise ValueError("secondary_exec must be single|threads|processes")

    sec_workers = payload.get("secondary_workers", None)
    if sec_workers is not None:
        sec_workers = int(sec_workers)

    max_return_primes = int(payload.get("max_return_primes", 5000))
    include_per_node = bool(payload.get("include_per_node", False))

    nodes = REGISTRY.active_nodes()
    if not nodes:
        raise ValueError("no active secondary nodes registered")
    
    chunk = int(payload.get("chunk", 500_000))

    nodes_sorted = sorted(nodes, key=lambda n: n["node_id"])
    slices = split_into_slices(low, high, len(nodes_sorted))
    nodes_sorted = nodes_sorted[:len(slices)]

    t0 = time.perf_counter()

    # Timeout for node calls (configurable, default 60s per slice)
    node_timeout_s = int(payload.get("node_timeout_s", 60))
    
    def call_node(node: Dict[str, Any], sl: Tuple[int, int], timeout_s: int = 3600) -> Optional[Dict[str, Any]]:
        """
        Call a secondary node to compute primes for a slice.
        Returns result dict on success, None on failure.
        Handles crash faults (connection errors) and omission faults (timeouts, errors).
        """
        host = node["host"]
        port = node["port"]
        node_id = node["node_id"]
        url = f"http://{host}:{port}/compute"
        req = {
            "low": sl[0],
            "high": sl[1],
            "mode": mode,
            "chunk": chunk,
            "exec": sec_exec,
            "workers": sec_workers,
            "max_return_primes": max_return_primes if mode == "list" else 0,
            "include_per_chunk": False,
        }
        req = {k: v for k, v in req.items() if v is not None}

        t_call0 = time.perf_counter()
        try:
            resp = _post_json(url, req, timeout_s=timeout_s)
            t_call1 = time.perf_counter()

            if not resp.get("ok"):
                error_msg = resp.get("error", "unknown error")
                print(f"[primary_node] Node {node_id} returned error: {error_msg}", flush=True)
                return None
            
            node_elapsed_s = float(resp.get("elapsed_seconds", 0.0))
            print(f"[primary_node] Node {node_id} completed slice [{sl[0]}, {sl[1]}) in {node_elapsed_s:.3f}s", flush=True)

            return {
                "node_id": node_id,
                "node": {"host": host, "port": port, "cpu_count": node.get("cpu_count", 1)},
                "slice": list(sl),
                "round_trip_s": t_call1 - t_call0,
                "node_elapsed_s": node_elapsed_s,
                "node_sum_chunk_s": float(resp.get("sum_chunk_compute_seconds", 0.0)),
                "total_primes": int(resp.get("total_primes", 0)),
                "max_prime": int(resp.get("max_prime", -1)),
                "primes": resp.get("primes", None),
                "primes_truncated": bool(resp.get("primes_truncated", False)),
                "success": True,
            }
        except (urllib.error.URLError, socket.timeout, TimeoutError) as e:
            # Omission fault: timeout or connection error
            t_call1 = time.perf_counter()
            error_type = "timeout" if isinstance(e, (socket.timeout, TimeoutError)) else "connection_error"
            print(f"[primary_node] Node {node_id} failed ({error_type}): {e}", flush=True)
            return None
        except Exception as e:
            # Crash fault or other unexpected error
            t_call1 = time.perf_counter()
            print(f"[primary_node] Node {node_id} crashed or error: {e}", flush=True)
            return None

    # Fault-tolerant distributed computation with retry logic
    per_node_results: List[Dict[str, Any]] = []
    failed_nodes: set[str] = set()  # Track nodes that have failed
    failed_slices: List[Tuple[Tuple[int, int], str]] = []  # Track (slice, failed_node_id) pairs
    
    # First round: assign slices to initial nodes
    print(f"[primary_node] Starting computation with {len(nodes_sorted)} nodes for {len(slices)} slices", flush=True)
    
    with ThreadPoolExecutor(max_workers=min(32, len(nodes_sorted))) as ex:
        futs = {ex.submit(call_node, node, sl, node_timeout_s): (node, sl) 
                for node, sl in zip(nodes_sorted, slices)}
        for f in as_completed(futs):
            node, sl = futs[f]
            result = f.result()
            if result is None:
                # Node failed - track it and the slice
                failed_nodes.add(node["node_id"])
                failed_slices.append((sl, node["node_id"]))
                print(f"[primary_node] Slice [{sl[0]}, {sl[1]}) failed on node {node['node_id']}, will retry", flush=True)
            else:
                per_node_results.append(result)
    
    # Retry failed slices with backup nodes (graceful degradation)
    max_retries = 2  # Maximum number of retry attempts per slice
    retry_round = 0
    
    while failed_slices and retry_round < max_retries:
        retry_round += 1
        print(f"[primary_node] Retry round {retry_round}: {len(failed_slices)} slices need retry", flush=True)
        
        # Get available backup nodes (not in failed_nodes and not already used successfully)
        used_node_ids = {r["node_id"] for r in per_node_results}
        available_nodes = [n for n in nodes_sorted 
                          if n["node_id"] not in failed_nodes and n["node_id"] not in used_node_ids]
        
        if not available_nodes:
            # Get all active nodes again (they might have recovered)
            current_nodes = REGISTRY.active_nodes()
            available_nodes = [n for n in sorted(current_nodes, key=lambda n: n["node_id"])
                             if n["node_id"] not in failed_nodes]
        
        if not available_nodes:
            print(f"[primary_node] No available nodes for retry, {len(failed_slices)} slices will remain failed", flush=True)
            break
        
        # Retry failed slices with available nodes (round-robin assignment)
        slices_to_retry = failed_slices.copy()
        failed_slices.clear()
        
        # Distribute retry slices across available nodes
        retry_assignments = []
        for i, (sl, _) in enumerate(slices_to_retry):
            backup_node = available_nodes[i % len(available_nodes)]
            retry_assignments.append((backup_node, sl))
        
        with ThreadPoolExecutor(max_workers=min(32, len(retry_assignments))) as ex:
            futs = {ex.submit(call_node, node, sl, node_timeout_s): (node, sl)
                    for node, sl in retry_assignments}
            for f in as_completed(futs):
                node, sl = futs[f]
                result = f.result()
                if result is None:
                    # Retry also failed
                    failed_nodes.add(node["node_id"])
                    failed_slices.append((sl, node["node_id"]))
                    print(f"[primary_node] Retry of slice [{sl[0]}, {sl[1]}) failed on node {node['node_id']}", flush=True)
                else:
                    per_node_results.append(result)
                    print(f"[primary_node] Retry succeeded for slice [{sl[0]}, {sl[1]}) on node {node['node_id']}", flush=True)

    per_node_results.sort(key=lambda r: r["slice"][0])

    # Aggregate successful results
    total_primes = 0
    primes_sample: List[int] = []
    primes_truncated = False
    max_prime = -1
    
    successful_slices = set()
    for r in per_node_results:
        successful_slices.add(tuple(r["slice"]))
        total_primes += int(r["total_primes"])
        max_prime = max(max_prime, int(r["max_prime"]))
        if mode == "list" and r.get("primes") is not None:
            ps = list(r["primes"])
            if len(primes_sample) < max_return_primes:
                remaining = max_return_primes - len(primes_sample)
                primes_sample.extend(ps[:remaining])
                if len(ps) > remaining:
                    primes_truncated = True
            else:
                primes_truncated = True
            if r.get("primes_truncated"):
                primes_truncated = True

    # Track permanently failed slices
    permanently_failed_slices = [sl for sl, _ in failed_slices]
    failed_slice_ranges = [list(sl) for sl in permanently_failed_slices]
    
    t1 = time.perf_counter()

    # Determine if computation was successful (all slices completed or partial success is acceptable)
    computation_ok = len(permanently_failed_slices) == 0 or len(per_node_results) > 0
    
    resp: Dict[str, Any] = {
        "ok": computation_ok,
        "mode": mode,
        "range": [low, high],
        "nodes_used": len(set(r["node_id"] for r in per_node_results)),
        "nodes_total": len(nodes_sorted),
        "secondary_exec": sec_exec,
        "secondary_workers": sec_workers,
        "chunk": chunk,
        "total_primes": total_primes,
        "max_prime": max_prime,
        "elapsed_seconds": t1 - t0,
        "sum_node_compute_seconds": sum(float(r["node_elapsed_s"]) for r in per_node_results),
        "sum_node_round_trip_seconds": sum(float(r["round_trip_s"]) for r in per_node_results),
        # Failure tracking information
        "failed_nodes": list(failed_nodes),
        "failed_nodes_count": len(failed_nodes),
        "failed_slices": failed_slice_ranges,
        "failed_slices_count": len(permanently_failed_slices),
        "successful_slices_count": len(per_node_results),
        "retry_rounds": retry_round,
    }

    if mode == "list":
        resp["primes"] = primes_sample
        resp["primes_truncated"] = primes_truncated
        resp["max_return_primes"] = max_return_primes

    if include_per_node:
        resp["per_node"] = per_node_results

    return resp


class Handler(BaseHTTPRequestHandler):
    server_version = "PrimaryPrimeCoordinator/1.0"

    def _send_json(self, obj: Dict[str, Any], code: int = 200) -> None:
        data = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/health":
            return self._send_json({"ok": True, "status": "healthy"})
        if parsed.path == "/nodes":
            nodes = REGISTRY.active_nodes()
            nodes.sort(key=lambda n: n["node_id"])
            return self._send_json({"ok": True, "nodes": nodes, "ttl_s": REGISTRY.ttl_s})
        return self._send_json({"ok": False, "error": "not found"}, code=404)

    def do_POST(self):
        parsed = urlparse(self.path)
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except Exception:
            return self._send_json({"ok": False, "error": "invalid content-length"}, code=400)

        body = self.rfile.read(length) if length > 0 else b"{}"
        try:
            payload = json.loads(body.decode("utf-8") or "{}")
        except Exception as e:
            return self._send_json({"ok": False, "error": f"bad json: {e}"}, code=400)

        if parsed.path == "/register":
            for k in ("node_id", "host", "port"):
                if k not in payload:
                    return self._send_json({"ok": False, "error": f"missing field: {k}"}, code=400)
            rec = REGISTRY.upsert(payload)
            print(f"[primary_node] Added node: {payload} to registry")
            return self._send_json({"ok": True, "node": rec})

        if parsed.path == "/compute":
            try:
                for k in ("low", "high"):
                    if k not in payload:
                        raise ValueError(f"missing field: {k}")
                resp = distributed_compute(payload)
                # Return 200 even if some slices failed (partial success)
                # The "ok" field in response indicates if computation completed
                return self._send_json(resp, code=200)
            except Exception as e:
                return self._send_json({"ok": False, "error": str(e)}, code=400)

        return self._send_json({"ok": False, "error": "not found"}, code=404)

    def log_message(self, fmt, *args):
        return


def main() -> None:
    ap = argparse.ArgumentParser(description="Primary coordinator for distributed prime computation.")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9200)
    ap.add_argument("--ttl", type=int, default=3600, help="Seconds to keep node registrations alive (default 3600).")
    args = ap.parse_args()

    global REGISTRY
    REGISTRY = Registry(ttl_s=max(10, int(args.ttl)))

    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"[primary_node] listening on http://{args.host}:{args.port}")
    print("  GET  /health")
    print("  GET  /nodes")
    print("  POST /register")
    print("  POST /compute")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\n[primary_node] KeyboardInterrupt received; shutting down gracefully...", flush=True)
        httpd.shutdown()
    finally:
        httpd.server_close()
        print("[primary_node] server stopped.")


if __name__ == "__main__":
    main()
