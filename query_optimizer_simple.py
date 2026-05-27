# query_optimizer_simple.py
"""
Simple Query Optimizer - Healthcare Data Lake
Benchmarks flat vs partition-aware layout using pandas + pyarrow (no JVM required)
"""

import os
import time
import json
import random
import shutil
from datetime import datetime
import pandas as pd
import pyarrow.parquet as pq
import pyarrow as pa


class SimpleQueryOptimizer:
    def __init__(self, silver_path="data/silver_layer"):
        self.original_silver_path = silver_path
        self.flat_path = "data/silver_layer_flat"
        self.optimized_path = "data/silver_layer_optimized"
        self.silver_path = self.flat_path  # baseline uses flat layout
        self.results = {
            'baseline': {},
            'optimized': {},
            'improvement': {},
            'data_layout': {'before': {}, 'after': {}}
        }

    # ── Query generation ──────────────────────────────────────────────────────

    def generate_queries(self, count=100):
        queries = []

        # 60%: diagnosis label filters (the main optimization target)
        for i in range(int(count * 0.6)):
            label = random.choice(['PNEUMONIA', 'NORMAL'])
            queries.append({'id': i, 'type': 'diagnosis_filter', 'label': label})

        # 20%: file-size range lookups
        size_ranges = [(50000, 150000), (150000, 300000), (300000, 500000), (500000, 800000)]
        for i in range(int(count * 0.6), int(count * 0.8)):
            lo, hi = random.choice(size_ranges)
            queries.append({'id': i, 'type': 'patient_lookup', 'lo': lo, 'hi': hi})

        # 20%: aggregations
        for i in range(int(count * 0.8), count):
            queries.append({'id': i, 'type': 'aggregation'})

        return queries

    # ── Layout helpers ────────────────────────────────────────────────────────

    def _count_parquet_files(self, path):
        total, size = 0, 0
        for root, _, files in os.walk(path):
            for f in files:
                if f.endswith('.parquet'):
                    total += 1
                    size += os.path.getsize(os.path.join(root, f))
        return total, size

    def _prepare_flat_baseline(self):
        """Write a flat (non-partitioned) copy for the unoptimised baseline."""
        print("  Reading partitioned silver layer...")
        df = pq.read_table(self.original_silver_path).to_pandas()
        print(f"  Loaded {len(df):,} records")

        print("  Writing flat (unpartitioned) baseline...")
        os.makedirs(self.flat_path, exist_ok=True)
        # split into ~20 equal files to simulate a flat unoptimised dump
        chunk = max(1, len(df) // 20)
        for i, start in enumerate(range(0, len(df), chunk)):
            part = pa.Table.from_pandas(df.iloc[start:start + chunk], preserve_index=False)
            pq.write_table(part, f"{self.flat_path}/part-{i:04d}.parquet",
                           compression='snappy')
        print(f"  [OK] Flat baseline ready at: {self.flat_path}")

    def _write_optimised(self):
        """Write a partition-aware layout (optimised: sorted within each partition)."""
        print("  Reading silver layer...")
        df = pq.read_table(self.original_silver_path).to_pandas()
        df = df.sort_values(['label', 'length'])  # sort within partitions

        print("  Writing optimised partitioned layout...")
        if os.path.exists(self.optimized_path):
            shutil.rmtree(self.optimized_path)

        for label, group in df.groupby('label', observed=True):
            part_dir = os.path.join(self.optimized_path, f"label={label}")
            os.makedirs(part_dir, exist_ok=True)
            chunk = max(1, len(group) // 4)
            for i, start in enumerate(range(0, len(group), chunk)):
                part = pa.Table.from_pandas(group.iloc[start:start + chunk], preserve_index=False)
                pq.write_table(part, f"{part_dir}/part-{i:04d}.parquet", compression='snappy')

        print(f"  [OK] Optimised layout ready at: {self.optimized_path}")

    # ── Layout capture ────────────────────────────────────────────────────────

    def _read_all_parquet(self, path):
        """Read all parquet files under path using ParquetFile (no partition discovery)."""
        files = []
        for root, _, fs in os.walk(path):
            for f in fs:
                if f.endswith('.parquet'):
                    files.append(os.path.join(root, f))
        frames = [pq.ParquetFile(f).read().to_pandas() for f in sorted(files)]
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    def capture_data_layout(self, stage='before'):
        df = self._read_all_parquet(self.silver_path)
        num_files, size_bytes = self._count_parquet_files(self.silver_path)
        dist = df['label'].astype(str).value_counts().to_dict()

        layout = {
            'timestamp': datetime.now().isoformat(),
            'num_partitions': num_files,
            'total_records': len(df),
            'num_files': num_files,
            'size_mb': size_bytes / (1024 * 1024),
            'records_per_partition': len(df) / num_files if num_files else 0,
            'diagnosis_distribution': {str(k): int(v) for k, v in dist.items()}
        }
        self.results['data_layout'][stage] = layout
        return layout

    # ── Benchmark ─────────────────────────────────────────────────────────────

    def _execute_query(self, q):
        """Per-query disk read — simulates real data lake access (no pre-caching)."""
        t0 = time.time()

        if q['type'] == 'diagnosis_filter':
            if self.silver_path == self.optimized_path:
                # Partition pruning: read only the matching label subfolder
                part_dir = os.path.join(self.silver_path, f"label={q['label']}")
                df = self._read_all_parquet(part_dir if os.path.isdir(part_dir) else self.silver_path)
            else:
                # No pruning: read all files then filter
                df = self._read_all_parquet(self.silver_path)
                df = df[df['label'] == q['label']]
            rows = len(df)

        elif q['type'] == 'patient_lookup':
            df = self._read_all_parquet(self.silver_path)
            rows = len(df[(df['length'] >= q['lo']) & (df['length'] <= q['hi'])])

        else:  # aggregation
            df = self._read_all_parquet(self.silver_path)
            rows = len(df.groupby('label', observed=True).size())

        return rows, time.time() - t0

    def run_benchmark(self, queries):
        print(f"  Running {len(queries)} queries (per-query disk reads from {self.silver_path})...")

        times, detailed = [], []
        for i, q in enumerate(queries):
            rows, elapsed = self._execute_query(q)
            times.append(elapsed)
            detailed.append({
                'query_id': q['id'],
                'query_type': q['type'],
                'execution_time': elapsed,
                'rows_returned': rows
            })
            if (i + 1) % 20 == 0:
                print(f"    [OK] {i + 1}/{len(queries)} queries done")

        times_sorted = sorted(times)
        return {
            'avg_time':          sum(times) / len(times),
            'p50_time':          times_sorted[len(times) // 2],
            'p95_time':          times_sorted[int(len(times) * 0.95)],
            'min_time':          min(times),
            'max_time':          max(times),
            'total_time':        sum(times),
            'fast_queries_count': sum(1 for t in times if t < 0.1),
            'detailed_results':  detailed
        }

    # ── Improvement calc ──────────────────────────────────────────────────────

    def calculate_improvement(self):
        b, o = self.results['baseline'], self.results['optimized']
        self.results['improvement'] = {
            'speedup_factor':       b['avg_time'] / o['avg_time'] if o['avg_time'] > 0 else 1,
            'avg_improvement_pct':  (b['avg_time'] - o['avg_time']) / b['avg_time'] * 100 if b['avg_time'] > 0 else 0,
            'p95_improvement_pct':  (b['p95_time'] - o['p95_time']) / b['p95_time'] * 100 if b['p95_time'] > 0 else 0,
            'time_saved_seconds':   b['total_time'] - o['total_time'],
            'fast_queries_increase': o['fast_queries_count'] - b['fast_queries_count']
        }
        return self.results['improvement']

    # ── Output ────────────────────────────────────────────────────────────────

    def save_results(self):
        os.makedirs("data/optimization", exist_ok=True)
        out = "data/optimization/results.json"
        with open(out, 'w') as f:
            json.dump(self.results, f, indent=2)
        print(f"\n[OK] Results saved to: {out}")
        return out

    def print_summary(self):
        b, o, imp = self.results['baseline'], self.results['optimized'], self.results['improvement']
        bl, al = self.results['data_layout']['before'], self.results['data_layout']['after']
        print("\n" + "=" * 70)
        print("OPTIMIZATION RESULTS SUMMARY")
        print("=" * 70)
        print(f"\n PERFORMANCE:")
        print(f"  Before : {b['avg_time']:.4f}s average")
        print(f"  After  : {o['avg_time']:.4f}s average")
        print(f"  Speedup: {imp['speedup_factor']:.2f}x  ({imp['avg_improvement_pct']:.1f}% faster)")
        print(f"\n LATENCY (P95):")
        print(f"  Before : {b['p95_time']:.4f}s")
        print(f"  After  : {o['p95_time']:.4f}s  ({imp['p95_improvement_pct']:.1f}% faster)")
        print(f"\n FAST QUERIES (<0.1s):")
        print(f"  Before : {b['fast_queries_count']}")
        print(f"  After  : {o['fast_queries_count']}  (+{imp['fast_queries_increase']})")
        print(f"\n DATA LAYOUT:")
        print(f"  Files  : {bl['num_files']} -> {al['num_files']}")
        print(f"  Size   : {bl['size_mb']:.1f}MB -> {al['size_mb']:.1f}MB")
        print("=" * 70 + "\n")

    # ── Main workflow ─────────────────────────────────────────────────────────

    def run(self):
        print("\n" + "=" * 70)
        print("QUERY OPTIMIZATION WORKFLOW  (pandas/pyarrow - no JVM)")
        print("=" * 70 + "\n")

        print("Step 1: Generating test queries...")
        queries = self.generate_queries(100)
        print(f"  [OK] {len(queries)} queries generated\n")

        print("Step 2: Preparing flat (unoptimised) baseline data...")
        self._prepare_flat_baseline()
        self.silver_path = self.flat_path
        print()

        print("Step 3: Capturing baseline data layout...")
        self.capture_data_layout('before')
        print("  [OK] Done\n")

        print("Step 4: Running baseline benchmark...")
        self.results['baseline'] = self.run_benchmark(queries)
        print(f"  [OK] Baseline avg: {self.results['baseline']['avg_time']:.4f}s\n")

        print("Step 5: Applying optimisation (partition-aware sorted layout)...")
        self._write_optimised()
        self.silver_path = self.optimized_path
        print()

        print("Step 6: Capturing optimised data layout...")
        self.capture_data_layout('after')
        print("  [OK] Done\n")

        print("Step 7: Running optimised benchmark...")
        self.results['optimized'] = self.run_benchmark(queries)
        print(f"  [OK] Optimised avg: {self.results['optimized']['avg_time']:.4f}s\n")

        print("Step 8: Calculating improvements...")
        self.calculate_improvement()
        print("  [OK] Done\n")

        self.save_results()
        self.print_summary()
        return self.results


if __name__ == "__main__":
    optimizer = SimpleQueryOptimizer()
    optimizer.run()
