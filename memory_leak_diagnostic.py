#!/usr/bin/env python3
"""
Memory leak diagnostic tool for DBOS scheduled workflows.
Run this to identify what objects are accumulating in memory.
"""

import gc
import sys
import tracemalloc
from collections import Counter
from datetime import datetime
import psutil
import os

def get_memory_info():
    """Get current memory usage in MB."""
    process = psutil.Process(os.getpid())
    return process.memory_info().rss / 1024 / 1024

def analyze_objects(limit=30):
    """Analyze top objects by count."""
    gc.collect()
    objects = gc.get_objects()
    type_counts = Counter(type(o).__name__ for o in objects)

    print("\n=== Top object types by count ===")
    for typ, count in type_counts.most_common(limit):
        print(f"{typ}: {count}")

    return type_counts

def find_referrers(obj_type, limit=5):
    """Find what's referring to objects of a given type."""
    gc.collect()
    objects = gc.get_objects()
    matching = [o for o in objects if type(o).__name__ == obj_type]

    print(f"\n=== {len(matching)} objects of type '{obj_type}' ===")

    for i, obj in enumerate(matching[:limit]):
        referrers = gc.get_referrers(obj)
        print(f"\nObject {i}: {repr(obj)[:100]}")
        for ref in referrers[:3]:
            ref_type = type(ref).__name__
            if ref_type == 'frame':
                print(f"  - Referenced by: {ref_type} (in function)")
            else:
                print(f"  - Referenced by: {ref_type}")

def monitor_memory():
    """Monitor memory over time."""
    print("Starting memory monitoring...")
    print("Baseline memory: {:.2f} MB".format(get_memory_info()))

    # Print memory and object stats every 30 seconds
    import time
    for i in range(10):  # Run for 5 minutes
        time.sleep(30)
        mem = get_memory_info()
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Memory: {mem:.2f} MB")

        if i % 2 == 0:  # Every 60 seconds
            gc.collect()
            print(f"  After GC: {get_memory_info():.2f} MB")

def inspect_dbos_structures():
    """Inspect DBOS-specific structures for accumulation."""
    print("\n=== DBOS Structure Analysis ===")

    try:
        from dbos._dbos import _get_dbos_instance
        dbos = _get_dbos_instance()

        if dbos is not None and hasattr(dbos, '_sys_db'):
            sys_db = dbos._sys_db

            # Check condition maps
            if hasattr(sys_db, 'notifications_map'):
                map_size = len(sys_db.notifications_map._dict)
                print(f"notifications_map size: {map_size}")
                if map_size > 0:
                    print(f"  Keys: {list(sys_db.notifications_map._dict.keys())[:5]}")

            if hasattr(sys_db, 'workflow_events_map'):
                map_size = len(sys_db.workflow_events_map._dict)
                print(f"workflow_events_map size: {map_size}")
                if map_size > 0:
                    print(f"  Keys: {list(sys_db.workflow_events_map._dict.keys())[:5]}")

            # Check active workflows
            if hasattr(dbos, '_active_workflows_set'):
                set_size = len(dbos._active_workflows_set)
                print(f"_active_workflows_set size: {set_size}")
                if set_size > 0:
                    print(f"  IDs: {list(dbos._active_workflows_set)[:5]}")

            # Check background threads
            if hasattr(dbos, '_background_threads'):
                print(f"_background_threads count: {len(dbos._background_threads)}")

    except Exception as e:
        print(f"Could not inspect DBOS structures: {e}")

if __name__ == "__main__":
    if len(sys.argv) > 1:
        if sys.argv[1] == "monitor":
            monitor_memory()
        elif sys.argv[1] == "analyze":
            analyze_objects()
            inspect_dbos_structures()
        elif sys.argv[1] == "find":
            if len(sys.argv) > 2:
                find_referrers(sys.argv[2])
            else:
                print("Usage: memory_leak_diagnostic.py find <object_type>")
        else:
            print(f"Unknown command: {sys.argv[1]}")
    else:
        print("Memory Leak Diagnostic Tool")
        print("\nUsage:")
        print("  python memory_leak_diagnostic.py monitor    - Monitor memory over 5 minutes")
        print("  python memory_leak_diagnostic.py analyze    - Analyze top objects and DBOS structures")
        print("  python memory_leak_diagnostic.py find <type> - Find referrers of object type")
        print("\nExample:")
        print("  python memory_leak_diagnostic.py monitor")
