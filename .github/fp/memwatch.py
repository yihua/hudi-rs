# Throwaway: samples system memory every 2 s until a stop file appears.
# Writes baseline used, peak used, peak swap and total to the output file, and
# a timeline (every 10 s) with the largest processes by RSS to <out>.timeline.
import json
import os
import sys
import time

import psutil

out = sys.argv[1]
stop = out + ".stop"
vm = psutil.virtual_memory()
base = vm.total - vm.available
peak = base
peak_swap = psutil.swap_memory().used
peak_top = ""
start = time.time()
last_line = 0.0
tl = open(out + ".timeline", "w")


def top_procs(n=3):
    procs = []
    for p in psutil.process_iter(["name", "memory_info", "cmdline"]):
        try:
            mi = p.info["memory_info"]
            if mi is None:
                continue
            cmd = " ".join(p.info["cmdline"] or [])[:60]
            procs.append((mi.rss, p.info["name"], cmd))
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    procs.sort(reverse=True)
    return "; ".join(f"{n_}:{r / 2**30:.2f}G[{c}]" for r, n_, c in procs[:n])


while not os.path.exists(stop) and time.time() - start < 4 * 3600:
    vm = psutil.virtual_memory()
    used = vm.total - vm.available
    if used > peak:
        peak = used
        peak_top = top_procs()
    peak_swap = max(peak_swap, psutil.swap_memory().used)
    now = time.time()
    if now - last_line >= 10:
        last_line = now
        tl.write(
            f"{int(now - start)}s used={used / 2**30:.2f}G "
            f"cached={getattr(vm, 'cached', 0) / 2**30:.2f}G {top_procs()}\n"
        )
        tl.flush()
    with open(out + ".tmp", "w") as f:
        json.dump(
            {
                "total_gib": round(vm.total / 2**30, 2),
                "base_used_gib": round(base / 2**30, 2),
                "peak_used_gib": round(peak / 2**30, 2),
                "peak_delta_gib": round((peak - base) / 2**30, 2),
                "peak_swap_gib": round(peak_swap / 2**30, 2),
                "peak_top": peak_top,
            },
            f,
        )
    os.replace(out + ".tmp", out)
    time.sleep(2)
