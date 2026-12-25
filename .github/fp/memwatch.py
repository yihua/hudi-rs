# Throwaway: samples system memory every 2 s until a stop file appears.
# Writes baseline used, peak used, peak swap and total to the output file.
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
start = time.time()
while not os.path.exists(stop) and time.time() - start < 4 * 3600:
    vm = psutil.virtual_memory()
    used = vm.total - vm.available
    peak = max(peak, used)
    peak_swap = max(peak_swap, psutil.swap_memory().used)
    with open(out + ".tmp", "w") as f:
        json.dump(
            {
                "total_gib": round(vm.total / 2**30, 2),
                "base_used_gib": round(base / 2**30, 2),
                "peak_used_gib": round(peak / 2**30, 2),
                "peak_delta_gib": round((peak - base) / 2**30, 2),
                "peak_swap_gib": round(peak_swap / 2**30, 2),
            },
            f,
        )
    os.replace(out + ".tmp", out)
    time.sleep(2)
