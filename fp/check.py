#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.

"""Follow two error texts step by step and print what each step does.

A small preloaded C library stops a writer process at a chosen file operation
(it waits, is killed, or gets EIO), so the states come from real processes. The
table folder of each state is copied and put back at the same path, so that
several ways to follow a text start from the same state.
"""

import glob
import json
import os
import pickle
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa

from hudi import (
    HudiAppendHandle,
    HudiCreateHandle,
    HudiMergeHandle,
    HudiQueryType,
    HudiReadOptions,
    HudiTable,
    HudiWriteStatus,
)

SHIM = r"""
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <regex.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
static regex_t re, not_re;
static int on = 0, has_not = 0, nth = 1;
static char op, act;
static atomic_int seen = 0;
static pthread_once_t once = PTHREAD_ONCE_INIT;
static void init(void) {
  const char *r = getenv("HK_RE"), *o = getenv("HK_OP"), *a = getenv("HK_ACT");
  const char *n = getenv("HK_N"), *x = getenv("HK_NOT");
  if (!r || !o || !a) return;
  if (regcomp(&re, r, REG_EXTENDED | REG_NOSUB)) return;
  if (x && *x && !regcomp(&not_re, x, REG_EXTENDED | REG_NOSUB)) has_not = 1;
  if (n) nth = atoi(n);
  op = o[0]; act = a[0]; on = 1;
}
static int hit(char kind, const char *path) {
  pthread_once(&once, init);
  if (!on || kind != op || !path || strchr(path, '#')) return 0;
  if (regexec(&re, path, 0, NULL, 0)) return 0;
  if (has_not && !regexec(&not_re, path, 0, NULL, 0)) return 0;
  int n = atomic_fetch_add(&seen, 1) + 1;
  if (act == 'p' ? n != nth : n < nth) return 0;
  if (act == 'f') { errno = EIO; return 1; }
  if (act == 'k') { usleep(500000); kill(getpid(), SIGKILL); for (;;) pause(); }
  char file[4096];
  snprintf(file, sizeof file, "%s/paused", getenv("HK_DIR"));
  int fd = open(file, O_CREAT | O_WRONLY, 0644);
  if (fd >= 0) close(fd);
  snprintf(file, sizeof file, "%s/go", getenv("HK_DIR"));
  while (access(file, F_OK)) usleep(20000);
  return 0;
}
#define REAL(name) __typeof__(&name) real = (__typeof__(&name))dlsym(RTLD_NEXT, #name)
int link(const char *a, const char *b) { REAL(link); return hit('P', b) ? -1 : real(a, b); }
int linkat(int c, const char *a, int d, const char *b, int f) {
  REAL(linkat); return hit('P', b) ? -1 : real(c, a, d, b, f); }
int rename(const char *a, const char *b) { REAL(rename); return hit('P', b) ? -1 : real(a, b); }
int unlink(const char *a) { REAL(unlink); return hit('U', a) ? -1 : real(a); }
int remove(const char *a) { REAL(remove); return hit('U', a) ? -1 : real(a); }
static int opened(const char *a, int flags) { return (flags & O_CREAT) && hit('O', a); }
#define OPEN(name) int name(const char *a, int flags, ...) { \
  REAL(name); mode_t m = 0; \
  if (flags & (O_CREAT | __O_TMPFILE)) { va_list v; va_start(v, flags); m = va_arg(v, mode_t); va_end(v); } \
  return opened(a, flags) ? -1 : real(a, flags, m); }
OPEN(open)
OPEN(open64)
int unlinkat(int d, const char *a, int f) {
  REAL(unlinkat); return hit('U', a) ? -1 : real(d, a, f); }
"""

WORK = tempfile.mkdtemp(prefix="check-")
SO = os.path.join(WORK, "shim.so")
FILES = r"\.parquet$|\.log\.[0-9]"
TIMELINE = r"/\.hoodie/timeline/"
NOT_MDT = r"/\.hoodie/metadata/"
DONE = TIMELINE + r"[0-9]+_[0-9]+\.(commit|deltacommit|replacecommit)$"
# A process whose settings let a heartbeat live for one second only.
SHORT = {
    "hoodie.client.heartbeat.interval_in_ms": "1000",
    "hoodie.client.heartbeat.tolerable.misses": "1",
}
SCHEMA = pa.schema([("id", pa.string()), ("city", pa.string()), ("value", pa.int64())])

BASE = [("a", "sf", 1), ("b", "nyc", 2), ("c", "la", 3)]
NEXT = [("n", "sf", 99)]
OPS = {
    "append": [("d", "sf", 4), ("e", "nyc", 5)],
    "append_dup": [("a", "sf", 100), ("b", "nyc", 200)],
    "upsert": [("a", "sf", 10), ("b", "nyc", 20), ("f", "la", 6)],
    "delete": "id IN ('a', 'b')",
    "overwrite": [("x", "sf", 7), ("y", "nyc", 8)],
    "dpo": [("x", "sf", 7), ("y", "nyc", 8)],
    "update": ("value < 3", {"value": 50}),
    "delete_keys": ["a", "b"],
    "delete_records": [("a", "sf", 0), ("b", "nyc", 0)],
}


def after(rows, op):
    data = OPS[op]
    if op.startswith("append"):
        return sorted(rows + data)
    if op == "upsert":
        return upserted(rows, data)
    if op.startswith("delete"):
        return sorted(r for r in rows if r[0] not in ("a", "b"))
    if op == "overwrite":
        return sorted(data)
    if op == "update":
        return sorted((i, c, 50 if v < 3 else v) for i, c, v in rows)
    return sorted([r for r in rows if r[1] == "la"] + data)


def upserted(rows, data):
    keys = {r[0] for r in data}
    return sorted([r for r in rows if r[0] not in keys] + data)


def tab(rows, key=False):
    cols = {
        "id": pa.array([r[0] for r in rows], pa.string()),
        "city": pa.array([r[1] for r in rows], pa.string()),
        "value": pa.array([r[2] for r in rows], pa.int64()),
    }
    if key:
        cols = {"_hoodie_record_key": cols["id"], **cols}
    return pa.table(cols)


def run_op(table, op, again=False):
    data = OPS[op]
    if op.startswith("append"):
        return table.upsert(tab(data)) if again else table.append(tab(data))
    if op == "upsert":
        return table.upsert(tab(data))
    if op == "delete":
        return table.delete(data)
    if op == "delete_keys":
        return table.delete_keys(data)
    if op == "delete_records":
        return table.delete_records(tab(data))
    if op == "overwrite":
        return table.overwrite(tab(data))
    if op == "update":
        return table.update(*data)
    return table.dynamic_partition_overwrite(tab(data))


def stage(table, instant, kind, city, rows, file_id):
    """Stage one file: a new base file, or an update of the group in `city`."""
    args = dict(
        hudi_options=table.hudi_options(),
        storage_options=table.storage_options(),
        data_schema=SCHEMA,
        instant=instant,
        partition_path=f"city={city}",
        file_id=file_id,
        write_token="0-1-0",
        task_partition_id=0,
    )
    if kind == "new":
        handle = HudiCreateHandle(table.base_url, **args)
    else:
        group = next(
            s for s in table.get_file_slices() if s.partition_path == f"city={city}"
        )
        args["file_id"] = group.file_id
        base = group.base_file_relative_path()
        if table.is_mor:
            handle = HudiAppendHandle(
                table.base_url,
                log_version=1,
                base_file_path=base,
                log_file_paths=[],
                **args,
            )
        else:
            handle = HudiMergeHandle(table.base_url, base_file_path=base, **args)
    handle.create_marker()
    handle.write(tab(rows, key=True))
    return handle.close()


STAGED = {
    # name: (operation, partition_paths, [(kind, city, rows)], expected rows)
    "insert": (
        "insert",
        None,
        [("new", "sf", [("d", "sf", 4)]), ("new", "nyc", [("e", "nyc", 5)])],
        sorted(BASE + OPS["append"]),
    ),
    "upsert": (
        "upsert",
        None,
        [
            ("old", "sf", [("a", "sf", 10)]),
            ("old", "nyc", [("b", "nyc", 20)]),
            ("old", "la", [("f", "la", 6)]),
        ],
        upserted(BASE, OPS["upsert"]),
    ),
    "overwrite_sf": (
        "insert_overwrite",
        ["city=sf"],
        [("new", "sf", [("x", "sf", 7)]), ("new", "nyc", [("y", "nyc", 8)])],
        sorted([("b", "nyc", 2), ("c", "la", 3), ("x", "sf", 7), ("y", "nyc", 8)]),
    ),
}


# ---------------------------------------------------------------- worker side


def worker(spec):
    table = HudiTable(spec["uri"], spec.get("opts") or {})
    instants = {}
    for step in spec["steps"]:
        name, *args = step
        try:
            if name == "op":
                r = run_op(table, args[0])
                out = r.requested_time
            elif name == "write":
                out = table.append(tab([tuple(x) for x in args[0]])).requested_time
            elif name == "compact":
                out = table.compact().requested_time
            elif name == "rollback":
                out = table.rollback(args[0])
            elif name == "start":
                operation, paths, files, _ = STAGED[args[0]]
                instant = table.start_commit(operation, partition_paths=paths)
                statuses = [
                    stage(table, instant, k, c, r, f"{args[1]}-{i}")
                    for i, (k, c, r) in enumerate(files)
                ]
                instants[args[1]] = (instant, statuses)
                with open(args[2], "wb") as f:
                    pickle.dump((instant, statuses), f)
                out = instant
            elif name == "commit":
                instant, statuses = instants[args[0]]
                out = table.commit(instant, statuses, SCHEMA).requested_time
            elif name == "die":
                sys.stdout.flush()
                os.kill(os.getpid(), signal.SIGKILL)
            else:
                raise AssertionError(name)
            print(json.dumps(["ok", name, out]), flush=True)
        except Exception as e:
            print(json.dumps(["error", name, type(e).__name__, str(e)]), flush=True)


# ---------------------------------------------------------------- parent side


def hook(op, regex, act, n=1, no=""):
    return dict(HK_OP=op, HK_RE=regex, HK_ACT=act, HK_N=str(n), HK_NOT=no)


class Proc:
    def __init__(self, uri, steps, opts=None, hk=None):
        self.dir = tempfile.mkdtemp(dir=WORK)
        env = dict(os.environ)
        if hk:
            env.update(hk, LD_PRELOAD=SO, HK_DIR=self.dir)
        spec = json.dumps(dict(uri=uri, steps=steps, opts=opts))
        self.p = subprocess.Popen(
            [sys.executable, "-u", os.path.abspath(__file__), "worker", spec],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def paused(self):
        end = time.time() + 90
        while time.time() < end:
            if os.path.exists(os.path.join(self.dir, "paused")):
                return True
            if self.p.poll() is not None:
                return False
            time.sleep(0.02)
        return False

    def go(self):
        open(os.path.join(self.dir, "go"), "w").close()

    def end(self):
        out, err = self.p.communicate(timeout=180)
        lines = [json.loads(x) for x in out.splitlines() if x.startswith("[")]
        if self.p.returncode not in (0, -9):
            lines.append(["exit", self.p.returncode, err[-500:]])
        return self.p.returncode, lines


PRINT = threading.Lock()
BAD = []
TEXTS = {}


class Case:
    def __init__(self, name):
        self.name = name
        self.lines = []

    def say(self, text):
        self.lines.append(f"    {text}")

    def verdict(self, ok, text):
        self.lines.append(f"  {'ok ' if ok else 'BAD'} {text}")
        if not ok:
            BAD.append(f"{self.name}: {text}")

    def done(self):
        with PRINT:
            print(f"== {self.name}")
            for line in self.lines:
                print(line)
            sys.stdout.flush()


def show(e):
    """An error, cut; the full text of each kind is printed at the end."""
    text = f"{type(e).__name__}: {e}"
    shape = re.sub(r"[0-9a-f]{8}-[0-9a-f-]+|[0-9]{3,}|/tmp/\S+", "#", text)
    TEXTS.setdefault(shape[:90], text)
    return re.sub(r"/tmp/check-\S*/t/", "", text)[:230]


def attempt(f):
    try:
        return True, f()
    except Exception as e:
        return False, show(e)


def read(uri, mdt=None, options=None):
    if options is None:
        hudi = {} if mdt is None else {"hoodie.metadata.enable": str(mdt).lower()}
        options = HudiReadOptions(hudi_options=hudi)
    try:
        batches = HudiTable(uri).read(options)
        rows = []
        for b in batches:
            cols = b.select(["id", "city", "value"]).to_pylist()
            rows += [(r["id"], r["city"], r["value"]) for r in cols]
        return sorted(rows)
    except Exception as e:
        return show(e)


def brief(rows):
    if isinstance(rows, str):
        return "FAILS " + rows
    return " ".join(f"{i}={v}" for i, _, v in rows) or "(no rows)"


def path_of(uri):
    return uri.removeprefix("file://")


def timeline(uri):
    return sorted(
        x
        for x in os.listdir(os.path.join(path_of(uri), ".hoodie/timeline"))
        if x[0].isdigit()
    )


def data_files(uri, instant):
    root = path_of(uri)
    out = []
    for d, dirs, files in os.walk(root):
        if ".hoodie" in dirs:
            dirs.remove(".hoodie")
        out += [os.path.relpath(os.path.join(d, f), root) for f in files]
    # `#` marks the staging file of a put that was killed; no reader lists it.
    return sorted(f for f in out if instant in f and "#" not in f)


def create(table_type, mdt, partition_by="city", **kw):
    uri = os.path.join(tempfile.mkdtemp(dir=WORK), "t")
    table = HudiTable.create(
        uri,
        record_key="id",
        partition_by=partition_by,
        table_type=table_type,
        metadata_table_enabled=mdt,
        **kw,
    )
    table.append(tab(BASE))
    return uri


class Saved:
    """A copy of the table folder, put back at the same path."""

    def __init__(self, uri):
        self.uri = uri
        self.copy = tempfile.mkdtemp(dir=WORK) + "/copy"
        shutil.copytree(path_of(uri), self.copy, symlinks=True)

    def back(self):
        shutil.rmtree(path_of(self.uri))
        shutil.copytree(self.copy, path_of(self.uri), symlinks=True)


def rollback_files(uri):
    return [f for f in timeline(uri) if ".rollback." in f]


def rm(uri, name):
    os.remove(os.path.join(path_of(uri), ".hoodie/timeline", name))


def same(rows, expected):
    return rows == sorted(expected)


def check_rows(case, uri, expected, label):
    default, plain = read(uri), read(uri, mdt=False)
    ok = same(default, expected) and same(plain, expected)
    text = f"{label}: {brief(default)}"
    if plain != default:
        text += f" || without metadata table: {brief(plain)}"
    if not ok:
        text += f" || EXPECTED {brief(sorted(expected))}"
    case.verdict(ok, text)
    return ok


def later_writes(case, uri, expected, label):
    """A normal append, then an update of every row, then a delete of one."""
    table = HudiTable(uri)
    ok, out = attempt(lambda: table.append(tab(NEXT)))
    if not ok:
        case.verdict(False, f"{label}, normal append: {out}")
        return
    rows = sorted(expected + NEXT)
    if not check_rows(case, uri, rows, f"{label}, normal append"):
        return
    if len({r[0] for r in rows}) < len(rows):
        return
    bumped = sorted((i, c, v + 1000) for i, c, v in rows)
    ok, out = attempt(lambda: HudiTable(uri).upsert(tab(bumped)))
    if not ok:
        case.verdict(False, f"{label}, later upsert of all rows: {out}")
        return
    check_rows(case, uri, bumped, f"{label}, later upsert of all rows")
    first = bumped[0]
    ok, out = attempt(lambda: HudiTable(uri).delete(f"id = '{first[0]}'"))
    if not ok:
        case.verdict(False, f"{label}, later delete: {out}")
        return
    check_rows(case, uri, bumped[1:], f"{label}, later delete of {first[0]}")
    if HudiTable(uri).is_mor:
        ok, out = attempt(lambda: HudiTable(uri).compact().requested_time)
        if not ok:
            case.verdict(False, f"{label}, later compact: {out}")
        else:
            check_rows(case, uri, bumped[1:], f"{label}, later compact")


STAGES = {
    # where the process that rolls back is killed
    "0-before-inflight": hook("P", TIMELINE + r"[0-9]+\.rollback\.inflight$", "k"),
    "1-none-deleted": hook("U", FILES, "k", 1, r"/\.hoodie/"),
    "2-some-deleted": hook("U", FILES, "k", 2, r"/\.hoodie/"),
    "2e-some-deleted-EIO": hook("U", FILES, "f", 2, r"/\.hoodie/"),
    "3-data-gone": hook("U", r"/\.hoodie/metadata/.*\.log\.", "k", 1),
    "4-one-mdt-log-gone": hook("U", r"/\.hoodie/metadata/.*\.log\.", "k", 2),
    "4r-only-rli-logs-left": hook(
        "U", r"/\.hoodie/metadata/record_index/.*\.log\.", "k", 1
    ),
    "4t-mdt-logs-gone": hook("U", r"/\.hoodie/metadata/\.hoodie/timeline/", "k", 1),
    "5-before-complete": hook("P", TIMELINE + r"[0-9]+_[0-9]+\.rollback$", "k"),
}


def reach_a(case, uri, op, stage_name, how):
    """T runs `op` and waits at the put of its completed instant. The other
    process rolls T back and stops at `stage_name`. Then T goes on."""
    t = Proc(uri, [["op", op]], hk=hook("P", DONE, "p", 1, NOT_MDT))
    if not t.paused():
        case.verdict(False, f"T did not reach its commit: {t.end()}")
        return None
    pending = [x for x in timeline(uri) if x.endswith((".requested", ".inflight"))]
    instant = pending[-1].split(".")[0]
    if how == "settings":
        time.sleep(1.5)
        other = Proc(uri, [["write", [("z", "sf", 0)]]], SHORT, STAGES[stage_name])
    else:
        other = Proc(uri, [["rollback", instant]], None, STAGES[stage_name])
    code, said = other.end()
    t.go()
    _, t_said = t.end()
    case.say(f"other process: exit {code} {said}"[:330])
    case.say(f"T={instant}: {t_said}"[:330])
    left = rollback_files(uri)
    completed = [x for x in timeline(uri) if x.startswith(instant + "_")]
    if not left or not completed:
        case.verdict(False, f"STATE NOT REACHED; timeline {timeline(uri)}")
        return None
    case.say(f"rollback files {left}, T files left {len(data_files(uri, instant))}")
    return instant


def follow_a(case, uri, op, instant, full=False):
    expected = after(BASE, op)
    saved = Saved(uri)
    rollback = rollback_files(uri)[0].split(".")[0]
    inflight = f"{rollback}.rollback.inflight" in timeline(uri)
    state = read(uri), read(uri, mdt=False)
    case.say(f"read in this state: {brief(state[0])}")
    if state[1] != state[0]:
        case.say(f"  without metadata table: {brief(state[1])}")
    if not inflight:
        case.verdict(state[0] == expected, "no inflight file: every row of T is there")

    ok, message = attempt(lambda: HudiTable(uri).append(tab(NEXT)))
    named = not ok and "targets completed instant" in message
    case.verdict(named, f"append says: {message[:110]}")
    if full:
        saved.back()
        verbs = {
            "append": lambda t: t.append(tab(NEXT)),
            "upsert": lambda t: t.upsert(tab(NEXT)),
            "delete": lambda t: t.delete("id = 'c'"),
            "delete, no match": lambda t: t.delete("id = 'nobody'"),
            "delete_keys": lambda t: t.delete_keys(["c"]),
            "update": lambda t: t.update("id = 'c'", {"value": 5}),
            "overwrite": lambda t: t.overwrite(tab(NEXT)),
            "dynamic_partition_overwrite": lambda t: t.dynamic_partition_overwrite(
                tab(NEXT)
            ),
            "compact": lambda t: t.compact(),
            "start_commit": lambda t: t.start_commit("insert"),
            "rollback(T)": lambda t: t.rollback(instant),
            "rollback(R)": lambda t: t.rollback(rollback),
            "recommit(T, [])": lambda t: t.recommit(instant, [], SCHEMA),
        }
        for verb, f in verbs.items():
            ok, out = attempt(lambda f=f: f(HudiTable(uri)))
            case.say(f"in this state {verb}: {'DONE ' if ok else ''}{str(out)[:120]}")
            if ok:
                saved.back()
        history = HudiTable(uri).get_history()
        mine = [h["operation_type"] for h in history if h["requested_time"] == instant]
        case.say(f"get_history operation of T: {mine}")

    # The doc section, step by step.
    saved.back()
    for name in rollback_files(uri):
        rm(uri, name)
    label = "doc steps"
    if inflight:
        got = read(uri)
        if isinstance(got, str):
            case.say(f"doc step 2: the read fails, {got[:140]}")
            case.say("doc says rebuild the metadata table (Spark, NOT RUN); go on without")
            label = "doc steps WITHOUT the rebuild"
        else:
            case.say(f"doc step 2: the read returns {brief(got)}")
        ok, out = attempt(lambda: run_op(HudiTable(uri), op, again=True))
        if not ok:
            case.verdict(False, f"{label}, step 3 run T again: {out}")
        elif check_rows(case, uri, expected, f"{label}, T run again"):
            later_writes(case, uri, expected, label)
            extra_reads(case, uri, instant, op, label)
    elif check_rows(case, uri, expected, label):
        later_writes(case, uri, expected, label)
        extra_reads(case, uri, instant, op, label)

    if inflight:
        # Half followed: only the requested file deleted, then the next write.
        saved.back()
        rm(uri, f"{rollback}.rollback.requested")
        ok, out = attempt(lambda: HudiTable(uri).append(tab(NEXT)))
        if ok:
            check_rows(
                case, uri, expected + NEXT, "only .requested deleted, append accepted"
            )
        else:
            case.say(f"only .requested deleted, append: {out[:160]}")
        # Half followed: the inflight file deleted first, then a write.
        saved.back()
        rm(uri, f"{rollback}.rollback.inflight")
        ok, out = attempt(lambda: HudiTable(uri).append(tab(NEXT)))
        lie = "no file of" in str(out) or "targets completed" in str(out)
        gone = state[1] != expected
        case.verdict(
            not (lie and gone),
            f"only .inflight deleted, append: {'DONE' if ok else out[:60]}; "
            f"rows of T missing now: {gone}",
        )
        rm(uri, f"{rollback}.rollback.requested")
        ok, out = attempt(lambda: HudiTable(uri).append(tab(NEXT)))
        if ok:
            check_rows(
                case, uri, expected + NEXT, "then .requested deleted, append accepted"
            )
        else:
            case.say(f"then .requested deleted, append: {out[:160]}")
    else:
        # "write again" read as: run T again, as it was.
        saved.back()
        rm(uri, f"{rollback}.rollback.requested")
        if op.startswith("append"):
            ok, out = attempt(lambda: run_op(HudiTable(uri), op))
            check_rows(case, uri, expected, '"write again" taken as T again, as append')
    shutil.rmtree(saved.copy)


def extra_reads(case, uri, instant, op, label):
    """Reads that name T: as of T, and the changes since before T."""
    got = read(uri, options=HudiReadOptions().with_as_of_timestamp(instant))
    good = same(got, after(BASE, op))
    case.say(f"{label}: {'' if good else 'NOTE '}read as of T: {brief(got)}")
    first = HudiTable(uri).get_history()[-1]
    options = (
        HudiReadOptions()
        .with_query_type(HudiQueryType.Incremental)
        .with_start_timestamp(first["completion_time"])
    )
    got = read(uri, options=options)
    note = "NOTE " if isinstance(got, str) else ""
    case.say(f"{label}: {note}incremental read since before T: {brief(got)}")


def case_a(table_type, mdt, op, stage_name, how="settings", full=False):
    kind = f"{table_type} mdt={'yes' if mdt else 'no'}"
    case = Case(f"A {kind} {op} {stage_name}" + ("" if how == "settings" else " " + how))
    try:
        uri = create(table_type, mdt)
        instant = reach_a(case, uri, op, stage_name, how)
        if instant:
            follow_a(case, uri, op, instant, full)
        shutil.rmtree(os.path.dirname(path_of(uri)))
    except Exception:
        case.verdict(False, "SCRIPT ERROR " + traceback.format_exc()[-700:])
    case.done()


def case_compaction(mdt, stage_name):
    """The short form: compact() in two processes, the second killed."""
    case = Case(f"A-compaction mor mdt={'yes' if mdt else 'no'} {stage_name}")
    try:
        uri = create("mor", mdt)
        run_op(HudiTable(uri), "upsert")
        rows = after(BASE, "upsert")
        c = Proc(uri, [["compact"]], hk=hook("P", DONE, "p", 1, NOT_MDT))
        if not c.paused():
            case.verdict(False, f"compaction did not reach its commit {c.end()}")
            case.done()
            return
        code, said = Proc(uri, [["compact"]], None, STAGES[stage_name]).end()
        c.go()
        case.say(f"other: exit {code} {said}"[:300])
        case.say(f"first: {c.end()[1]}"[:300])
        left = rollback_files(uri)
        case.say(f"rollback files {left}; timeline {timeline(uri)[-6:]}")
        if not left:
            case.verdict(False, "STATE NOT REACHED")
            case.done()
            return
        rollback = left[0].split(".")[0]
        commit = [x for x in timeline(uri) if x.endswith(".commit")][-1].split("_")[0]
        saved = Saved(uri)
        case.say(f"read: {brief(read(uri))} || no mdt: {brief(read(uri, mdt=False))}")
        for verb, f in {
            "compact": lambda t: t.compact(),
            "rollback(C)": lambda t: t.rollback(commit),
            "append": lambda t: t.append(tab(NEXT)),
        }.items():
            ok, out = attempt(lambda f=f: f(HudiTable(uri)))
            case.say(f"in this state {verb}: {'DONE ' if ok else ''}{str(out)[:230]}")
        check_rows(case, uri, rows + NEXT, "after the append in this state")
        ok, out = attempt(lambda: run_op(HudiTable(uri), "upsert"))
        case.say(f"upsert in this state: {'DONE' if ok else out}")
        check_rows(case, uri, rows + NEXT, "after an upsert in this state")
        saved.back()
        for name in rollback_files(uri):
            rm(uri, name)
        case.say(f"rollback {rollback}: files deleted by hand")
        check_rows(case, uri, rows, "rollback files deleted")
        ok, out = attempt(lambda: HudiTable(uri).compact().requested_time)
        case.say(f"then compact: {'DONE ' if ok else ''}{out}")
        later_writes(case, uri, rows, "rollback files deleted")
    except Exception:
        case.verdict(False, "SCRIPT ERROR " + traceback.format_exc()[-700:])
    case.done()


KILLS = {
    "first-data-file": hook("P", FILES, "k", 1, r"/\.hoodie/"),
    "second-data-file": hook("P", FILES, "k", 2, r"/\.hoodie/"),
    "at-commit": hook("P", DONE, "k", 1, NOT_MDT),
}


def age_heartbeats(uri, only=None, minutes=11):
    """Set by hand: as if that many minutes had passed since the kill."""
    for f in glob.glob(os.path.join(path_of(uri), ".hoodie/.heartbeat/*")):
        if only is None or os.path.basename(f) == only:
            old = time.time() - minutes * 60
            os.utime(f, (old, old))


def pending(uri):
    return HudiTable(uri).pending_commits()


def refused_live(case, uri):
    """Every write is refused with text B; returns the instant it names."""
    try:
        HudiTable(uri).append(tab(NEXT))
    except Exception as e:
        text = str(e)
        show(e)
        named = re.search(r'rollback\("([0-9]+)"\)', text)
        ok = type(e).__name__ == "HudiWriteConflictError" and named is not None
        case.verdict(ok, f"refused: reason={getattr(e, 'reason', None)} {text[:75]}")
        return named.group(1) if named else None
    case.verdict(False, "append was NOT refused")
    return None


def case_b(table_type, mdt, op, kill):
    """A single-call write, killed. Text B, followed several ways."""
    case = Case(f"B {table_type} mdt={'yes' if mdt else 'no'} {op} killed {kill}")
    try:
        uri = create(table_type, mdt)
        code, said = Proc(uri, [["op", op]], hk=KILLS[kill]).end()
        case.say(f"writer: exit {code} {said}")
        expected = after(BASE, op)
        check_rows(case, uri, BASE, "reads before anything is done")
        saved = Saved(uri)
        instant = refused_live(case, uri)
        refused_live(case, uri)
        if not instant:
            case.done()
            return
        table = HudiTable(uri)
        attempt(lambda: table.append(tab(NEXT)))
        case.say(f"T files before rollback: {len(data_files(uri, instant))}")
        ok, out = attempt(lambda: table.rollback(instant))
        case.verdict(
            ok and out and not data_files(uri, instant), f"rollback on the handle: {out}"
        )
        ok, out = attempt(lambda: run_op(table, op))
        case.verdict(ok, f"write again: {'DONE' if ok else out}")
        if check_rows(case, uri, expected, "rollback, write again"):
            later_writes(case, uri, expected, "rollback, write again")

        saved.back()
        age_heartbeats(uri)
        ok, out = attempt(lambda: run_op(HudiTable(uri), op))
        case.verdict(ok, f"retry after the expiry: {'DONE' if ok else out}")
        check_rows(case, uri, expected, "retry after the expiry")

        saved.back()
        ok, out = attempt(lambda: HudiTable(uri).recommit(instant, [], SCHEMA))
        case.say(f"hurried recommit(T, []): {'DONE ' + str(out) if ok else out}")
        check_rows(case, uri, BASE, "hurried recommit(T, []): rows as before T")
        shutil.rmtree(os.path.dirname(path_of(uri)))
    except Exception:
        case.verdict(False, "SCRIPT ERROR " + traceback.format_exc()[-700:])
    case.done()


def case_staged(table_type, name, kw, op, kill):
    """A staged write, killed after its files are staged or in its commit."""
    case = Case(f"B-staged {table_type} {name} {op} killed {kill}")
    try:
        uri = create(table_type, **kw)
        _, _, files, expected = STAGED[op]
        keep = tempfile.mktemp(dir=WORK)
        steps = [["start", op, "g", keep], ["commit", "g"], ["die"]]
        if kill == "after-staging":
            steps.pop(1)
        hk = {
            "after-staging": None,
            "at-commit": KILLS["at-commit"],
            "at-mdt-commit": hook("P", r"/metadata/\.hoodie/timeline/.*_", "k"),
        }[kill]
        code, said = Proc(uri, steps, hk=hk).end()
        case.say(f"writer: exit {code} {said}"[:300])
        if not os.path.exists(keep):
            case.done()
            return
        with open(keep, "rb") as f:
            instant, statuses = pickle.load(f)
        check_rows(case, uri, BASE, "reads before anything is done")
        saved = Saved(uri)
        staged = data_files(uri, instant)
        case.verdict(refused_live(case, uri) == instant, f"names T, {len(staged)} files")
        ok, out = attempt(lambda: HudiTable(uri).start_commit("insert"))
        case.verdict(not ok, f"start_commit: {'DONE' if ok else out[:80]}")

        table = HudiTable(uri)
        ok, out = attempt(lambda: table.recommit(instant, statuses, SCHEMA))
        case.verdict(ok, f"recommit(T, all statuses): {'DONE' if ok else out}")
        if check_rows(case, uri, expected, "recommit"):
            later_writes(case, uri, expected, "recommit")

        # Statuses read back from JSON.
        saved.back()
        parsed = [HudiWriteStatus.from_json(s.to_json()) for s in statuses]
        ok, out = attempt(lambda: HudiTable(uri).recommit(instant, parsed, SCHEMA))
        case.verdict(
            ok and same(read(uri), expected), f"recommit from JSON: {'DONE' if ok else out}"
        )

        # Only some of the statuses were kept.
        saved.back()
        ok, out = attempt(lambda: HudiTable(uri).recommit(instant, statuses[:1], SCHEMA))
        kept = data_files(uri, instant)
        case.say(f"recommit(T, first status only): {'DONE' if ok else out}")
        check_rows(
            case, uri, expected, f"first status only, {len(kept)}/{len(staged)} files left"
        )
        ok, out = attempt(lambda: HudiTable(uri).recommit(instant, statuses, SCHEMA))
        case.say(f"  then recommit(T, all): {'DONE ' + str(out)[:90] if ok else out}")

        # No statuses.
        saved.back()
        ok, out = attempt(lambda: HudiTable(uri).recommit(instant, [], SCHEMA))
        kept = data_files(uri, instant)
        case.say(f"recommit(T, []): {'DONE' if ok else out}")
        check_rows(case, uri, BASE, f"recommit(T, []), {len(kept)}/{len(staged)} files left")

        # The other branch, though the statuses were kept.
        saved.back()
        ok, out = attempt(lambda: HudiTable(uri).rollback(instant))
        kept = data_files(uri, instant)
        case.verdict(ok and not kept, f"rollback(T): {out}, {len(kept)} files left")
        ok, out = attempt(lambda: HudiTable(uri).recommit(instant, statuses, SCHEMA))
        case.verdict(not ok, f"  recommit after it: {'DONE' if ok else out[:120]}")
        check_rows(case, uri, BASE, "rollback(T)")

        # An ordinary write after the expiry.
        saved.back()
        age_heartbeats(uri)
        ok, out = attempt(lambda: HudiTable(uri).append(tab(NEXT)))
        kept = data_files(uri, instant)
        case.verdict(
            ok and not kept,
            f"append after the expiry: {'DONE' if ok else out}, {len(kept)} files left",
        )
        check_rows(case, uri, BASE + NEXT, "append after the expiry")

        # start_commit after the expiry rolls nothing back.
        saved.back()
        age_heartbeats(uri)
        second = HudiTable(uri)
        ok, out = attempt(lambda: second.start_commit("insert"))
        kept = data_files(uri, instant)
        case.say(
            f"start_commit after the expiry: {'DONE' if ok else out}, "
            f"{len(kept)}/{len(staged)} files left"
        )
        if ok:
            ok, out = attempt(lambda: second.recommit(instant, statuses, SCHEMA))
            case.say(f"  then recommit(T): {'DONE' if ok else out}: {brief(read(uri))}")
        del second
        shutil.rmtree(os.path.dirname(path_of(uri)))
    except Exception:
        case.verdict(False, "SCRIPT ERROR " + traceback.format_exc()[-700:])
    case.done()


def case_two_staged(mdt):
    """One killed driver had two staged writes open; both statuses were kept."""
    case = Case(f"B-two-staged cow mdt={'yes' if mdt else 'no'}")
    try:
        uri = create("cow", mdt)
        k1, k2 = tempfile.mktemp(dir=WORK), tempfile.mktemp(dir=WORK)
        steps = [["start", "insert", "g1", k1], ["start", "upsert", "g2", k2], ["die"]]
        case.say(f"writer: {Proc(uri, steps).end()}")
        with open(k1, "rb") as f:
            t1, s1 = pickle.load(f)
        with open(k2, "rb") as f:
            t2, s2 = pickle.load(f)
        both = upserted(sorted(BASE + OPS["append"]), OPS["upsert"])
        saved = Saved(uri)
        case.verdict(refused_live(case, uri) == t1, "the first is named")
        ok, out = attempt(lambda: HudiTable(uri).recommit(t1, s2, SCHEMA))
        case.verdict(not ok, f"recommit(T1, statuses of T2): {'DONE' if ok else out[:120]}")
        ok, out = attempt(lambda: HudiTable(uri).recommit(t1, s1, SCHEMA))
        case.verdict(ok, f"recommit(T1): {'DONE' if ok else out}")
        later = Saved(uri)
        case.verdict(refused_live(case, uri) == t2, "then the second is named")
        ok, out = attempt(lambda: HudiTable(uri).recommit(t2, s2, SCHEMA))
        case.verdict(ok, f"recommit(T2): {'DONE' if ok else out}")
        check_rows(case, uri, both, "both recommitted")

        later.back()
        age_heartbeats(uri)
        ok, out = attempt(lambda: HudiTable(uri).append(tab(NEXT)))
        case.say(
            "T1 recommitted as the text says, next write after the expiry: "
            f"{'DONE, no error' if ok else out}; files of T2 left "
            f"{len(data_files(uri, t2))}; {brief(read(uri))}"
        )
        ok, out = attempt(lambda: HudiTable(uri).recommit(t2, s2, SCHEMA))
        case.verdict(ok, f"  T2 can still be completed: {'yes' if ok else out[:120]}")

        saved.back()
        age_heartbeats(uri, only=t1)
        named = refused_live(case, uri)
        case.say(f"T1 expired, T2 live: names {'T2' if named == t2 else named}")
        ok, out = attempt(lambda: HudiTable(uri).recommit(t2, s2, SCHEMA))
        ok, out = attempt(lambda: HudiTable(uri).append(tab(NEXT)))
        case.say(f"recommit(T2), then append: {'DONE' if ok else out}")
        case.verdict(
            len(data_files(uri, t1)) == 2,
            f"files of T1 left: {len(data_files(uri, t1))}; {brief(read(uri))}",
        )
    except Exception:
        case.verdict(False, "SCRIPT ERROR " + traceback.format_exc()[-700:])
    case.done()


def case_still_running(table_type, mdt, where, call):
    """The writer named by text B still runs when the text is followed."""
    case = Case(
        f"B-still-running {table_type} mdt={'yes' if mdt else 'no'} "
        f"{'waiting at ' + where} {call}"
    )
    try:
        uri = create(table_type, mdt)
        hk = dict(KILLS[where], HK_ACT="p")
        keep = tempfile.mktemp(dir=WORK)
        steps = [["op", "append"]]
        if call == "recommit":
            steps = [["start", "insert", "g", keep], ["commit", "g"]]
        t = Proc(uri, steps, hk=hk)
        if not t.paused():
            case.verdict(False, f"not paused {t.end()}")
            case.done()
            return
        instant = refused_live(case, uri)
        if call == "rollback":
            ok, out = attempt(lambda: HudiTable(uri).rollback(instant))
            case.say(f"rollback(T): {out}")
            ok, out = attempt(lambda: HudiTable(uri).append(tab(NEXT)))
            case.say(f"append: {'DONE' if ok else out}")
            expected = sorted(BASE + NEXT)
        else:
            with open(keep, "rb") as f:
                _, statuses = pickle.load(f)
            ok, out = attempt(lambda: HudiTable(uri).recommit(instant, statuses, SCHEMA))
            case.say(f"recommit(T): {'DONE' if ok else out}")
            expected = sorted(BASE + OPS["append"])
        t.go()
        case.say(f"T then says: {t.end()[1]}"[:400])
        case.say(f"timeline {timeline(uri)}")
        check_rows(case, uri, expected, "rows")
        ok, out = attempt(lambda: HudiTable(uri).append(tab([("m", "la", 1)])))
        case.say(f"next append: {'DONE' if ok else out}")
    except Exception:
        case.verdict(False, "SCRIPT ERROR " + traceback.format_exc()[-700:])
    case.done()


def case_same_process():
    """Text B in one process: a second handle, while the first is still open."""
    case = Case("B-same-process cow mdt=yes staged write open on another handle")
    try:
        uri = create("cow", True)
        first = HudiTable(uri)
        operation, paths, files, expected = STAGED["insert"]
        instant = first.start_commit(operation, partition_paths=paths)
        statuses = [
            stage(first, instant, k, c, r, f"g-{i}") for i, (k, c, r) in enumerate(files)
        ]
        ok, out = attempt(lambda: first.append(tab(NEXT)))
        case.say(f"the handle itself: {'DONE' if ok else out}")
        case.verdict(refused_live(case, uri) == instant, "a second handle gets text B")
        ok, out = attempt(lambda: HudiTable(uri).recommit(instant, statuses, SCHEMA))
        case.verdict(ok, f"recommit on a second handle: {'DONE' if ok else out}")
        later_writes(case, uri, expected, "recommit on a second handle")
    except Exception:
        case.verdict(False, "SCRIPT ERROR " + traceback.format_exc()[-700:])
    case.done()


def drop_mdt_by_hand(uri):
    """What Spark's delete_metadata_table does, by hand: the metadata table's
    folder and the table properties that name its partitions."""
    root = os.path.join(path_of(uri), ".hoodie")
    shutil.rmtree(os.path.join(root, "metadata"))
    for name in ("hoodie.properties", "hoodie.properties.backup"):
        path = os.path.join(root, name)
        if os.path.exists(path):
            with open(path) as f:
                lines = f.read().splitlines()
            kept = [x for x in lines if "metadata.partitions" not in x]
            with open(path, "w") as f:
                f.write("\n".join(kept) + "\n")


def exact_doc_files(uri):
    """Delete exactly the names the texts give, and nothing else."""
    rollback = rollback_files(uri)[0].split(".")[0]
    for state in ("requested", "inflight"):
        if f"{rollback}.rollback.{state}" in timeline(uri):
            rm(uri, f"{rollback}.rollback.{state}")
    case_left = rollback_files(uri)
    return rollback, case_left


def guarded(name, body):
    case = Case(name)
    try:
        body(case)
    except Exception:
        case.verdict(False, "SCRIPT ERROR " + traceback.format_exc()[-700:])
    case.done()


def twice_index(table_type, stage_name, op, kw):
    """The doc steps on a rollback that stopped inside the metadata table."""

    def body(case):
        uri = create(table_type, True, **kw)
        instant = reach_a(case, uri, op, stage_name, "settings")
        if not instant:
            return
        expected = after(BASE, op)
        exact_doc_files(uri)
        got = read(uri)
        case.say(f"doc step 2: {brief(got)}")
        if isinstance(got, str):
            return
        saved = Saved(uri)
        ok, out = attempt(lambda: run_op(HudiTable(uri), op, again=True))
        case.say(f"doc step 3 returns {out}"[:260])
        check_rows(case, uri, expected, "doc steps, T run again")
        case.say("then, on the same table:")
        rows = read(uri)
        for label, f in {
            "delete('value < 3')": lambda t: t.delete("value < 3"),
            "delete_keys(a, b)": lambda t: t.delete_keys(["a", "b"]),
            "upsert a=111": lambda t: t.upsert(tab([("a", "sf", 111)])),
        }.items():
            ok, out = attempt(lambda f=f: f(HudiTable(uri)))
            now = read(uri)
            case.say(f"  {label}: {str(out)[:150]} -> {brief(now)}")
        keys = [r[0] for r in read(uri)]
        case.verdict(len(set(keys)) == len(keys), f"each key once: {keys}")
        case.say(f"rows before those three: {brief(rows)}")
        saved.back()
        drop_mdt_by_hand(uri)
        ok, out = attempt(lambda: run_op(HudiTable(uri), op, again=True))
        case.say(f"metadata table dropped by hand first, T run again: {out}"[:260])
        check_rows(case, uri, expected, "metadata table dropped by hand first")

    guarded(f"C-index {table_type} {op} {stage_name} {kw or ''}", body)


def rebuilt_by_hand(table_type, stage_name, op):
    """The doc steps with only the first half of the rebuild, done by hand."""

    def body(case):
        uri = create(table_type, True)
        instant = reach_a(case, uri, op, stage_name, "settings")
        if not instant:
            return
        expected = after(BASE, op)
        exact_doc_files(uri)
        case.say(f"doc step 2: {brief(read(uri))}"[:200])
        drop_mdt_by_hand(uri)
        case.say(f"metadata table dropped by hand: {brief(read(uri))}"[:200])
        ok, out = attempt(lambda: run_op(HudiTable(uri), op, again=True))
        case.say(f"T run again: {out}"[:260])
        if check_rows(case, uri, expected, "dropped by hand, T run again"):
            later_writes(case, uri, expected, "dropped by hand")
        parts = os.path.join(path_of(uri), ".hoodie/metadata")
        case.say(f"metadata table there again: {os.path.isdir(parts)}")

    guarded(f"C-drop-mdt {table_type} {op} {stage_name}", body)


def written_meanwhile(table_type, stage_name, what):
    """In state A a staged commit or a compaction still goes through."""

    def body(case):
        uri = create(table_type, False)
        rows = BASE
        if what == "compact":
            rows = upserted(BASE, [("a", "sf", 5), ("b", "nyc", 6), ("c", "la", 7)])
            HudiTable(uri).upsert(tab(rows))
        instant = reach_a(case, uri, "upsert", stage_name, "settings")
        if not instant:
            return
        table = HudiTable(uri)
        if what == "compact":
            ok, out = attempt(lambda: table.compact())
            expected = upserted(rows, OPS["upsert"])
        else:
            new = table.start_commit("upsert")
            status = stage(table, new, "old", "sf", [("a", "sf", 555)], "m")
            ok, out = attempt(lambda: table.commit(new, [status], SCHEMA))
            expected = upserted(upserted(rows, OPS["upsert"]), [("a", "sf", 555)])
        case.say(f"{what} in this state: {'DONE' if ok else ''} {out}"[:260])
        case.say(f"read: {brief(read(uri))}")
        exact_doc_files(uri)
        if stage_name[0] != "0":
            ok, out = attempt(lambda: run_op(HudiTable(uri), "upsert", again=True))
            case.say(f"doc step 3: {out}"[:200])
        check_rows(case, uri, expected, f"{what}, then the doc steps")
        later_writes(case, uri, read(uri), "afterwards")

    guarded(f"C-meanwhile {table_type} {what} {stage_name}", body)


def exact_names(table_type, mdt, partition_by, op, stage_name):
    """Only the files the texts name are deleted; also without partitions."""

    def body(case):
        uri = create(table_type, mdt, partition_by=partition_by)
        root = os.listdir(path_of(uri))
        parts = [
            os.path.relpath(x, path_of(uri))
            for x in glob.glob(path_of(uri) + "/**/.hoodie_partition_metadata*", recursive=True)
        ]
        case.say(f"partition metadata files after an append: {parts}, root {len(root)}")
        instant = reach_a(case, uri, op, stage_name, "settings")
        if not instant:
            return
        history = HudiTable(uri).get_history()
        mine = [h["operation_type"] for h in history if h["requested_time"] == instant]
        case.say(f"get_history operation of T: {mine}")
        _, left = exact_doc_files(uri)
        case.say(f"left in the timeline: {left}")
        expected = after(BASE, op)
        got = read(uri)
        case.say(f"doc step 2: {brief(got)}"[:200])
        if isinstance(got, str):
            return
        if stage_name[0] != "0":
            ok, out = attempt(lambda: run_op(HudiTable(uri), op, again=True))
            case.say(f"doc step 3: {out}"[:200])
        if check_rows(case, uri, expected, "exact names"):
            later_writes(case, uri, expected, "exact names")

    kind = "partitioned" if partition_by else "not-partitioned"
    guarded(
        f"C-names {table_type} mdt={'yes' if mdt else 'no'} {kind} {op} {stage_name}", body
    )


def rollback_killed(mdt, stage_name):
    """Text B followed for a staged write, but the rollback is killed too."""

    def body(case):
        uri = create("cow", mdt)
        keep = tempfile.mktemp(dir=WORK)
        Proc(uri, [["start", "insert", "g", keep], ["die"]]).end()
        with open(keep, "rb") as f:
            instant, statuses = pickle.load(f)
        code, said = Proc(uri, [["rollback", instant]], None, STAGES[stage_name]).end()
        case.say(f"rollback: exit {code} {said}; T files {len(data_files(uri, instant))}")
        saved = Saved(uri)
        ok, out = attempt(lambda: HudiTable(uri).recommit(instant, statuses, SCHEMA))
        case.say(f"recommit: {'DONE' if ok else out}")
        saved.back()
        ok, out = attempt(lambda: HudiTable(uri).rollback(instant))
        case.say(f"rollback again: {out}")
        check_rows(case, uri, BASE, "after it")
        saved.back()
        ok, out = attempt(lambda: HudiTable(uri).append(tab(NEXT)))
        case.verdict(ok, f"or the next append: {'DONE' if ok else out}")
        check_rows(case, uri, BASE + NEXT, "after it")

    guarded(f"C-rollback-killed mdt={'yes' if mdt else 'no'} {stage_name}", body)


def some_statuses(mdt):
    """What a driver that lost one status sees, and what lists open writes."""

    def body(case):
        uri = create("cow", mdt)
        k1, k2 = tempfile.mktemp(dir=WORK), tempfile.mktemp(dir=WORK)
        steps = [["start", "insert", "g1", k1], ["start", "upsert", "g2", k2], ["die"]]
        Proc(uri, steps).end()
        with open(k1, "rb") as f:
            t1, s1 = pickle.load(f)
        with open(k2, "rb") as f:
            t2, _ = pickle.load(f)
        case.verdict(pending(uri) == [t1, t2], "pending_commits() lists both")
        table = HudiTable(uri)
        case.say(f"recommit(T1, 1 of 2): {table.recommit(t1, s1[:1], SCHEMA)}")
        case.say(f"recommit(T1, 2 of 2): {HudiTable(uri).recommit(t1, s1, SCHEMA)}")
        case.say(f"rows {brief(read(uri))}; files of T1 {len(data_files(uri, t1))} of 2")

    guarded(f"C-some-statuses mdt={'yes' if mdt else 'no'}", body)


def compaction_dropped_mdt():
    """The short form with deleted base files and a metadata table."""

    def body(case):
        uri = create("mor", True)
        run_op(HudiTable(uri), "upsert")
        rows = after(BASE, "upsert")
        c = Proc(uri, [["compact"]], hk=hook("P", DONE, "p", 1, NOT_MDT))
        c.paused()
        Proc(uri, [["compact"]], None, STAGES["2-some-deleted"]).end()
        c.go()
        c.end()
        case.say(f"read: {brief(read(uri))}"[:200])
        exact_doc_files(uri)
        drop_mdt_by_hand(uri)
        check_rows(case, uri, rows, "files deleted, metadata table dropped by hand")
        later_writes(case, uri, rows, "files deleted, metadata table dropped by hand")

    guarded("C-compaction-dropped-mdt", body)


def delete_then_write(table_type, stage_name):
    """The doc steps for a delete that the record index still counts as done,
    then the next write of one of its keys."""

    def body(case):
        uri = create(table_type, True)
        instant = reach_a(case, uri, "delete", stage_name, "settings")
        if not instant:
            return
        exact_doc_files(uri)
        case.say(f"doc step 2: {brief(read(uri))}")
        ok, out = attempt(lambda: run_op(HudiTable(uri), "delete"))
        case.say(f"doc step 3 returns {out}")
        case.say(f"rows: {brief(read(uri))}")
        saved = Saved(uri)
        for label, f in {
            "upsert a=111": lambda t: t.upsert(tab([("a", "sf", 111)])),
            "delete_keys(a)": lambda t: t.delete_keys(["a"]),
            "update a": lambda t: t.update("id = 'a'", {"value": 7}),
        }.items():
            saved.back()
            ok, out = attempt(lambda f=f: f(HudiTable(uri)))
            rows = read(uri)
            keys = [r[0] for r in rows]
            case.verdict(
                len(set(keys)) == len(keys), f"{label}: {str(out)[:190]} -> {brief(rows)}"
            )

    guarded(f"D-delete {table_type} {stage_name}", body)


def staged_a(mdt, stage_name):
    """Text A about a staged write whose statuses the caller still has."""

    def body(case):
        uri = create("cow", mdt)
        keep = tempfile.mktemp(dir=WORK)
        steps = [["start", "insert", "g", keep], ["commit", "g"]]
        t = Proc(uri, steps, hk=hook("P", DONE, "p", 1, NOT_MDT))
        if not t.paused():
            case.verdict(False, f"not paused {t.end()}")
            return
        with open(keep, "rb") as f:
            instant, statuses = pickle.load(f)
        time.sleep(1.5)
        hk = STAGES[stage_name]
        Proc(uri, [["write", [("z", "sf", 0)]]], SHORT, hk).end()
        t.go()
        case.say(f"T says {t.end()[1]}; {rollback_files(uri)}")
        ok, out = attempt(lambda: HudiTable(uri).append(tab(NEXT)))
        case.say(f"append: {'DONE' if ok else out[:90]}")
        ok, out = attempt(lambda: HudiTable(uri).recommit(instant, statuses, SCHEMA))
        case.say(f"recommit(T, all statuses): {out}")
        expected = STAGED["insert"][3]
        case.say(f"rows: {brief(read(uri))}"[:120])
        exact_doc_files(uri)
        if stage_name[0] != "0":
            if isinstance(read(uri), str):
                case.say("read fails; metadata table dropped by hand")
                drop_mdt_by_hand(uri)
            ok, out = attempt(lambda: run_op(HudiTable(uri), "append", again=True))
            case.say(f"doc step 3: {out}")
        if check_rows(case, uri, expected, "doc steps"):
            later_writes(case, uri, expected, "doc steps")

    guarded(f"D-staged mdt={'yes' if mdt else 'no'} {stage_name}", body)


def main():
    with open(os.path.join(WORK, "shim.c"), "w") as f:
        f.write(SHIM)
    subprocess.run(
        ["gcc", "-shared", "-fPIC", "-O1", "-o", SO, f.name, "-ldl", "-lpthread"],
        check=True,
    )
    STAGES["4e-one-rli-log-EIO"] = hook(
        "U", r"/\.hoodie/metadata/record_index/.*\.log\.", "f", 1
    )
    jobs = []
    for table_type in ("cow", "mor"):
        for s in ("4-one-mdt-log-gone", "4r-only-rli-logs-left", "4e-one-rli-log-EIO"):
            jobs.append((delete_then_write, table_type, s))
    for mdt in (True, False):
        for s in ("0-before-inflight", "2-some-deleted", "5-before-complete"):
            jobs.append((staged_a, mdt, s))
    print(f"{len(jobs)} cases, folder {WORK}")
    with ThreadPoolExecutor(6) as pool:
        for future in [pool.submit(*job) for job in jobs]:
            future.result()
    print("\n#### full error texts, one per kind")
    for text in TEXTS.values():
        print("-", text, "\n")
    print(f"\n#### {len(BAD)} lines marked BAD")
    for line in BAD:
        print("-", line)


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "worker":
        worker(json.loads(sys.argv[2]))
    else:
        main()
