# Minimal end-to-end example

This is the shape the skill must handle end-to-end, with no manual conf editing and no tier
selection.

## 0. User request

> I have 10.0.0.1 / 10.0.0.2 / 10.0.0.3, container `mooncake_test_ctr`,
> (toolkit installed in the container). Run smoke and give me the report.

## 1. Generate the node inventory

```bash
python3 -m mooncake_store_multinode_test conf ensure \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --container mooncake_test_ctr
```

```text
conf ensure: 3 machine(s), container=mooncake_test_ctr, container_work_dir=/tmp/mcs-multinode-test, driver_work_dir=~/multinode_test/runs
  wrote   nodes.conf
nodes  : node1=10.0.0.1, node2=10.0.0.2, node3=10.0.0.3
```

`~/.config/mooncake/multinode_test/` now contains the generated `nodes.conf`:

```ini
[env]
access             = ssh
python             = python3
container          = mooncake_test_ctr
container_work_dir = /tmp/mcs-multinode-test
driver_work_dir    = ~/multinode_test/runs

[node1 10.0.0.1]
container          = -
container_work_dir = -

[node2 10.0.0.2]
container          = -
container_work_dir = -

[node3 10.0.0.3]
container          = -
container_work_dir = -
```

## 2. Inspect the inventory

```bash
python3 -m mooncake_store_multinode_test conf list
```

```text
NODE    ADDRESS           CONTAINER               CONTAINER_WORK_DIR
node1   10.0.0.1          mooncake_test_ctr        /tmp/mcs-multinode-test
node2   10.0.0.2          mooncake_test_ctr        /tmp/mcs-multinode-test
node3   10.0.0.3          mooncake_test_ctr        /tmp/mcs-multinode-test

driver_work_dir: /root/multinode_test/runs
file: /root/.config/mooncake/multinode_test/nodes.conf
```

Each case owns its process layout. For example `ST004_object_count_ceiling` declares:

```ini
[case]
nodes = node1,node2,node3

[proc master]
node   = node1
listen = node1:5001

[proc holder-a1]
node    = node2
listen  = node2:17800
segment = 8GiB
...
```

## 3. Check

```bash
python3 -m mooncake_store_multinode_test check
```

```text
checking 3 machine(s) (access=ssh)

  OK   node1       10.0.0.1       mooncake 0.3.14
  OK   node2       10.0.0.2       mooncake 0.3.14
  OK   node3       10.0.0.3       mooncake 0.3.14

  versions consistent: 0.3.14

  case layouts:
  OK   FT001_put_get_verify_zcopy  1 master(10.0.0.1:5001) / 2 holder(s) (128GiB) / 3 client(s)
  OK   ST004_object_count_ceiling   1 master(10.0.0.1:5001) / 6 holder(s) (384GiB) / 6 client(s)
  ...
```

## 4. Dry-run the gate

```bash
python3 -m mooncake_store_multinode_test run --preset smoke --dry-run
```

```text
nodes  : nodes (3 machine(s) / 3 container(s))  access=ssh
dirs   : container_work_dir=/tmp/mcs-multinode-test  driver_work_dir=/root/multinode_test/runs
cases  : FT001_put_get_verify_zcopy, FT002_put_get_verify_plain, FT003_absent_key_semantics, FT007_multi_replica_consistency, ST001_concurrency_ladder_zcopy, ST005_byte_watermark_eviction (6)

  FT001_put_get_verify_zcopy  Write, read back, verify payload
    nodes: node1, node2, node3
    - master     master   10.0.0.1:5001
    - holder-a   holder   10.0.0.2:17800          segment=64GiB
    - holder-b   holder   10.0.0.3:17800          segment=64GiB
    - client-1   client   10.0.0.1:17813
    - client-2   client   10.0.0.2:17813
    - client-3   client   10.0.0.3:17813
    round 1: 8 lanes        numjobs=2 iodepth=4 (lanes=8), fresh cluster
    checks: zero_error, max_latency
    ...
```

## 5. Run it

```bash
python3 -m mooncake_store_multinode_test run --preset smoke --run-id smoke-20261210
```

The driver rebuilds the cluster from each case's `[proc]` sections before every round. The output ends with:

```text
  PASS FT001_put_get_verify_zcopy
  PASS FT003_absent_key_semantics
  PASS FT002_put_get_verify_plain
  PASS ST001_concurrency_ladder_zcopy

summary -> ~/multinode_test/runs/smoke-20261210/summary.json
report  -> ~/multinode_test/runs/smoke-20261210/report.md
```

## 6. Fetch the report

```bash
scp host:~/multinode_test/runs/smoke-20261210/report.md \
    host:~/multinode_test/runs/smoke-20261210/summary.json \
    host:~/multinode_test/runs/smoke-20261210/plan.json \
    ./mcs_run_result/smoke-20261210/
```

Answer with `通过 n / 失败 m / 跳过 k`, the failures with numbers, and the local report path.

## 7. Not enough nodes

With only two nodes:

```bash
python3 -m mooncake_store_multinode_test conf ensure \
  --nodes 10.0.0.1,10.0.0.2 \
  --container mooncake_test_ctr
python3 -m mooncake_store_multinode_test run --preset smoke --dry-run
```

```text
nodes  : nodes (2 machine(s) / 2 container(s))  access=ssh
cases  :  (0)
         SKIP FT001_put_get_verify_zcopy: needs node3; nodes.conf has node1, node2
         SKIP FT003_absent_key_semantics: needs node3; nodes.conf has node1, node2
         SKIP FT002_put_get_verify_plain: needs node3; nodes.conf has node1, node2
         SKIP ST001_concurrency_ladder_zcopy: needs node3; nodes.conf has node1, node2
```

Every current gate case is calibrated on three nodes. Do not improvise a smaller layout; tell the
user that smoke needs `node1..node3`, and show the SKIP reasons.

## 8. Adding a case

1. Pick `function/`, `stress/` or `reliability/`, then take the next number in that directory
   (`FTnnn` / `STnnn` / `RTnnn`).
2. Copy an existing case; name the file `<id>.case`, write the same `id`, and declare
   `nodes = node1,node2,node3` plus its `[proc]` sections.
3. Add one `[round-N]` per configuration; each round restarts the cluster, and round names must be
   unique. Add `[check-N]` sections from the suite's `cases/CHECKS.md`.
4. Put thresholds in the same file.
5. `cases list`, then `run --cases <id> --dry-run`, then a short real run.

There is no `conf` field and no tier to register; the case is the experiment definition.
