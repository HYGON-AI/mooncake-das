# Minimal end-to-end example

This is the shape the skill must handle end-to-end, with no manual conf editing and no tier
selection.

## 0. User request

> I have 10.1.12.70 / 10.1.12.72 / 10.1.12.73, container `pzm_mooncake_test_1120`,
> repo `/workspace/mooncake-das` inside each container. Run smoke and give me the report.

## 1. Generate the node inventory

```bash
python3 <suite>/driver/mcs_ctl.py conf ensure \
  --nodes 10.1.12.70,10.1.12.72,10.1.12.73 \
  --container pzm_mooncake_test_1120 \
  --repo /workspace/mooncake-das
```

```text
conf ensure: 3 machine(s), container=pzm_mooncake_test_1120, repo=/workspace/mooncake-das
  wrote   nodes.conf
nodes  : node1=10.1.12.70, node2=10.1.12.72, node3=10.1.12.73
```

`conf/` now contains only `nodes.conf`:

```ini
[env]
access    = ssh
python    = python3
container = pzm_mooncake_test_1120
repo      = /workspace/mooncake-das

[node1 10.1.12.70]
container = -
repo      = -

[node2 10.1.12.72]
container = -
repo      = -

[node3 10.1.12.73]
container = -
repo      = -
```

## 2. Inspect the inventory

```bash
python3 <suite>/driver/mcs_ctl.py conf list
```

```text
NODE    ADDRESS           CONTAINER               REPO
node1   10.1.12.70        pzm_mooncake_test_1120  /workspace/mooncake-das
node2   10.1.12.72        pzm_mooncake_test_1120  /workspace/mooncake-das
node3   10.1.12.73        pzm_mooncake_test_1120  /workspace/mooncake-das
```

Each case owns its process layout. For example `ST002_object_count_ceiling` declares:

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
python3 <suite>/driver/mcs_ctl.py check
```

```text
checking 3 machine(s) (access=ssh)

  OK   node1       10.1.12.70       mooncake 0.3.14
  OK   node2       10.1.12.72       mooncake 0.3.14
  OK   node3       10.1.12.73       mooncake 0.3.14

  versions consistent: 0.3.14

  case layouts:
  OK   FT001_put_get_verify  1 master(10.1.12.70:5001) / 2 holder(s) (128GiB) / 3 client(s)
  OK   ST002_object_count_ceiling   1 master(10.1.12.70:5001) / 4 holder(s) (32GiB) / 4 client(s)
  ...
```

## 4. Dry-run the gate

```bash
python3 <suite>/driver/mcs_ctl.py run --preset smoke --dry-run
```

```text
nodes  : nodes (3 machine(s) / 3 container(s))  access=ssh
cases  : FT001_put_get_verify, FT002_put_remove_verify, FT004_small_value_64b, ST001_concurrency_ladder (4)

  FT001_put_get_verify  Write, read back, verify payload
    nodes: node1, node2, node3
    - master     master   10.1.12.70:5001
    - holder-a   holder   10.1.12.72:17800          segment=64GiB
    - holder-b   holder   10.1.12.73:17800          segment=64GiB
    - client-1   client   10.1.12.70:17813
    - client-2   client   10.1.12.72:17813
    - client-3   client   10.1.12.73:17813
    round 1: 8 lanes        numjobs=2 iodepth=4 (lanes=8), fresh cluster
    checks: zero_error, max_p99
    ...
```

## 5. Run it

```bash
python3 <suite>/driver/mcs_ctl.py run --preset smoke --run-id smoke-20261210
```

The driver rebuilds the cluster from each case's `[proc]` sections before every round. The output ends with:

```text
  PASS FT001_put_get_verify
  PASS FT002_put_remove_verify
  PASS FT004_small_value_64b
  PASS ST001_concurrency_ladder

summary -> <repo-parent>/mcs_run_result/smoke-20261210/summary.json
report  -> <repo-parent>/mcs_run_result/smoke-20261210/report.md
```

## 6. Fetch the report

```bash
scp host:<repo-parent>/mcs_run_result/smoke-20261210/report.md \
    host:<repo-parent>/mcs_run_result/smoke-20261210/summary.json \
    host:<repo-parent>/mcs_run_result/smoke-20261210/plan.json \
    ./mcs_run_result/smoke-20261210/
```

Answer with `通过 n / 失败 m / 跳过 k`, the failures with numbers, and the local report path.

## 7. Not enough nodes

With only two nodes:

```bash
python3 <suite>/driver/mcs_ctl.py conf ensure \
  --nodes 10.1.12.70,10.1.12.72 \
  --container pzm_mooncake_test_1120 --repo /workspace/mooncake-das
python3 <suite>/driver/mcs_ctl.py run --preset smoke --dry-run
```

```text
nodes  : nodes (2 machine(s) / 2 container(s))  access=ssh
cases  :  (0)
         SKIP FT001_put_get_verify: needs node3; nodes.conf has node1, node2
         SKIP FT002_put_remove_verify: needs node3; nodes.conf has node1, node2
         SKIP FT004_small_value_64b: needs node3; nodes.conf has node1, node2
         SKIP ST001_concurrency_ladder: needs node3; nodes.conf has node1, node2
```

Every current gate case is calibrated on three nodes. Do not improvise a smaller layout; tell the
user that smoke needs `node1..node3`, and show the SKIP reasons.

## 8. Adding a case

1. Pick `functional/`, `stress/` or `reliability/`, then take the next number in that directory
   (`FTnnn` / `STnnn` / `RTnnn`).
2. Copy an existing case; name the file `<id>.case`, write the same `id`, and declare
   `nodes = node1,node2,node3` plus its `[proc]` sections.
3. Add one `[round-N]` per configuration; each round restarts the cluster, and round names must be
   unique. Add `[check-N]` sections from the suite's `cases/CHECKS.md`.
4. Put thresholds in the same file.
5. `cases list`, then `run --cases <id> --dry-run`, then a short real run.

There is no `conf` field and no tier to register; the case is the experiment definition.
