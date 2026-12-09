# Minimal example: three nodes, smoke, report

This is the shape the skill must handle end-to-end, with no manual conf editing.

## 0. The request

> 我有 10.1.12.70 / 10.1.12.72 / 10.1.12.73 三个节点，容器是 pzm_mooncake_test_1120，
> 用 .73 上 mooncake-das 里的 stability skill 跑一下 smoke，把最终报告给我。

The agent runs on the host/login node (not inside the container). `<suite>` is
`<host-workdir>/mooncake-das/mooncake-store/tests/e2e/stability`.

## 1. Generate the tiers

```bash
python3 <suite>/driver/mcs_ctl.py conf ensure \
  --nodes 10.1.12.70,10.1.12.72,10.1.12.73 \
  --container pzm_mooncake_test_1120 \
  --repo /workspace/mooncake-das
```

```
conf ensure: 3 machine(s), container=pzm_mooncake_test_1120, repo=/workspace/mooncake-das
  ok      s1   nodes.s1.conf (matches the requested topology)
  ok      s2   nodes.s2.conf (matches the requested topology)
  ok      s3   nodes.s3.conf (matches the requested topology)
  ok      meta3  nodes.meta3.conf (matches the requested topology)
generated: s1, s2, s3, meta3
```

No files are edited by the user. If the nodes change, run the same command with the new list.

## 2. Check

```bash
python3 <suite>/driver/mcs_ctl.py check
```

No `--conf`: every generated tier is checked, then the case bindings. A healthy run ends with
`check_rc=0` and `OK` for all bindings.

## 3. Dry-run the gate

```bash
python3 <suite>/driver/mcs_ctl.py run --preset smoke --dry-run
```

```
conf   : s3 (inferred from the selected cases)
env    : conf=s3 (3 machines / 3 containers)  master=10.1.12.70:5001 ...
cases  : TC-BASIC-01, TC-BASIC-02, TC-BASIC-04, TC-CONC-01 (4)
```

The tier is inferred; no `--conf` is needed.

## 4. Run it

```bash
python3 <suite>/driver/mcs_ctl.py run --preset smoke --run-id smoke-20261209
```

```
  PASS TC-BASIC-01
  PASS TC-BASIC-02
  PASS TC-BASIC-04
  PASS TC-CONC-01
summary -> .../mcs_run_result/smoke-20261209/summary.json
report  -> .../mcs_run_result/smoke-20261209/report.md
```

For anything over ~5 minutes add `--detach`; then wait for `summary.json` instead of polling an
empty `driver.log`.

## 5. Fetch and answer

```bash
scp host:<repo-parent>/mcs_run_result/smoke-20261209/report.md \
    host:<repo-parent>/mcs_run_result/smoke-20261209/summary.json \
    host:<repo-parent>/mcs_run_result/smoke-20261209/plan.json \
    ./mcs_run_result/smoke-20261209/
```

Answer in one block:

> 通过 4 / 失败 0 / 跳过 0，smoke 门禁 PASS。
> 主要数字：BASIC-01 33,581 kv/s（p99 9.12ms）、CONC-01 2,113/6,238/6,826 req/s。
> 报告：`./mcs_run_result/smoke-20261209/report.md`

## 6. The same request on two nodes

```bash
conf ensure --nodes 10.1.12.70,10.1.12.72 --container ... --repo ...
# s1, s2 generated; s3 and meta3 are renamed .unavailable.

run --preset smoke --dry-run
# FATAL: none of the selected cases has a generated tier:
#   TC-BASIC-01: tier s3 needs 3 machine(s)
#   ...
```

Do not improvise a smaller topology for a case calibrated on `s3`. Tell the user: smoke needs at
least 3 machines, and list the cases that cannot run.

## 7. A gate that mixes tiers

If a gate contains cases on `s3` and `meta3` and both are generated, `run` refuses:

```
FATAL: selected cases span tiers s3, meta3; a run targets one tier.
```

Split by tier, or pass `--conf`:

```bash
run --preset release --conf s3
run --preset nightly --conf meta3
```

If `meta3` was not generated (fewer machines), the `s3` cases run and the `meta3` cases appear as
`SKIP ... tier meta3 is not generated (needs 3 machine(s))`.

## 8. A failure

```
  FAIL TC-CONC-01  failed=['latency_per_lane']
        latency_per_lane: {"growth": 6.2, "limit": 3.0, "series": [1.6, 3.1, 9.9]}
```

Report, do not dump:

> TC-CONC-01 失败：`latency_per_lane` 增长 6.2 倍（阈值 3.0），归一化延迟 1.6 → 3.1 → 9.9。
> 32 lanes 时不是单纯排队，更像服务端争用。证据见 `report.md` 的判据明细和 `TC-CONC-01/`。

## 9. Things to refuse

| User says | Correct response |
|---|---|
| "帮我装 pyyaml / 重新编译 wheel" | Environment is user-owned; report the exact `check` failure |
| "把 ssh key 拷进容器让它能 ssh" | Refuse; run the driver on the host, or use `access = exec` |
| "再开一个 run 并行跑" | Refuse; `.run.lock` blocks overlapping node sets, and two runs pkill each other's master |
| "把阈值改成 10 让它过" | Thresholds live in `cases/*.case`; first decide whether it is a measurement or a regression |
