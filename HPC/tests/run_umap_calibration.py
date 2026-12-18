# /// script
# requires-python = ">=3.12"
# dependencies = [
#   "alibabacloud-credentials==1.0.12",
#   "alibabacloud-ehpcinstant20230701==4.1.0",
#   "alibabacloud-sts20150401==1.2.0",
#   "alibabacloud-tea-openapi==0.4.6",
#   "oss2==2.19.1",
# ]
# ///
"""提交合成 UMAP 内存公式标定作业到真实 E-HPC INSTANT 实例并回收拟合报告。

用法：
    # 先演练核对镜像、规格和参数（不提交、不计费）
    uv run HPC/tests/run_umap_calibration.py --image-sha <40位提交号> --suite all

    # 真实提交到 INSTANT（默认 8 vCPU / 32 GiB，可按需调整）
    uv run HPC/tests/run_umap_calibration.py --image-sha <40位提交号> --suite all --submit
"""

import argparse
import json
import re
import sys
import time
from pathlib import Path

import instant_support as support


def _format_table(results: list[dict]) -> str:
    headers = (
        "| case | mode | N_tot | N_fit | F | A | B | M | M_a | M_q | "
        "peak_rss | nn_rss | anc_rss | tr_rss | sec | status |"
    )
    sep = (
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | "
        "---: | ---: | ---: | ---: | ---: | --- |"
    )
    lines = [headers, sep]
    for r in results:
        phases = r.get("phases") or {}
        nn = phases.get("nn_descent", {}).get("rss_peak_mib", "-")
        anc = phases.get("anchor_pca", {}).get("rss_peak_mib", "-")
        tr = phases.get("transform", {}).get("rss_peak_mib", "-")
        lines.append(
            f"| {r['name']} | {r['mode']} | {r['n_total']} | {r['n_fit']} | {r['n_features']} "
            f"| {r['effective_anchor']} | {r['transform_batch_size']} "
            f"| {r['matrix_mib']:.1f} | {r['anchor_matrix_mib']:.1f} | {r['query_matrix_mib']:.1f} "
            f"| {r.get('peak_rss_mib', '-')} | {nn} | {anc} | {tr} "
            f"| {r.get('total_seconds', '-')} | {r['status']} |"
        )
    return "\n".join(lines)


def run(args: argparse.Namespace) -> None:
    support.load_env_file()
    config = support.load_config()
    bucket_name = args.bucket or config["oss_bucket"]
    resources: dict = {
        "cores": args.cores,
        "memory_gib": args.memory_gib,
        "system_disk_gib": 100,
    }
    if args.instance_type:
        resources["instance_types"] = [args.instance_type]
        resources["fallback_any_type"] = False
    config.update(oss_bucket=bucket_name, resources=resources)

    image = f"{config['image']}:umap-calib-{args.image_sha}"
    run_id = time.time_ns() // 1000
    output_prefix = f"{config['test_prefix']}/umap-calibration/{run_id}"
    report_key = f"{output_prefix}/report.json"

    container_args = [
        "--suite", args.suite,
        "--output-oss-key", report_key,
    ]
    if args.numba_threads is not None:
        container_args += ["--numba-threads", str(args.numba_threads)]

    print(
        f"image={image}\n"
        f"resources={resources}\n"
        f"suite={args.suite} args={container_args}\n"
        f"report=oss://{bucket_name}/{report_key}",
        flush=True,
    )
    if not args.submit:
        print("dry-run only; pass --submit to submit a real billed INSTANT job.", flush=True)
        return

    policy = support.oss_session_policy(bucket_name, [output_prefix], output_prefix)
    credentials = support.assume_oss_role(
        support.make_sts_client(config["region"]), config, run_id, policy,
    )
    bucket = support.make_bucket(credentials, config)

    env = support.credential_env_vars(credentials, {
        "OSS_BUCKET_NAME": bucket_name,
        "OSS_ENDPOINT_URL": config["oss_endpoint"],
        "MEMORY_LIMIT_MB": str(args.memory_gib * 1024),
    })
    request = support.build_create_job_request(
        config,
        image,
        job_name=f"umap-calib-{run_id}",
        description=f"Synthetic UMAP memory formula calibration ({args.suite})",
        command=["python", "/app/umap_memory_calibrate.py"],
        args=container_args,
        env_vars=env,
    )
    client = support.make_client(config["region"])
    job_id = support.submit_job(client, config, request)
    print(f"submitted job_id={job_id} run_id={run_id}", flush=True)

    info = support.wait_for_job(
        client, job_id, timeout_seconds=args.timeout_seconds, poll_seconds=15,
    )
    state = info.get("Status")
    if state not in support.SUCCESS_STATES:
        raise RuntimeError(f"job {job_id} ended in {state}: {support.failure_reasons(info)}")

    report = support.get_object_json(bucket, report_key)
    outcome = Path(__file__).resolve().parents[1] / "outcome" / "umap-calibration" / f"{run_id}.json"
    outcome.parent.mkdir(parents=True, exist_ok=True)
    outcome.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    print("\n=== UMAP Synthetic Memory Calibration Summary ===", flush=True)
    print(_format_table(report.get("results") or []), flush=True)
    print("\n=== Fitted Phase Models ===", flush=True)
    print(json.dumps(report.get("fits"), indent=2, ensure_ascii=False), flush=True)
    print(f"\nsaved={outcome}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image-sha", required=True, help="隔离标定镜像对应的 40 位提交号")
    parser.add_argument("--suite", default="all", choices=("all", "full", "sampled", "wide", "quick"),
                        help="标定用例集（默认 all）")
    parser.add_argument("--cores", type=int, default=8, help="INSTANT 实例 vCPU 数（默认 8）")
    parser.add_argument("--memory-gib", type=int, default=32, help="INSTANT 实例内存 GiB（默认 32）")
    parser.add_argument("--instance-type", help="可选：显式指定 ECS 规格，如 ecs.c9ae.2xlarge")
    parser.add_argument("--numba-threads", type=int, default=None, help="可选：限制容器内 Numba 线程数")
    parser.add_argument("--bucket", help="可选：覆盖 instant.local.json 中的 oss_bucket")
    parser.add_argument("--timeout-seconds", type=int, default=7200, help="轮询超时秒数（默认 7200）")
    parser.add_argument("--submit", action="store_true", help="真实提交计费 INSTANT 作业")
    options = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{40}", options.image_sha):
        parser.error("--image-sha 必须是 40 位十六进制提交号")
    try:
        run(options)
    except Exception as exc:  # SDK 报文可能含敏感凭证，仅打印脱敏摘要。
        print(support.error_summary(exc), file=sys.stderr)
        sys.exit(1)
