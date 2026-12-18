# -*- coding: utf-8 -*-
"""UMAP 内存公式合成标定作业（隔离测试镜像专用）。

不下载真实数据，直接按指定矩阵形状合成连续光谱数据，通过 MassFlow 0.1.4 的
真实 `compute_streaming_umap_embeddings` 流水线运行，以**每用例独立子进程**测量：
  1. 进程级峰值 RSS（`ru_maxrss`、`VmHWM`、50ms 采样 `VmRSS` / `RssAnon` / `RssFile`）；
  2. 分阶段峰值内存与耗时：`read_matrix`、`nn_descent`、`anchor_pca`（`_anchor_reference`）、
     `recursive_init`、`embed_sgd`、`transform`；
  3. 覆盖全量（`_FullFitUMAP`）与抽样（`UMAP` + `transform`）两类路径，解耦矩阵大小 M、
     高窄/均衡/宽矩阵长宽比、锚点样本数 A（`umap_anchor_sample_size`）及映射批大小 B
     （`transform_batch_size`）对各阶段内存峰值的贡献，并在汇总时自动拟合回归系数。

用法：
  # 镜像构建期冒烟
  python /app/umap_memory_calibrate.py --smoke-test

  # 本地离线运行（不上传 OSS）
  python /app/umap_memory_calibrate.py --suite quick --output-json /tmp/calib.json

  # INSTANT 容器运行并上传结果到 OSS
  python /app/umap_memory_calibrate.py --suite all --output-oss-key hpc-test/umap-calib/1/report.json
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import resource
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import chdir
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("umap_memory_calibrate")

MIB = 1024 * 1024


# ---------------------------------------------------------------------------
# 测试矩阵用例定义
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class CalibrationCase:
    """单个合成标定用例的参数定义。"""

    name: str
    mode: str  # "full" | "sampled"
    n_total: int
    n_fit: int
    n_features: int
    anchor_sample_size: int = 4096
    transform_batch_size: int = 1024
    seed: int = 42

    @property
    def sample_ratio(self) -> float:
        if self.mode == "full" or self.n_fit >= self.n_total:
            return 1.0
        ratio = self.n_fit / self.n_total
        # MassFlow 用 ceil(N * ratio) 计算样本数，避免浮点误差多出一行。
        if math.ceil(self.n_total * ratio) > self.n_fit:
            ratio = math.nextafter(ratio, 0.0)
        return ratio

    @property
    def matrix_mib(self) -> float:
        return round(self.n_fit * self.n_features * 4 / MIB, 2)

    @property
    def effective_anchor(self) -> int:
        return min(self.anchor_sample_size, self.n_fit)

    @property
    def anchor_matrix_mib(self) -> float:
        return round(self.effective_anchor * self.n_features * 4 / MIB, 2)

    @property
    def query_rows(self) -> int:
        if self.mode == "full" or self.n_fit >= self.n_total:
            return 0
        return min(self.transform_batch_size, max(0, self.n_total - self.n_fit))

    @property
    def query_matrix_mib(self) -> float:
        return round(self.query_rows * self.n_features * 4 / MIB, 2)


def build_suite(name: str) -> list[CalibrationCase]:
    """返回指定预设的合成用例集合。"""
    full_cases = [
        # 零矩阵截距基线
        CalibrationCase("full_base", "full", 500, 500, 200, anchor_sample_size=4096),
        # 高窄矩阵（大 N、小 F）：验证图/堆开销随 N 增长，M_a 极小
        CalibrationCase("full_tall_200m", "full", 52428, 52428, 1000, anchor_sample_size=4096),
        CalibrationCase("full_tall_800m", "full", 104857, 104857, 2000, anchor_sample_size=4096),
        CalibrationCase("full_tall_1600m", "full", 209715, 209715, 2000, anchor_sample_size=4096),
        # 均衡矩阵（典型质谱峰表）
        CalibrationCase("full_mid_400m", "full", 20971, 20971, 5000, anchor_sample_size=4096),
        CalibrationCase("full_mid_1200m", "full", 62914, 62914, 5000, anchor_sample_size=4096),
        CalibrationCase("full_mid_2400m", "full", 62914, 62914, 10000, anchor_sample_size=4096),
        # 宽矩阵（profile 光谱，F=43000）：独立变化 anchor_sample_size 解耦 M_a 系数
        CalibrationCase("full_wide_a4096", "full", 5000, 5000, 43000, anchor_sample_size=4096),
        CalibrationCase("full_wide_a1024", "full", 5000, 5000, 43000, anchor_sample_size=1024),
        CalibrationCase("full_wide_a512", "full", 5000, 5000, 43000, anchor_sample_size=512),
        # A == N_fit 分支（无 data[sample] 拷贝，理论系数 4.25 vs 5.25）
        CalibrationCase("full_wide_eq_n", "full", 3000, 3000, 43000, anchor_sample_size=4096),
        # 超宽矩阵（F=100000）
        CalibrationCase("full_ultrawide_a512", "full", 2500, 2500, 100000, anchor_sample_size=512),
        CalibrationCase("full_ultrawide_a2048", "full", 2500, 2500, 100000, anchor_sample_size=2048),
    ]

    sampled_cases = [
        # 零矩阵截距基线
        CalibrationCase("samp_base", "sampled", 1000, 500, 200, anchor_sample_size=4096, transform_batch_size=1024),
        # 高窄矩阵
        CalibrationCase("samp_tall_400m", "sampled", 209715, 104857, 1000, anchor_sample_size=4096, transform_batch_size=1024),
        CalibrationCase("samp_tall_1200m", "sampled", 314572, 157286, 2000, anchor_sample_size=4096, transform_batch_size=1024),
        # 均衡矩阵
        CalibrationCase("samp_mid_600m", "sampled", 62914, 31457, 5000, anchor_sample_size=4096, transform_batch_size=1024),
        CalibrationCase("samp_mid_1500m", "sampled", 157286, 78643, 5000, anchor_sample_size=4096, transform_batch_size=1024),
        # 复现 128 号失败作业形状（N_total=16903, N_fit=5240, F=43000）并扫描 A 与 B
        CalibrationCase("samp_job128_a4096_b4096", "sampled", 16903, 5240, 43000, anchor_sample_size=4096, transform_batch_size=4096),
        CalibrationCase("samp_job128_a4096_b1024", "sampled", 16903, 5240, 43000, anchor_sample_size=4096, transform_batch_size=1024),
        CalibrationCase("samp_job128_a2048_b1024", "sampled", 16903, 5240, 43000, anchor_sample_size=2048, transform_batch_size=1024),
        CalibrationCase("samp_job128_a1024_b1024", "sampled", 16903, 5240, 43000, anchor_sample_size=1024, transform_batch_size=1024),
        CalibrationCase("samp_job128_a512_b1024", "sampled", 16903, 5240, 43000, anchor_sample_size=512, transform_batch_size=1024),
        CalibrationCase("samp_job128_a512_b4096", "sampled", 16903, 5240, 43000, anchor_sample_size=512, transform_batch_size=4096),
        CalibrationCase("samp_job128_a512_b512", "sampled", 16903, 5240, 43000, anchor_sample_size=512, transform_batch_size=512),
        # 大未拟合行集合（低采样率 10%，验证 N_unseen 与 transform 批大小）
        CalibrationCase("samp_wide_low_ratio", "sampled", 50000, 5000, 43000, anchor_sample_size=512, transform_batch_size=1024),
        # 超宽矩阵（F=100000）扫描 transform_batch_size
        CalibrationCase("samp_ultrawide_a512_b512", "sampled", 10000, 2500, 100000, anchor_sample_size=512, transform_batch_size=512),
        CalibrationCase("samp_ultrawide_a512_b2048", "sampled", 10000, 2500, 100000, anchor_sample_size=512, transform_batch_size=2048),
    ]

    if name == "all":
        return full_cases + sampled_cases
    if name == "full":
        return full_cases
    if name == "sampled":
        return sampled_cases
    if name == "wide":
        return [c for c in (full_cases + sampled_cases) if c.n_features >= 43000 or c.name.endswith("_base")]
    if name == "quick":
        keep = {
            "full_base",
            "full_mid_400m",
            "full_wide_a4096",
            "full_wide_a512",
            "samp_base",
            "samp_job128_a4096_b4096",
            "samp_job128_a1024_b1024",
            "samp_job128_a512_b4096",
        }
        return [c for c in (full_cases + sampled_cases) if c.name in keep]
    raise ValueError(f"Unknown suite {name!r}; expected one of: all, full, sampled, wide, quick")


# ---------------------------------------------------------------------------
# 进程内存采样（/proc/self/status + ru_maxrss）与分阶段观测
# ---------------------------------------------------------------------------

def _peak_rss_mib() -> float:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(rss / MIB if sys.platform == "darwin" else rss / 1024.0, 1)


def _read_proc_status_kib() -> dict[str, int]:
    try:
        text = Path("/proc/self/status").read_text(encoding="ascii")
    except OSError:
        return {}
    result: dict[str, int] = {}
    for line in text.splitlines():
        key, _, rest = line.partition(":")
        if key in ("VmRSS", "VmHWM", "RssAnon", "RssFile"):
            result[key] = int(rest.split()[0])
    return result


class _PhaseMemoryTracker:
    """50ms 采样 /proc/self/status，按当前阶段记录 VmRSS/RssAnon 高水位。"""

    def __init__(self, interval_seconds: float = 0.05) -> None:
        self._interval = interval_seconds
        self._lock = threading.Lock()
        self._phase_stack: list[str] = ["init"]
        self._stopped = threading.Event()
        self._thread: threading.Thread | None = None
        self.overall_kib: dict[str, int] = {"VmRSS": 0, "VmHWM": 0, "RssAnon": 0, "RssFile": 0}
        self.phase_peaks_kib: dict[str, dict[str, int]] = {}
        self.phase_seconds: dict[str, float] = {}
        self._phase_entered_at: list[float] = [time.perf_counter()]

    def _record_sample(self) -> None:
        status = _read_proc_status_kib()
        if not status:
            return
        with self._lock:
            phase = self._phase_stack[-1]
            for key, value in status.items():
                if value > self.overall_kib.get(key, 0):
                    self.overall_kib[key] = value
            bucket = self.phase_peaks_kib.setdefault(
                phase, {"VmRSS": 0, "RssAnon": 0, "RssFile": 0}
            )
            for key in ("VmRSS", "RssAnon", "RssFile"):
                value = status.get(key, 0)
                if value > bucket[key]:
                    bucket[key] = value

    def start(self) -> None:
        self._record_sample()
        if not _read_proc_status_kib():
            return

        def loop() -> None:
            while not self._stopped.wait(self._interval):
                self._record_sample()

        self._thread = threading.Thread(target=loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._record_sample()
        self._stopped.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)

    def enter(self, phase: str) -> None:
        self._record_sample()
        with self._lock:
            self._phase_stack.append(phase)
            self._phase_entered_at.append(time.perf_counter())
        self._record_sample()

    def exit(self, phase: str) -> None:
        self._record_sample()
        with self._lock:
            elapsed = time.perf_counter() - self._phase_entered_at.pop()
            popped = self._phase_stack.pop()
            self.phase_seconds[popped] = round(self.phase_seconds.get(popped, 0.0) + elapsed, 3)
            if popped != phase:
                logger.warning("phase mismatch: expected %s got %s", phase, popped)

    def summary_mib(self) -> dict[str, Any]:
        to_mib = lambda kib: round(kib / 1024.0, 1)
        all_phases = dict.fromkeys((*self.phase_peaks_kib.keys(), *self.phase_seconds.keys()))
        phases = {}
        for phase in all_phases:
            peaks = self.phase_peaks_kib.get(phase)
            phases[phase] = {
                "rss_peak_mib": to_mib(peaks["VmRSS"]) if peaks else None,
                "anon_peak_mib": to_mib(peaks["RssAnon"]) if peaks else None,
                "file_peak_mib": to_mib(peaks["RssFile"]) if peaks else None,
                "seconds": self.phase_seconds.get(phase, 0.0),
            }
        overall = {k: to_mib(v) for k, v in self.overall_kib.items()} if self.overall_kib["VmRSS"] else None
        return {"overall_proc_mib": overall, "phases": phases}


# ---------------------------------------------------------------------------
# 合成 MSDataManagerZarr（零磁盘、零 OSS，直通 MassFlow 真实 UMAP 流水线）
# ---------------------------------------------------------------------------

def _build_synthetic_manager(n_total: int, n_features: int, seed: int):
    """构造继承自 MSDataManagerZarr 的内存合成数据管理器。

    生成 8 类非退化正值连续光谱模板叠加确定性噪声，按分块生成避免额外整批拷贝，
    使 PyNNDescent、recursive_init（_anchor_reference）、SGD 与 transform 的分配行为
    与真实连续 MSI 数据一致。
    """
    import numpy as np  # pylint: disable=import-outside-toplevel
    from massflow.data_manager import (  # pylint: disable=import-outside-toplevel
        MSDataManagerZarr,
        ZARR_MODE_CONTINUOUS,
    )

    n_clusters = 8
    template_rng = np.random.default_rng(seed)
    # 8 组正值簇模板（8 * F * 4 字节，F=100k 时也仅 ~3 MiB）
    templates = template_rng.gamma(1.2, 1.0, size=(n_clusters, n_features)).astype(np.float32)
    # 给每个簇制造差异化特征峰，避免 cosine 距离退化
    peak_stride = max(1, n_features // (n_clusters * 4))
    for k in range(n_clusters):
        templates[k, k::peak_stride] += np.float32(6.0 + k)

    width = max(1, int(math.isqrt(n_total)))
    height = (n_total + width - 1) // width

    def _fill_rows(indices: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        count = int(indices.size)
        matrix = np.empty((count, n_features), dtype=np.float32)
        chunk_rows = 64
        for start in range(0, count, chunk_rows):
            end = min(count, start + chunk_rows)
            sub_idx = indices[start:end]
            clusters = sub_idx % n_clusters
            # 直接写入目标切片，避免创建整批临时数组
            matrix[start:end] = templates[clusters]
            row_rng = np.random.default_rng(seed + 100003 + int(sub_idx[0]))
            noise = row_rng.random((end - start, n_features), dtype=np.float32)
            noise *= np.float32(0.25)
            matrix[start:end] += noise
            del noise
        xs = (indices % width + 1).astype(np.int32)
        ys = (indices // width + 1).astype(np.int32)
        coords = np.column_stack((xs, ys))
        return matrix, coords

    class _SyntheticReader:
        def __init__(self) -> None:
            self.n_ions = n_features
            self.n_pixels = n_total

        def read_flat_batch(self, indices: np.ndarray, *, include_mz: bool = False):
            del include_mz
            idx = np.asarray(indices, dtype=np.int64)
            matrix, coords = _fill_rows(idx)
            lengths = np.full(idx.size, n_features, dtype=np.int64)
            return None, matrix.ravel(), lengths, coords

    class _SyntheticZarrManager(MSDataManagerZarr):
        def __init__(self) -> None:
            super().__init__(filepath=None)
            self._storage_mode = ZARR_MODE_CONTINUOUS
            self._synthetic_reader = _SyntheticReader()
            self.ms.meta.continuous = True
            self.ms.meta.max_count_of_pixels_x = width
            self.ms.meta.max_count_of_pixels_y = height
            self.ms.shared_mz_list = np.linspace(100.0, 1600.0, n_features, dtype=np.float64)
            self.current_spectrum_num = n_total

        @property
        def storage_mode(self) -> str:
            return ZARR_MODE_CONTINUOUS

        def _require_reader(self):
            return self._synthetic_reader

        def _target_indices(self) -> np.ndarray:
            return np.arange(n_total, dtype=np.int64)

        def matrix_generator(self, batch_size: int = 256, include_mz: bool = False, **_kwargs):
            del include_mz
            for start in range(0, n_total, batch_size):
                end = min(n_total, start + batch_size)
                idx = np.arange(start, end, dtype=np.int64)
                matrix, coords = _fill_rows(idx)
                lengths = np.full(idx.size, n_features, dtype=np.int64)
                yield None, matrix, lengths, coords

        def close(self) -> None:
            return

    return _SyntheticZarrManager()


# ---------------------------------------------------------------------------
# 单用例隔离执行（子进程入口）
# ---------------------------------------------------------------------------

def _wrap_function(module: Any, attr: str, phase: str, tracker: _PhaseMemoryTracker) -> None:
    original = getattr(module, attr)

    def wrapped(*args, **kwargs):
        tracker.enter(phase)
        try:
            return original(*args, **kwargs)
        finally:
            tracker.exit(phase)

    setattr(module, attr, wrapped)


def _run_single_case(case: CalibrationCase, result_path: Path, *, numba_threads: int | None) -> int:
    """在独立子进程中执行单个合成用例并把测量结果写入 JSON 文件。"""
    resolved_result = result_path.resolve()
    tracker = _PhaseMemoryTracker(interval_seconds=0.05)
    tracker.start()

    started = time.perf_counter()
    # MassFlow 导入时会在当前工作目录建 logs/；容器 /app 为 root 只读，必须先切到临时目录再导入。
    with tempfile.TemporaryDirectory(prefix=f"umap-calib-{case.name}-") as work_dir, chdir(work_dir):
        import numba  # pylint: disable=import-outside-toplevel
        import umap.label_prop as label_prop_mod  # pylint: disable=import-outside-toplevel
        import umap.umap_ as umap_mod  # pylint: disable=import-outside-toplevel
        import massflow.segmentation.umap_kmeans as umap_kmeans_mod  # pylint: disable=import-outside-toplevel

        if numba_threads is not None and numba_threads > 0:
            numba.set_num_threads(min(numba_threads, numba.config.NUMBA_NUM_THREADS))

        # 轻量级阶段打点，不改变 MassFlow / UMAP / PyNNDescent 自身的任何分配行为
        _wrap_function(umap_kmeans_mod, "_read_umap_sample_matrix", "read_matrix", tracker)
        _wrap_function(umap_mod, "nearest_neighbors", "nn_descent", tracker)
        _wrap_function(label_prop_mod, "_anchor_reference", "anchor_pca", tracker)
        _wrap_function(umap_mod, "recursive_init", "recursive_init", tracker)
        _wrap_function(umap_mod, "optimize_layout_euclidean", "embed_sgd", tracker)
        _wrap_function(umap_kmeans_mod, "_transform_unseen_spectra", "transform", tracker)

        tracker.enter("build_manager")
        dm = _build_synthetic_manager(case.n_total, case.n_features, case.seed)
        tracker.exit("build_manager")

        embeddings, coordinates = umap_kmeans_mod.compute_streaming_umap_embeddings(
            dm,
            n_components=3,
            metric="cosine",
            n_neighbors=15,
            min_dist=0.1,
            spread=1.0,
            umap_init="recursive",
            umap_compatibility_layout=False,
            umap_anchor_sample_size=case.anchor_sample_size,
            umap_verbose=True,
            sample_ratio=case.sample_ratio,
            transform_batch_size=case.transform_batch_size,
            random_state=None,
        )
        out_shape = list(embeddings.shape)
        coords_shape = list(coordinates.shape)
        del embeddings, coordinates
        dm.close()

    total_seconds = round(time.perf_counter() - started, 3)
    tracker.stop()
    mem = tracker.summary_mib()
    peak_rss = _peak_rss_mib()
    vm_hwm = (mem["overall_proc_mib"] or {}).get("VmHWM")

    record = {
        **asdict(case),
        "sample_ratio": case.sample_ratio,
        "matrix_mib": case.matrix_mib,
        "effective_anchor": case.effective_anchor,
        "anchor_matrix_mib": case.anchor_matrix_mib,
        "anchor_equals_fit": case.effective_anchor == case.n_fit,
        "query_rows": case.query_rows,
        "query_matrix_mib": case.query_matrix_mib,
        "status": "ok",
        "returncode": 0,
        "total_seconds": total_seconds,
        "peak_rss_mib": peak_rss,
        "vm_hwm_mib": vm_hwm,
        "overall_proc_mib": mem["overall_proc_mib"],
        "phases": mem["phases"],
        "output_shape": out_shape,
        "coordinates_shape": coords_shape,
        "numba_threads": numba.get_num_threads(),
        "major_faults": resource.getrusage(resource.RUSAGE_SELF).ru_majflt,
    }
    resolved_result.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0


# ---------------------------------------------------------------------------
# 分阶段线性回归与上包络拟合
# ---------------------------------------------------------------------------

def _ols_and_envelope(rows: list[dict], target_fn, feature_names: list[str], feature_fn) -> dict | None:
    """对给定阶段数据做最小二乘拟合，并给出覆盖全部样本点的上包络截距修正。"""
    import numpy as np  # pylint: disable=import-outside-toplevel

    xs: list[list[float]] = []
    ys: list[float] = []
    labels: list[str] = []
    for row in rows:
        y = target_fn(row)
        if y is None or y <= 0:
            continue
        xs.append(feature_fn(row))
        ys.append(float(y))
        labels.append(row["name"])
    if len(ys) < len(feature_names) + 1:
        return None

    X = np.asarray(xs, dtype=np.float64)
    y = np.asarray(ys, dtype=np.float64)
    coef, *_ = np.linalg.lstsq(X, y, rcond=None)
    pred = X @ coef
    residuals = y - pred
    max_pos_residual = float(np.max(residuals))
    max_neg_residual = float(np.min(residuals))
    ss_res = float(np.sum(residuals ** 2))
    ss_tot = float(np.sum((y - np.mean(y)) ** 2))
    r2 = 1.0 - ss_res / ss_tot if ss_tot > 0 else 1.0
    worst_idx = int(np.argmax(residuals))
    return {
        "n_samples": len(ys),
        "features": feature_names,
        "coef": {name: round(float(val), 4) for name, val in zip(feature_names, coef)},
        "r2": round(r2, 4),
        "rmse_mib": round(float(np.sqrt(np.mean(residuals ** 2))), 1),
        "max_underpredict_mib": round(max(0.0, max_pos_residual), 1),
        "max_underpredict_case": labels[worst_idx],
        "max_overpredict_mib": round(abs(min(0.0, max_neg_residual)), 1),
        "envelope_intercept_mib": round(float(coef[0] + max(0.0, max_pos_residual)), 1),
    }


def fit_phase_models(results: list[dict]) -> dict[str, Any]:
    """分别拟合全量与抽样模式下的 NN、Anchor PCA 与 Transform 阶段峰值模型。"""
    ok = [r for r in results if r.get("status") == "ok"]
    full = [r for r in ok if r["mode"] == "full"]
    sampled = [r for r in ok if r["mode"] == "sampled"]

    def phase_rss(phase: str):
        def getter(row: dict) -> float | None:
            info = (row.get("phases") or {}).get(phase)
            return info["rss_peak_mib"] if info else None
        return getter

    def anchor_effective_term(row: dict) -> float:
        # A < N_fit 时多一份 data[sample] 拷贝（约 5.25x vs 4.25x）
        return row["anchor_matrix_mib"] * (1.0 if not row["anchor_equals_fit"] else 4.25 / 5.25)

    return {
        "full_nn_descent": _ols_and_envelope(
            full,
            phase_rss("nn_descent"),
            ["intercept_mib", "matrix_mib", "n_fit_per_100k"],
            lambda r: [1.0, r["matrix_mib"], r["n_fit"] / 100_000.0],
        ),
        "full_anchor_pca": _ols_and_envelope(
            full,
            phase_rss("anchor_pca"),
            ["intercept_mib", "matrix_mib", "anchor_eff_mib"],
            lambda r: [1.0, r["matrix_mib"], anchor_effective_term(r)],
        ),
        "sampled_nn_descent": _ols_and_envelope(
            sampled,
            phase_rss("nn_descent"),
            ["intercept_mib", "matrix_mib", "n_fit_per_100k"],
            lambda r: [1.0, r["matrix_mib"], r["n_fit"] / 100_000.0],
        ),
        "sampled_anchor_pca": _ols_and_envelope(
            sampled,
            phase_rss("anchor_pca"),
            ["intercept_mib", "matrix_mib", "anchor_eff_mib"],
            lambda r: [1.0, r["matrix_mib"], anchor_effective_term(r)],
        ),
        "sampled_transform": _ols_and_envelope(
            sampled,
            phase_rss("transform"),
            ["intercept_mib", "matrix_mib", "query_matrix_mib", "n_total_per_100k"],
            lambda r: [1.0, r["matrix_mib"], r["query_matrix_mib"], r["n_total"] / 100_000.0],
        ),
        "full_overall_peak_rss": _ols_and_envelope(
            full,
            lambda r: r["peak_rss_mib"],
            ["intercept_mib", "matrix_mib", "anchor_eff_mib"],
            lambda r: [1.0, r["matrix_mib"], anchor_effective_term(r)],
        ),
        "sampled_overall_peak_rss": _ols_and_envelope(
            sampled,
            lambda r: r["peak_rss_mib"],
            ["intercept_mib", "matrix_mib", "anchor_eff_mib", "query_matrix_mib"],
            lambda r: [1.0, r["matrix_mib"], anchor_effective_term(r), r["query_matrix_mib"]],
        ),
    }


def format_summary_table(results: list[dict]) -> str:
    """格式化 Markdown 汇总表，便于直接在作业日志里核对各阶段峰值。"""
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


# ---------------------------------------------------------------------------
# 编排入口：逐用例拉起隔离子进程 + 拟合 + 可选上传 OSS
# ---------------------------------------------------------------------------

def _environment_info() -> dict[str, Any]:
    from importlib.metadata import version  # pylint: disable=import-outside-toplevel

    packages = ("massflow", "umap-learn", "pynndescent", "numba", "numpy", "scipy", "scikit-learn")
    versions = {}
    for pkg in packages:
        try:
            versions[pkg] = version(pkg)
        except Exception:  # pylint: disable=broad-except
            versions[pkg] = "missing"
    return {
        "image_git_sha": os.environ.get("IMAGE_GIT_SHA"),
        "memory_limit_mb": os.environ.get("MEMORY_LIMIT_MB"),
        "cpu_count": os.cpu_count(),
        "python": sys.version.split()[0],
        "packages": versions,
    }


def _upload_report_oss(key: str, payload: dict) -> None:
    import hpc_io  # pylint: disable=import-outside-toplevel

    missing = hpc_io.missing_oss_environment()
    if missing:
        raise RuntimeError(f"Missing OSS env vars for upload: {', '.join(missing)}")
    body = json.dumps(payload, ensure_ascii=False, indent=2)
    result = hpc_io.oss_request(hpc_io.bucket().put_object, key, body, target=key)
    logger.info("calibration report uploaded key=%r request_id=%s", key, result.request_id)


def _run_suite(
    cases: list[CalibrationCase],
    *,
    numba_threads: int | None,
    case_timeout: int,
    output_json: str | None,
    output_oss_key: str | None,
    require_all_ok: bool = False,
) -> int:
    started = time.perf_counter()
    results: list[dict] = []
    script_path = str(Path(__file__).resolve())

    logger.info("Starting UMAP synthetic calibration: %d cases, env=%s", len(cases), _environment_info())
    with tempfile.TemporaryDirectory(prefix="umap-calib-results-") as result_dir:
        for index, case in enumerate(cases, start=1):
            result_file = Path(result_dir) / f"{index:02d}_{case.name}.json"
            logger.info(
                "[%d/%d] running %s (mode=%s N=%d fit=%d F=%d A=%d B=%d M=%.1fMiB M_a=%.1fMiB M_q=%.1fMiB)",
                index, len(cases), case.name, case.mode, case.n_total, case.n_fit,
                case.n_features, case.effective_anchor, case.transform_batch_size,
                case.matrix_mib, case.anchor_matrix_mib, case.query_matrix_mib,
            )
            cmd = [
                sys.executable,
                script_path,
                "--run-case",
                json.dumps(asdict(case), separators=(",", ":")),
                "--case-result-file",
                str(result_file),
            ]
            if numba_threads is not None:
                cmd += ["--numba-threads", str(numba_threads)]

            case_started = time.perf_counter()
            try:
                completed = subprocess.run(
                    cmd,
                    check=False,
                    timeout=case_timeout,
                    text=True,
                )
                returncode = completed.returncode
                timed_out = False
            except subprocess.TimeoutExpired:
                returncode = 124
                timed_out = True

            elapsed = round(time.perf_counter() - case_started, 3)
            if returncode == 0 and result_file.is_file():
                record = json.loads(result_file.read_text(encoding="utf-8"))
                results.append(record)
                logger.info(
                    "[%d/%d] DONE %s peak_rss=%.1fMiB phases=%s seconds=%.1f",
                    index, len(cases), case.name, record["peak_rss_mib"],
                    {k: v["rss_peak_mib"] for k, v in (record.get("phases") or {}).items()},
                    record["total_seconds"],
                )
            else:
                status = (
                    "timeout" if timed_out
                    else ("oom_or_sigkill" if returncode in (-9, 137) else f"failed_{returncode}")
                )
                record = {
                    **asdict(case),
                    "sample_ratio": case.sample_ratio,
                    "matrix_mib": case.matrix_mib,
                    "effective_anchor": case.effective_anchor,
                    "anchor_matrix_mib": case.anchor_matrix_mib,
                    "anchor_equals_fit": case.effective_anchor == case.n_fit,
                    "query_rows": case.query_rows,
                    "query_matrix_mib": case.query_matrix_mib,
                    "status": status,
                    "returncode": returncode,
                    "total_seconds": elapsed,
                }
                results.append(record)
                logger.error("[%d/%d] FAILED %s status=%s returncode=%s seconds=%.1f",
                             index, len(cases), case.name, status, returncode, elapsed)

    fits = fit_phase_models(results)
    table = format_summary_table(results)
    all_ok = bool(results) and all(r["status"] == "ok" for r in results)
    any_ok = any(r["status"] == "ok" for r in results)
    report = {
        "is_success": all_ok if require_all_ok else any_ok,
        "all_cases_ok": all_ok,
        "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "total_seconds": round(time.perf_counter() - started, 3),
        "environment": _environment_info(),
        "results": results,
        "fits": fits,
    }

    print("\n=== UMAP Synthetic Memory Calibration Summary ===\n" + table + "\n", flush=True)
    print("=== Fitted Phase Models ===\n" + json.dumps(fits, indent=2, ensure_ascii=False) + "\n", flush=True)

    if output_json:
        out_path = Path(output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        logger.info("calibration report saved locally: %s", out_path)

    if output_oss_key:
        _upload_report_oss(output_oss_key, report)

    return 0 if report["is_success"] else 2


def _smoke_test() -> int:
    """镜像构建期冒烟：用极小全量与抽样矩阵验证完整子进程链路和拟合函数。"""
    cases = [
        CalibrationCase("smoke_full", "full", 80, 80, 64, anchor_sample_size=32),
        CalibrationCase("smoke_sampled", "sampled", 120, 60, 64, anchor_sample_size=32, transform_batch_size=32),
    ]
    return _run_suite(
        cases,
        numba_threads=None,
        case_timeout=180,
        output_json=None,
        output_oss_key=None,
        require_all_ok=True,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Synthetic UMAP memory formula calibration job")
    parser.add_argument("--suite", default="all", choices=("all", "full", "sampled", "wide", "quick"),
                        help="预设测试矩阵集合（默认 all）")
    parser.add_argument("--cases-json", help="自定义用例 JSON 列表，覆盖 --suite")
    parser.add_argument("--numba-threads", type=int, default=None, help="显式限制每个子进程的 Numba 线程数")
    parser.add_argument("--case-timeout", type=int, default=1800, help="单用例超时秒数（默认 1800）")
    parser.add_argument("--output-json", help="本地保存完整 JSON 报告路径")
    parser.add_argument("--output-oss-key", help="上传完整 JSON 报告到的 OSS 相对 key")
    parser.add_argument("--smoke-test", action="store_true", help="构建期极小合成冒烟测试")
    # 子进程内部参数
    parser.add_argument("--run-case", help=argparse.SUPPRESS)
    parser.add_argument("--case-result-file", help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.run_case:
        if not args.case_result_file:
            parser.error("--run-case requires --case-result-file")
        case = CalibrationCase(**json.loads(args.run_case))
        return _run_single_case(case, Path(args.case_result_file), numba_threads=args.numba_threads)

    if args.smoke_test:
        return _smoke_test()

    if args.cases_json:
        cases = [CalibrationCase(**item) for item in json.loads(args.cases_json)]
    else:
        cases = build_suite(args.suite)

    return _run_suite(
        cases,
        numba_threads=args.numba_threads,
        case_timeout=args.case_timeout,
        output_json=args.output_json,
        output_oss_key=args.output_oss_key,
    )


if __name__ == "__main__":
    raise SystemExit(main())
