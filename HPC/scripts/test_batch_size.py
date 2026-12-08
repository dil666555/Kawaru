"""Benchmark the normal preprocessing task with --batch-size 64, 128, 256, or 512.

The OSS manifest includes batch_benchmark with cumulative MassFlow call times.
Read, compute, and write stages can overlap. Dataset-task time includes its I/O.
These are application timings, including decoding and encoding, rather than disk service times.
"""

import os

if __name__ == "__main__":
    from hpc_runtime import bootstrap

    os.environ.setdefault("OSS_RESULTS_PREFIX", "hpc-batch-benchmark")
    # The supervisor and any recovery worker must also avoid business callbacks.
    os.environ.pop("ALGORITHM_FC_CALLBACK_URL", None)
    bootstrap(__file__)

import argparse
import json
import sys
from collections import defaultdict
from contextlib import ExitStack, closing, contextmanager
from functools import partial, wraps
from threading import Lock
from time import perf_counter
from unittest.mock import patch

import algorithm_processing as algorithm
import hpc_runtime as runtime


class StageTimings:
    def __init__(self):
        self.seconds = defaultdict(float)
        self.calls = defaultdict(int)
        self.lock = Lock()

    @contextmanager
    def measure(self, stage):
        started = perf_counter()
        try:
            yield
        finally:
            elapsed = perf_counter() - started
            with self.lock:
                self.seconds[stage] += elapsed
                self.calls[stage] += 1

    def wrap(self, function, stage):
        @wraps(function)
        def measured(*args, **kwargs):
            with self.measure(stage):
                return function(*args, **kwargs)
        return measured

    def wrap_batches(self, function):
        @wraps(function)
        def measured(*args, **kwargs):
            with closing(function(*args, **kwargs)) as batches:
                while True:
                    # Stop the timer before yielding to the consumer or waiting for its queue.
                    with self.measure("read_batch"):
                        batch = next(batches, None)
                    if batch is None:
                        return
                    yield batch
        return measured


def run_benchmark_pipeline(batch_size, timings, *args, **kwargs):
    # The production entry point already switches into the job's work directory.
    import massflow.preprocess as preprocess
    from massflow.data_manager import IonImageDataManagerZarr, MSDataManagerImzML, MSDataManagerZarr
    from massflow.preprocess.pipeline import flat_executor, runner

    preprocessor = preprocess.Preprocessor

    def configured_preprocessor(*params, **options):
        options["batch_size"] = batch_size
        return preprocessor(*params, **options)

    timed_methods = (
        (flat_executor, "_process_chunk", "compute_batch"),
        (runner, "run_dataset_task", "dataset_task_inclusive"),
        (MSDataManagerImzML, "load_head_data", "read_metadata"),
        (MSDataManagerZarr, "load_head_data", "read_metadata"),
        (MSDataManagerImzML, "write_flat_batch", "write_batch"),
        (MSDataManagerZarr, "write_flat_batch", "write_batch"),
        (IonImageDataManagerZarr, "write_flat_batch", "write_batch"),
        (MSDataManagerImzML, "close_writer", "finalize_output"),
        (MSDataManagerZarr, "finalize", "finalize_output"),
        (IonImageDataManagerZarr, "finalize", "finalize_output"),
    )
    with ExitStack() as stack:
        stack.enter_context(patch.object(preprocess, "Preprocessor", configured_preprocessor))
        for manager in (MSDataManagerImzML, MSDataManagerZarr):
            for method in ("flat_generator", "matrix_generator"):
                stack.enter_context(patch.object(manager, method, timings.wrap_batches(getattr(manager, method))))
        for owner, method, stage in timed_methods:
            stack.enter_context(patch.object(owner, method, timings.wrap(getattr(owner, method), stage)))
        with timings.measure("pipeline_wall"):
            run_production_pipeline(*args, **kwargs)


run_production_pipeline = algorithm._run_algorithm_pipeline


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, add_help=False)
    parser.add_argument("--batch-size", type=int, choices=(64, 128, 256, 512))
    options, task_args = parser.parse_known_args()
    sys.argv[1:] = task_args
    if "--help" in task_args or "-h" in task_args:
        parser.print_help()
        return algorithm.main()
    if options.batch_size is None:
        parser.error("--batch-size is required")

    timings = StageTimings()
    report = algorithm.report_result

    def report_benchmark(key, manifest, kind, callback_variable):
        benchmark = {
            "batch_size": options.batch_size,
            "seconds": {stage: round(seconds, 6) for stage, seconds in sorted(timings.seconds.items())},
            "timed_calls": dict(sorted(timings.calls.items())),
        }
        algorithm.logger.info("HPC batch benchmark %s", json.dumps(benchmark, sort_keys=True))
        return report(key, {**manifest, "batch_benchmark": benchmark}, kind, callback_variable)

    benchmark_pipeline = partial(run_benchmark_pipeline, options.batch_size, timings)
    with (
        patch.object(algorithm, "_run_algorithm_pipeline", benchmark_pipeline),
        patch.object(algorithm, "report_result", report_benchmark),
    ):
        return algorithm.main()


if __name__ == "__main__":
    raise SystemExit(runtime.worker_main(main))
