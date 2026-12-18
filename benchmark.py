"""Launch isolated MPI trials and optionally append one CSV row per trial."""

import argparse
import csv
import json
import math
import secrets
import statistics
import subprocess
import sys
from pathlib import Path


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-n", "--processes", type=int, required=True)
    parser.add_argument("-p", "--proposers", type=int, required=True)
    parser.add_argument("-f", "--failures", type=int, default=0)
    parser.add_argument(
        "--allow-over-quorum",
        action="store_true",
        help="Allow enough failures to lose the original majority",
    )
    parser.add_argument(
        "--fail-min", type=int, default=1, help="Earliest failure in processed messages"
    )
    parser.add_argument(
        "--fail-max", type=int, default=2, help="Latest failure in processed messages"
    )
    parser.add_argument(
        "--timeout", type=float, default=10, help="Trial cutoff in seconds"
    )
    parser.add_argument("--seed", type=int, help="First seed, incremented per trial")
    parser.add_argument("--trials", type=int, default=1)
    parser.add_argument("--output", type=Path, help="Append results to this CSV")
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Show live proposals, decisions and failures",
    )
    parser.add_argument(
        "--trace",
        action="store_true",
        help="Include outgoing messages (implies --demo)",
    )
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)
    if not 1 <= args.proposers <= args.processes:
        parser.error("Require 1 <= proposers <= processes")
    if not 0 <= args.failures <= args.processes:
        parser.error("Require 0 <= failures <= processes")
    if args.failures > (args.processes - 1) // 2 and not args.allow_over_quorum:
        parser.error(
            "Failures could remove the majority. Use --allow-over-quorum to opt in."
        )
    if not 1 <= args.fail_min <= args.fail_max:
        parser.error("Require 1 <= fail-min <= fail-max")
    if args.trials < 1 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("Trials and timeout must be positive and finite")
    if args.seed is None:
        args.seed = secrets.randbits(32)
    return args


def launch(config):
    command = [
        "mpiexec",
        "-n",
        str(config["processes"]),
        sys.executable,
        "-m",
        "benchmarks.experiment",
        json.dumps(config),
    ]
    # Separate guard for a stalled launcher or a rank stuck in MPI.
    job = subprocess.run(
        command,
        cwd=Path(__file__).resolve().parent,
        timeout=config["timeout"] + 10,
        stdout=subprocess.PIPE,
        stderr=None if config.get("demo") else subprocess.PIPE,
        text=True,
    )
    if job.returncode:
        raise RuntimeError(
            (job.stderr or "").strip()
            or job.stdout.strip()
            or f"MPI exit {job.returncode}"
        )
    return json.loads(job.stdout)


def append_csv(path, result):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+", newline="", encoding="utf-8") as file:
        file.seek(0)
        header = next(csv.reader(file), None)
        if header is not None and header != list(result):
            raise ValueError(f"{path} has a different CSV header")
        file.seek(0, 2)
        writer = csv.DictWriter(file, fieldnames=result)
        if header is None:
            writer.writeheader()
        writer.writerow(
            {
                key: json.dumps(value) if isinstance(value, (list, dict)) else value
                for key, value in result.items()
            }
        )


def main():
    args = parse_args()
    successes = 0
    completed_counts = []
    for trial in range(args.trials):
        config = {
            key: getattr(args, key)
            for key in (
                "processes",
                "proposers",
                "failures",
                "fail_min",
                "fail_max",
                "timeout",
            )
        }
        config["seed"] = args.seed + trial
        if args.demo or args.trace:
            config["demo"] = {"trace": args.trace, "color": sys.stderr.isatty()}
        result = launch(config)
        successes += result["consensus_reached"]
        if result["consensus_reached"] and not result["timed_out"]:
            completed_counts.append(result["network_messages"])
        if args.output:
            append_csv(args.output, result)
        print(
            f"Trial {trial + 1}/{args.trials}  seed={config['seed']}  {result['status']}  "
            f"consensus={result['consensus_reached']}  value={result['decision']}  "
            f"network={result['network_messages']}  local={result['local_messages']}  "
            f"logical={result['logical_messages']}  failures={result['actual_failures']}/{args.failures}  "
            f"timed_out={result['timed_out']}",
            flush=True,
        )
        if args.verbose:
            print(json.dumps(result, indent=2))
    if args.trials > 1:
        print(
            f"Consensus reached in {successes}/{args.trials} trials ({successes / args.trials:.1%})"
        )

        if completed_counts:
            counts = sorted(completed_counts)
            print(
                f"Network messages over {len(counts)} completed successes: "
                f"mean={statistics.mean(counts):.2f}  median={statistics.median(counts):g}  "
                f"stddev={statistics.pstdev(counts):.2f}  p95={counts[math.ceil(0.95 * len(counts)) - 1]}"
            )


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError, OSError, subprocess.TimeoutExpired) as exc:
        sys.exit(f"Benchmark error: {exc}")
