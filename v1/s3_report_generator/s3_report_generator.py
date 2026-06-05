"""
CLI entrypoint for S3 Data Lake Reporting Tool.
Orchestrates all 13 report sheets and writes the final Excel output.
"""
import argparse
import logging
import time
from pathlib import Path

# TODO: wire up report generators once each module is implemented


def parse_args():
    parser = argparse.ArgumentParser(
        description="Generate a multi-sheet Excel report from S3 data lake manifests."
    )
    parser.add_argument("--manifest", required=True, help="Path to master_dataset_manifest.xlsx")
    parser.add_argument("--output", required=True, help="Output Excel file path")
    parser.add_argument("--profile", default=None, help="AWS profile name")
    parser.add_argument("--region", default="ap-southeast-1", help="AWS region")
    parser.add_argument(
        "--deep-scan",
        action="store_true",
        default=False,
        help="Enable file-level profiling (reads all files, not just samples)",
    )
    parser.add_argument(
        "--ref-codes",
        default=None,
        help="Comma-separated list of ref_codes to process (default: all)",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    logging.basicConfig(
        filename="scan_errors.log",
        level=logging.ERROR,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    ref_code_filter = (
        [r.strip() for r in args.ref_codes.split(",")] if args.ref_codes else None
    )

    start = time.time()
    print(f"Starting S3 report generation...")
    print(f"  Manifest : {args.manifest}")
    print(f"  Output   : {args.output}")
    print(f"  Profile  : {args.profile or 'default'}")
    print(f"  Region   : {args.region}")
    print(f"  Deep scan: {args.deep_scan}")
    if ref_code_filter:
        print(f"  Filter   : {ref_code_filter}")

    # TODO: implement full orchestration
    elapsed = time.time() - start
    print(f"\nDone in {elapsed:.1f}s")


if __name__ == "__main__":
    main()
