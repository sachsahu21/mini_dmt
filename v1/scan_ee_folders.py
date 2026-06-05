"""
Scan a directory tree and list all folders whose names contain 'ee' (case-insensitive).
Usage:
    python scan_ee_folders.py [root_dir] [--pattern PATTERN] [--files]
Defaults: root_dir = current directory, pattern = "ee"
"""

import os
import argparse


def scan_folders(root: str, pattern: str, include_files: bool) -> list[str]:
    matches = []
    for dirpath, dirnames, filenames in os.walk(root):
        for name in dirnames:
            if pattern.lower() in name.lower():
                matches.append(os.path.join(dirpath, name))
        if include_files:
            for name in filenames:
                if pattern.lower() in name.lower():
                    matches.append(os.path.join(dirpath, name))
    return sorted(matches)


def main():
    parser = argparse.ArgumentParser(description="Scan folders matching a pattern")
    parser.add_argument("root", nargs="?", default=".", help="Root directory to scan (default: current dir)")
    parser.add_argument("--pattern", default="ee", help="Name substring to match (default: 'ee')")
    parser.add_argument("--files", action="store_true", help="Also match filenames, not just folder names")
    args = parser.parse_args()

    root = os.path.abspath(args.root)
    print(f"Scanning: {root}")
    print(f"Pattern : '{args.pattern}'")
    print(f"Mode    : {'folders + files' if args.files else 'folders only'}")
    print("-" * 60)

    matches = scan_folders(root, args.pattern, args.files)

    if not matches:
        print("No matches found.")
    else:
        for path in matches:
            kind = "FILE" if os.path.isfile(path) else "DIR "
            print(f"[{kind}] {path}")
        print("-" * 60)
        print(f"Total: {len(matches)} match(es)")


if __name__ == "__main__":
    main()
