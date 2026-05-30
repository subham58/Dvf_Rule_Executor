#!/usr/bin/env python3
# help_guide/guide_cli.py

import argparse
from dvf_comparator.help_guide.rules_registry import rules_info
from dvf_comparator.help_guide.connector_registry import db_connectors


def list_rules():
    print("\n📘 Available Rules:\n")
    for name, info in rules_info.items():
        print(f"🔹 {name}")
        print(f"   ↳ {info['description']}")
        print(f"   ↳ Required keys: {', '.join(info['required_keys'])}")
    print()


def list_connectors():
    print("\n🔌 Available Database Connectors:\n")
    for name, info in db_connectors.items():
        print(f"🔹 {name}")
        print(f"   ↳ {info['description']}")
        print(f"   ↳ Required params: {', '.join(info['required_params'])}")
        print(f"   ↳ Optional params: {', '.join(info['Optional_params'])}")
    print()


def main():
    parser = argparse.ArgumentParser(
        description="DVF Rule Executor Help Guide"
    )
    parser.add_argument(
        "--rules", action="store_true", help="List all supported rule types"
    )
    parser.add_argument(
        "--connectors",
        action="store_true",
        help="List supported DB connectors and parameters",
    )

    args = parser.parse_args()

    if args.rules:
        list_rules()
    elif args.connectors:
        list_connectors()
    else:
        print("Please use --rules or --connectors to view details.")
        parser.print_help()


if __name__ == "__main__":
    main()
