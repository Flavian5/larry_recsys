#!/usr/bin/env python
"""Validate synthetic training data quality."""

import json
import sys


def validate_synthetic_data(jsonl_path: str, verbose: bool = True) -> bool:
    """Check data quality before training.

    Args:
        jsonl_path: Path to training data JSONL file
        verbose: Print detailed results

    Returns:
        True if data is valid, False otherwise
    """
    issues = []
    token_counts = [set() for _ in range(64)]
    input_hashes = set()

    with open(jsonl_path) as f:
        for line_num, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue

            try:
                data = json.loads(line)
            except json.JSONDecodeError as e:
                issues.append(f"Line {line_num}: Invalid JSON - {e}")
                continue

            # Check messages structure
            messages = data.get("messages", [])
            if len(messages) < 2:
                issues.append(f"Line {line_num}: Missing user/assistant messages")
                continue

            # Extract user and assistant content
            user_content = ""
            assistant_content = ""

            for msg in messages:
                role = msg.get("role", "")
                content = msg.get("content", "")
                if role == "user":
                    user_content = content
                elif role == "assistant":
                    assistant_content = content

            if not user_content:
                issues.append(f"Line {line_num}: Missing user message content")
                continue

            if not assistant_content:
                issues.append(f"Line {line_num}: Missing assistant message content")
                continue

            # Parse tokens from assistant response
            try:
                tokens = [int(t.strip()) for t in assistant_content.split(",")]
            except ValueError:
                issues.append(
                    f"Line {line_num}: Non-integer token - {assistant_content[:50]}..."
                )
                continue

            # Check token count
            if len(tokens) != 64:
                issues.append(
                    f"Line {line_num}: Wrong token count {len(tokens)} (expected 64)"
                )
                continue

            # Check token range
            if any(t < 0 or t > 255 for t in tokens):
                issues.append(
                    f"Line {line_num}: Out of range tokens (min={min(tokens)}, max={max(tokens)})"
                )
                continue

            # Track token distribution per position
            for i, t in enumerate(tokens):
                token_counts[i].add(t)

            # Check for duplicate inputs
            input_hash = hash(user_content)
            if input_hash in input_hashes:
                issues.append(f"Line {line_num}: Duplicate input content")
            input_hashes.add(input_hash)

    # Check for token collapse (position with too few unique values)
    collapsed_positions = [i for i, s in enumerate(token_counts) if len(s) < 10]
    if collapsed_positions:
        issues.append(
            f"Token collapse at positions: {collapsed_positions[:5]}... (less than 10 unique values)"
        )

    if verbose:
        print("=" * 50)
        print("VALIDATION RESULTS")
        print("=" * 50)
        print(f"File: {jsonl_path}")
        print(f"Total unique samples: {len(input_hashes)}")
        print(f"Issues found: {len(issues)}")

        if issues:
            print("\nISSUES:")
            for issue in issues[:10]:
                print(f"  - {issue}")
            if len(issues) > 10:
                print(f"  ... and {len(issues) - 10} more issues")
        else:
            print("\n✓ No issues found!")

        # Token distribution summary
        unique_counts = [len(s) for s in token_counts]
        print("\nTOKEN DISTRIBUTION:")
        print(f"  Min unique per position: {min(unique_counts)}")
        print(f"  Max unique per position: {max(unique_counts)}")
        print(f"  Avg unique per position: {sum(unique_counts) / 64:.1f}")

        # Check for positions with poor distribution
        poor_positions = [i for i, c in enumerate(unique_counts) if c < 20]
        if poor_positions:
            print(
                f"\n  ⚠ Positions with poor distribution (<20 unique): {len(poor_positions)}"
            )
            print(f"    Positions: {poor_positions[:5]}...")
        else:
            print("  ✓ Good token diversity across all positions")

    return len(issues) == 0


def main() -> int:
    import argparse

    p = argparse.ArgumentParser(
        description="Validate student model training data quality"
    )
    p.add_argument(
        "jsonl_path",
        help="Path to training data JSONL file",
    )
    p.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Print detailed validation results",
    )
    p.add_argument(
        "-q",
        "--quiet",
        action="store_true",
        help="Only print summary (no detailed output)",
    )
    args = p.parse_args()

    verbose = args.verbose and not args.quiet

    is_valid = validate_synthetic_data(args.jsonl_path, verbose)

    if is_valid:
        print("\n✓ Data validation PASSED")
        return 0
    else:
        print("\n✗ Data validation FAILED")
        return 1


if __name__ == "__main__":
    sys.exit(main())
