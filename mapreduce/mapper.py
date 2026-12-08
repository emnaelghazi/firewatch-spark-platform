#!/usr/bin/env python3
"""Local fallback only (no YARN): cat part* | python3 mapper.py | sort | python3 reducer.py"""
import sys

for line in sys.stdin:
    p = line.strip().split(",")
    if len(p) == 2:
        print(f"{p[0]}\t1\t{p[1]}")
