#!/usr/bin/env python3
import sys

key, n, area = None, 0, 0
for line in sys.stdin:
    k, c, a = line.rstrip("\n").split("\t")
    if k != key:
        if key is not None:
            print(f"{key}\t{n}\t{area}")
        key, n, area = k, 0, 0
    n += int(c)
    area += int(a)
if key is not None:
    print(f"{key}\t{n}\t{area}")
