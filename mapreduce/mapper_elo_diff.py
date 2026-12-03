#!/usr/bin/env python3
import math
import re
import sys

NUMER_RUCHU = re.compile(r"^\d+\.$")
VALID_RESULTS = ("1-0", "0-1", "1/2-1/2")

c_total = 0
c_valid = 0
c_bad_cols = 0
c_bad_elo = 0
c_bad_result = 0
c_extreme_diff = 0
c_zero_moves = 0

for line in sys.stdin:
    c_total += 1
    fields = line.rstrip("\r\n").split("\t")
    if len(fields) < 9:
        c_bad_cols += 1
        continue

    event, white_elo, black_elo, result, eco, opening, time_ctrl, term, moves = fields[:9]

    try:
        w_elo = int(float(white_elo))
        b_elo = int(float(black_elo))
        if w_elo < 400 or w_elo > 3500 or b_elo < 400 or b_elo > 3500:
            c_bad_elo += 1
            continue
    except (ValueError, OverflowError):
        c_bad_elo += 1
        continue

    if result not in VALID_RESULTS:
        c_bad_result += 1
        continue

    diff = w_elo - b_elo
    if diff < -525 or diff >= 525:
        c_extreme_diff += 1
        continue

    num_moves = sum(1 for t in moves.split() if NUMER_RUCHU.match(t))
    if num_moves < 1:
        c_zero_moves += 1
        continue

    c_valid += 1
    bucket = int(math.floor((diff + 25) / 50.0)) * 50
    w_win = 1 if result == "1-0" else 0
    b_win = 1 if result == "0-1" else 0
    draw = 1 if result == "1/2-1/2" else 0

    print("{:+04d}\t1,{},{},{},{},{}".format(bucket, w_win, b_win, draw, diff, num_moves))

counters = (
    ("TotalInput", c_total),
    ("ValidRecords", c_valid),
    ("RejectedBadColumns", c_bad_cols),
    ("RejectedInvalidElo", c_bad_elo),
    ("RejectedInvalidResult", c_bad_result),
    ("RejectedExtremeEloDiff", c_extreme_diff),
    ("RejectedZeroMoves", c_zero_moves),
)
for name, val in counters:
    if val > 0:
        sys.stderr.write("reporter:counter:DataQuality,{},{}\n".format(name, val))
