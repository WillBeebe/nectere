"""Replay a held-out puzzle, indexed from zero. Only probe statistics are stored."""
import argparse

from controller import CAPS, choice
from panel import at, load, paired
from puzzles import data, LETTERS


def replay(i):
    row = paired("test")[i]
    route = load("routes.json")[i]
    prompt, key, family = data("test")[i]
    print(i, family, prompt, sep="\n")
    print("answer", LETTERS[key])
    print("   cap   8B probe      14B probe     history    snapshot")
    paths = dict(route["stream"]["history"])
    current = dict(route["stream"]["snapshot"])
    for j,cap in enumerate(CAPS):
        def describe(side):
            c = at(row[side],j)
            return "%s %5.1f%% %s" % (LETTERS[choice(c)],100*max(c["p"]),"..." if c["active"] else "end")
        print(f"{cap:6}   {describe('x')}   {describe('y')}   {paths.get(cap,'-'):<10} {current.get(cap,'-')}")
    print("4K quota action", "call" if "history" in route["called"] else "wait")
    print("Generated tokens", row["x"]["n"],"on 8B and",row["y"]["n"],"on 14B")
    print("Probe confidence is conditional on choosing one of eight letters.")


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("i",type=int)
    q = parser.parse_args().i
    if not 0<=q<len(data("test")):
        parser.error("Expected a test index between 0 and 119")
    replay(q)
