"""Steps whose requests the AWS SDK sends, run by the unmodified binary against a loopback S3 server.

The server derives the signature of each request by its own code.
"""

import functools
from collections import Counter

import buckets
import deletes
import integrity
import lists
import mixed
import multipart
import options
import stages
from options import Has, engine
from rdma_integrity import prepare


def by_sdk(kind):
    class Run(kind):
        driver = "s3-aws"

        def __init__(self, options, work, args, *more, **settings):
            # It knows neither NICs nor turns.
            others = "--storage-net-interfaces=", "--storage-net-endpoint-selection="
            args = [arg for arg in args if not arg.startswith(others)]
            if "--interfaces" in args:
                at = args.index("--interfaces")
                del args[at:at + 2]
            super().__init__(options, work, args, *more, **settings)

    return Run


Run = by_sdk(options.Run)
CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def launch(*args, kind=Run, **settings):
    return kind(*args, **settings)


def same(suite, *names):
    """What holds for the requests of SPT itself holds for those of the SDK."""
    kind = by_sdk(suite.Run)
    for name in names:
        CASES[f"{suite.__name__}-{name}"] = lambda run, work, case=suite.CASES[name]: case(functools.partial(run, kind=kind), work)


for suite in buckets, deletes, integrity, lists, mixed, multipart, options, stages:
    same(suite, *suite.CASES)


if __name__ == "__main__":
    integrity.main(CASES, prepare, launch)
