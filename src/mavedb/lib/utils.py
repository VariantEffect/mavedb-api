from typing import Iterable


# TODO: When we upgrade to Python 3.12, we can replace this with the built-in `itertools.batched` method.
def batched(iterable, n):
    """
    Yield successive n-sized chunks from iterable.
    """
    l = len(iterable)  # noqa: E741
    for i in range(0, l, n):
        yield iterable[i : min((i + n, l))]


def distinct_identifiers(identifiers: Iterable[str]) -> list[str]:
    """The distinct identifier strings in a submitted list, in the order given.

    A record stores each identifier once, so a repeat in the submission would collide with itself.
    """
    return list(dict.fromkeys(identifiers))
