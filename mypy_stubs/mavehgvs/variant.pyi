from typing import Any, Callable, List, Mapping, Optional, Sequence, Tuple, Union
from re import Match

from .position import VariantPosition

class Variant:
    def __init__(
        self,
        s: Union[str, Mapping[str, Any], Sequence[Mapping[str, Any]]],
        targetseq: Optional[str] = None,
        relaxed_ordering: bool = False,
    ): ...

    positions: Optional[
        Union[
            VariantPosition,
            Tuple[VariantPosition, VariantPosition],
            List[Union[VariantPosition, Tuple[VariantPosition, VariantPosition]]],
        ]
    ]

    prefix: str

    sequence: Union[str, Tuple[str, str], List[Optional[Union[str, Tuple[str, str]]]], None]
    variant_type: Union[str, List[str]]

    # Underscore-prefixed, but these are the attributes __init__ actually sets; `positions` and
    # `sequence` are read-only properties that just return them.
    _positions: Optional[
        Union[
            VariantPosition,
            Tuple[VariantPosition, VariantPosition],
            List[Union[VariantPosition, Tuple[VariantPosition, VariantPosition]]],
        ]
    ]
    _sequences: Union[str, Tuple[str, str], List[Optional[Union[str, Tuple[str, str]]]], None]

    is_multi_variant: Callable[..., bool]
    is_target_identical: Callable[..., bool]
    is_synonymous: Callable[..., bool]
    components: Callable[..., Tuple[str, ...]]
    fullmatch: Callable[..., Optional[Match[str]]]

AA_3_TO_1: dict
