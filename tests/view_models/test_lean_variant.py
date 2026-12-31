"""The lean variant route encodes ``LeanVariantRecord`` directly and only publishes ``LeanVariant`` (#915), so these hold
the view model to what the record can stand in for."""

import pytest
from pydantic import TypeAdapter

from mavedb.lib.score_set_variants import LeanVariantRecord
from mavedb.view_models.base.base import BaseModel
from mavedb.view_models.lean_variant import HgvsField, LeanVariant, MappedTriple


@pytest.mark.parametrize("model", [LeanVariant, MappedTriple, HgvsField])
def test_lean_view_models_define_no_logic_the_route_would_skip(model):
    decorators, inherited = model.__pydantic_decorators__, BaseModel.__pydantic_decorators__
    skipped = {
        name
        for kind in decorators.__dataclass_fields__
        for name in getattr(decorators, kind)
        if name not in getattr(inherited, kind)
    }
    # Validators, serializers and constraints declared on a field's type.
    skipped |= {name for name, field in model.model_fields.items() if field.metadata}

    assert not skipped, (
        f"{model.__name__} defines a validator, serializer, computed field or constraint that will never run: "
        f"{sorted(skipped)}. Pydantic only runs these when it builds a {model.__name__}, and the lean variant route "
        "never builds one; to save time per row, it encodes LeanVariantRecord dataclasses straight to JSON (#915). "
        "Put the logic where the record is built, in lib/score_set_variants.py."
    )


def test_lean_variant_record_has_the_view_models_fields_and_types():
    def fields(type_):
        # Wrapped in a list so the type itself lands in $defs beside the ones it nests.
        definitions = TypeAdapter(list[type_]).json_schema(by_alias=False)["$defs"]
        return {
            name.replace("LeanVariantRecord", "LeanVariant"): {
                field: spec.get("anyOf") or spec.get("$ref") or spec["type"]
                for field, spec in definition["properties"].items()
            }
            for name, definition in definitions.items()
            if "properties" in definition
        }

    published = fields(LeanVariant)
    assert set(published) == {"HgvsField", "LeanVariant", "MappedTriple"}
    assert fields(LeanVariantRecord) == published
