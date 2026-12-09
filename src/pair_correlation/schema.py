from pydantic import TypeAdapter

from pair_correlation.models import Entity

EntitySchema = TypeAdapter(Entity)

if __name__ == "__main__":
    import json

    example_entity = {
        "entity_id": "    123",
        "display_name": "Example Entity",
        "entity_type": "OBJECT",
        "active": True,
    }
    print(EntitySchema.validate_json(json.dumps(example_entity)))
