import json
from pathlib import Path

from django.conf import settings
from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.protocols import Validator


def load_validators() -> dict[str, Validator]:
    """Build one validator per vendored OSV schema, keyed by its version."""
    # The OSV schemas sit beside the .avsc files, under schemas/osv/<version>/.
    root = Path(settings.AVRO_SCHEMAS_DIR) / "osv"
    return {
        path.parent.name: Draft202012Validator(
            json.loads(path.read_text()), format_checker=FormatChecker()
        )
        for path in sorted(root.glob("*/schema.json"))
    }
