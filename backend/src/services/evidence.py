from src.encoding import canonical


def make_publication_export(profile: dict, input_id: str, publication: dict) -> str:
    return canonical({
        "project": profile["project"], "direction": profile["direction"],
        "input_id": input_id,
        "revision_id": publication["revision_id"],
        "revision_no": publication["revision_no"],
        "run_id": publication["run_id"],
        "checksum": publication["checksum"],
        "evidence": publication["evidence"],
    })
