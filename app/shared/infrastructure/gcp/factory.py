"""No provider initialization or credential discovery during Round 1."""


def compose_gcp():
    raise RuntimeError(
        "GCP infrastructure adapters are not implemented (P13). LOCAL_MODE=false cannot start; no local fallback was selected."
    )
