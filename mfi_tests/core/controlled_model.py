"""Explicit test model base class. Never imported or selected by production composition."""

from pathlib import Path

from app.shared.llm.structured import serialized_request


class ControlledModel:
    def __init__(self, modes=("valid",), *, root=None, before_return=None):
        self.modes, self.root, self.before_return = (
            tuple(modes),
            Path(root) if root else None,
            before_return,
        )
        self.requests, self.counted_requests = [], []
        self.active, self.max_active = 0, 0

    def count_tokens(self, request):
        self.counted_requests.append(request)
        return len(serialized_request(request).encode())

    def describe(self, request):
        return {
            "profile": request.profile,
            "provider_version": "controlled-test-v1",
            "model_id": "explicit-synthetic-fixture",
            "temperature": 0,
            "max_output_tokens": request.max_output_tokens,
        }

    def generate(self, request):
        raise AssertionError("Use DraftModel for mfi_draft and mfi_rewrite test calls")
