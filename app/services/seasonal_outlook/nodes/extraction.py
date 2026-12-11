"""Stage extraction: the first reading of every map (evidence V1)."""
import copy
from ..engine import check_map_dates, evidence_context, evidence_images, evidence_inputs, parse_reply, stage_request
from ..prompts import evidence_prompt
from ..science import evidence_contract as ec

STAGE = 'extraction'


def request(state):
    case, previous, lookup = evidence_inputs(STAGE, state)
    payload = dict(case=case)
    if previous:
        payload['initial_extraction'] = ec.model_evidence(previous, lookup)
    system, effective = evidence_prompt(state, STAGE)
    return stage_request(STAGE, system, payload, evidence_images(state, lookup), ec.schema(STAGE, lookup), ec.VERSION,
                         effective)


def accept(state, response, namespace):
    value = parse_reply(response)
    result = copy.deepcopy(state)
    previous, lookup = evidence_context(STAGE, state)
    value = ec.schema(STAGE, lookup).model_validate(value).model_dump()
    evidence, allocations = ec.normalize_evidence(value, state['pack'], lookup, previous, namespace)
    check_map_dates(evidence, state)
    result['evidence_v1'] = evidence
    result['allocations'] = allocations
    return result


def extraction_node(deps, context, state):
    from ..artifacts_io import put_json_artifact
    from ..preparation_service import (
        publish_immutable_evidence_version,
        run_cached_or_live_vision_stage,
    )

    payload = run_cached_or_live_vision_stage(
        deps,
        context,
        stage=STAGE,
        round_key='init',
        namespace='v1',
        request_builder=request,
        accept_fn=accept,
        extract_receipt_payload=lambda accepted: accepted['evidence_v1'],
    )
    bundle_ref = put_json_artifact(deps.artifacts, payload)

    def _publish_v1(tx, _op, _session):
        publish_immutable_evidence_version(
            tx,
            deps,
            session_id=str(context.session_id),
            version_number=1,
            stage=STAGE,
            bundle=payload,
            bundle_ref=bundle_ref,
        )

    context.publish(_publish_v1)
    return {'session_id': str(context.session_id), 'latest_version': 1}
