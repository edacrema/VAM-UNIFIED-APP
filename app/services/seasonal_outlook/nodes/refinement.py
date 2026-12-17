"""Stage refinement: the complete revised extraction (evidence), with a decision on each review issue."""
import copy
from ..engine import check_map_dates, evidence_context, evidence_images, evidence_inputs, parse_reply, stage_request
from ..prompts import evidence_prompt
from ..science import evidence_contract as ec

STAGE = 'refinement'


def request(state):
    case, previous, lookup = evidence_inputs(STAGE, state)
    payload = dict(case=case)
    if previous:
        payload['initial_extraction'] = ec.model_evidence(previous, lookup)
    payload['visual_review'] = ec.model_review(state['review'], lookup)
    system, effective = evidence_prompt(state, STAGE)
    return stage_request(STAGE, system, payload, evidence_images(state, lookup), ec.schema(STAGE, lookup), ec.VERSION,
                         effective)


def accept(state, response, namespace):
    value = parse_reply(response)
    result = copy.deepcopy(state)
    previous, lookup = evidence_context(STAGE, state)
    value = ec.schema(STAGE, lookup).model_validate(value).model_dump()
    evidence, allocations = ec.normalize_evidence(value['evidence'], state['pack'], lookup, previous, namespace)
    check_map_dates(evidence, state)
    ids = [r['issue_id'] for r in value['issue_resolutions']]
    if len(ids) != len(set(ids)) or set(ids) != set(lookup['issues']):
        raise ValueError('Incomplete or duplicate visual issue decisions')
    result['issue_resolutions'] = [{**r, 'issue_id': lookup['issues'][r['issue_id']]} for r in value['issue_resolutions']]
    result['evidence'] = evidence
    result['allocations'] = allocations
    result['stage_limitations'] = value.get('limitations', [])
    return result


def refinement_node(deps, context, state):
    from ..artifacts_io import put_json_artifact, read_json_artifact
    from ..preparation_service import (
        publish_immutable_evidence_version,
        run_cached_or_live_vision_stage,
    )

    payload = run_cached_or_live_vision_stage(
        deps,
        context,
        stage=STAGE,
        round_key='init',
        namespace='v2',
        request_builder=request,
        accept_fn=accept,
        extract_receipt_payload=lambda accepted: {
            'evidence': accepted['evidence'],
            'issue_resolutions': accepted['issue_resolutions'],
            'allocations': accepted['allocations'],
            'stage_limitations': accepted.get('stage_limitations', []),
        },
    )
    bundle = payload['evidence']
    bundle_ref = put_json_artifact(deps.artifacts, bundle)
    rev_receipt = deps.repository.read('stage_receipts', f'{context.session_id}:init:review')
    visual_review = (
        read_json_artifact(deps.artifacts, rev_receipt['artifact'])
        if rev_receipt is not None
        else None
    )

    def _publish_v2(tx, _op, _session):
        publish_immutable_evidence_version(
            tx,
            deps,
            session_id=str(context.session_id),
            version_number=2,
            stage=STAGE,
            bundle=bundle,
            bundle_ref=bundle_ref,
            visual_review=visual_review,
            issue_resolutions=payload.get('issue_resolutions', []),
            allocations=payload.get('allocations', []),
        )

    context.publish(_publish_v2)
    return {'session_id': str(context.session_id), 'latest_version': 2}
