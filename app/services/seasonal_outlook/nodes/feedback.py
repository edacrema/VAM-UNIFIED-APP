"""Stage feedback: the evidence updated from the analyst's comments, with a resolution for each comment."""
import copy
from ..engine import check_map_dates, evidence_context, evidence_images, evidence_inputs, parse_reply, stage_request
from ..prompts import evidence_prompt
from ..science import evidence_contract as ec

STAGE = 'feedback'


def request(state):
    case, previous, lookup = evidence_inputs(STAGE, state)
    payload = dict(case=case)
    if previous:
        payload['latest_extraction'] = ec.model_evidence(previous, lookup)
    payload['analyst_comments'] = state['analyst_comments']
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
    normalized_comments = state['analyst_comments'].replace('\r\n', '\n').replace('\r', '\n')
    for r in value['resolutions']:
        normalized_quote = r['analyst_quote'].replace('\r\n', '\n').replace('\r', '\n')
        if normalized_quote not in normalized_comments:
            raise ValueError('Feedback quote is not verbatim')
    result['feedback_resolutions'] = [{**r, 'evidence_ids': [lookup['evidence'][e] for e in r['evidence_ids']]} for r in value['resolutions']]
    result['evidence'] = evidence
    result['allocations'] = allocations
    result['stage_limitations'] = value.get('limitations', [])
    return result


def feedback_node(deps, context, state):
    from app.shared.persistence.records import require, update

    from ..artifacts_io import put_json_artifact
    from ..preparation_service import (
        publish_immutable_evidence_version,
        run_cached_or_live_vision_stage,
    )

    ev_state = deps.repository.read('evidence_state', context.session_id) or {}
    sess = deps.repository.read('sessions', context.session_id) or {}
    fb_round = int(ev_state.get('feedback_round', 1))
    comments = str(ev_state.get('pending_comments') or '')
    next_version = max(3, int(sess.get('latest_evidence_version', 2)) + 1)

    payload = run_cached_or_live_vision_stage(
        deps,
        context,
        stage=STAGE,
        round_key=f'fb{fb_round}',
        namespace=f'v{next_version}',
        request_builder=request,
        accept_fn=accept,
        extract_receipt_payload=lambda accepted: {
            'evidence': accepted['evidence'],
            'feedback_resolutions': accepted['feedback_resolutions'],
            'allocations': accepted['allocations'],
            'stage_limitations': accepted.get('stage_limitations', []),
            'analyst_comments': comments,
            'version_number': next_version,
        },
    )
    bundle = payload['evidence']
    target_version = int(payload.get('version_number', next_version))
    bundle_ref = put_json_artifact(deps.artifacts, bundle)

    def _publish_vk(tx, _op, _session):
        publish_immutable_evidence_version(
            tx,
            deps,
            session_id=str(context.session_id),
            version_number=target_version,
            stage=STAGE,
            bundle=bundle,
            bundle_ref=bundle_ref,
            analyst_comments=comments,
            feedback_resolutions=payload.get('feedback_resolutions', []),
            allocations=payload.get('allocations', []),
        )
        cur_ev_state = require(tx, 'evidence_state', context.session_id)
        update(
            tx,
            'evidence_state',
            context.session_id,
            cur_ev_state,
            latest_version=target_version,
            pending_action=None,
            pending_operation_id=None,
            pending_comments=None,
            pending_version=None,
        )

    context.publish(_publish_vk)
    return {
        'session_id': str(context.session_id),
        'latest_version': target_version,
        'decision': None,
        'resume': None,
    }
