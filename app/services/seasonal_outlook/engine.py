"""Pure stage preparation/validation, separated from durable execution: the phases' stage chains, an analysis's
initial state, and what the stage modules in nodes/ share."""
import json
import re
from datetime import date
from .prompts import PROMPT_VERSION
from .science import evidence_contract as ec
from .science.files import model_case
from .science.profiles import profiles

EVIDENCE_STAGES = ('extraction', 'review', 'refinement', 'feedback')
CHAINS = {'extract': ['extraction', 'review', 'refinement'], 'feedback': ['feedback'],
          'report': ['draft', 'report_review', 'redraft']}


def initial_state(pack, maps):
    return dict(pack=pack, images=[dict(figure_id=f['figure_id'], metadata_note=f['metadata_note'],
                uri=m['object']['uri'], mime=m['object']['mime']) for f, m in zip(pack['figures'], maps)], **profiles())


def evidence_context(stage, state):
    previous = state.get('evidence') if stage == 'feedback' else state.get('evidence_v1')
    review = state.get('review') if stage == 'refinement' else None
    return previous, ec.aliases(state['pack'], previous, review)


def evidence_inputs(stage, state):
    """What an evidence stage's request starts from: the case under short aliases, the prior evidence, the aliases."""
    case = model_case(state['pack'])
    previous, lookup = evidence_context(stage, state)
    case.pop('case_id')
    case.pop('figure_notes', None)
    case['figure_ids'] = list(lookup['figures'])
    return case, previous, lookup


def evidence_images(state, lookup):
    """The maps an evidence stage sends, each under its short alias."""
    reverse = {v: k for k, v in lookup['figures'].items()}
    return [{**m, 'figure_id': reverse[m['figure_id']]} for m in state['images']]


def stage_request(stage, system, payload, images, schema, version, effective):
    """A stage's request as the analysis record keeps it."""
    return dict(stage=stage, system=system, payload=payload, images=images, schema=schema.model_json_schema(),
                contract_version=version, prompt_version=PROMPT_VERSION, effective_rules=effective)


def parse_reply(response):
    """The reply's JSON value, refused when the reply is blocked, incomplete or empty."""
    if response.get('finish_reason') not in ('STOP', 'stop'):
        raise ValueError('Model response blocked or incomplete: ' + str(response.get('finish_reason')))
    if not response.get('text', '').strip():
        raise ValueError('Empty model response')
    return json.loads(response['text'])


_ISO_DATE_RE = re.compile(r'^\d{4}-\d{2}-\d{2}$')


def _parse_strict_iso_date(value, field_name):
    if value is None:
        return None
    if not isinstance(value, str) or not _ISO_DATE_RE.fullmatch(value):
        raise ValueError(f'Map {field_name} must be strict ISO YYYY-MM-DD')
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f'Map {field_name} is not a valid calendar date: {value!r}') from exc


def check_map_dates(evidence, state):
    """Refuse evidence with invalid dates, post-cutoff issue/observed-end dates, or reversed intervals."""
    cutoff = _parse_strict_iso_date(state['pack']['report_date'], 'report_date')
    if cutoff is None:
        raise ValueError('Input report_date cutoff is required')
    for m in evidence['maps']:
        parsed_issue = _parse_strict_iso_date(m.get('issue_date'), 'issue_date')
        parsed_start = _parse_strict_iso_date(m.get('valid_start'), 'valid_start')
        parsed_end = _parse_strict_iso_date(m.get('valid_end'), 'valid_end')
        if parsed_issue is not None and parsed_issue > cutoff:
            raise ValueError('Map issue date is after the input cutoff')
        if parsed_start is not None and parsed_end is not None and parsed_start > parsed_end:
            raise ValueError('Map validity interval is reversed')
        if m.get('product_kind') == 'observed' and parsed_end is not None and parsed_end > cutoff:
            raise ValueError('Observed map valid_end is after the input cutoff')
