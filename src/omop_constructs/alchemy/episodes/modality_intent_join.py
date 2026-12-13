import sqlalchemy as sa
import sqlalchemy.orm as so
from omop_alchemy.cdm.model import Episode, Episode_Event, Measurement, Drug_Exposure, Procedure_Occurrence, Concept
from omop_semantics.runtime.default_valuesets import runtime
from ...semantics import registry
from ...core.sql import sorted_ids

intent_concept = so.aliased(Concept, name='intent_concept')
regimen_or_parent = so.aliased(Episode, name='regimen_or_parent')
intent_owner = so.aliased(Episode, name='intent_owner')

modality_sact = (
    sa.select(
        sa.literal(True).label('sact'),
        Drug_Exposure.person_id,
        Episode_Event.episode_id
    )
    .join(
        Drug_Exposure, 
        sa.and_(
            Drug_Exposure.drug_exposure_id==Episode_Event.event_id,
            Episode_Event.episode_event_field_concept_id==runtime.modifiers.modifier_fields.drug_exposure_id
        )
    )
    .join(Episode, sa.and_(Episode.episode_id == Episode_Event.episode_id,
                          Episode.person_id == Drug_Exposure.person_id))
    .distinct()
    .subquery()
)

modality_rt = (
    sa.select(
        sa.literal(True).label('rt'),
        Procedure_Occurrence.person_id,
        Episode_Event.episode_id
    )
    .join(
        Procedure_Occurrence, 
        sa.and_(
            Procedure_Occurrence.procedure_occurrence_id==Episode_Event.event_id,
            Episode_Event.episode_event_field_concept_id==runtime.modifiers.modifier_fields.procedure_occurrence_id
        )
    )
    .filter(
        Procedure_Occurrence.procedure_concept_id.in_(sorted_ids(registry['rt_procedures'].all_concepts))
    )
    .join(Episode, sa.and_(Episode.episode_id == Episode_Event.episode_id,
                          Episode.person_id == Procedure_Occurrence.person_id))
    .distinct()
    .subquery()
)

episode_intent = (
    sa.select(
        Episode.episode_id,
        Episode.person_id,
        Measurement.measurement_id.label("intent_measurement_id"),
        Episode.episode_start_date,
        Episode.episode_end_date,
        sa.case(
            (
                regimen_or_parent.episode_concept_id == runtime.types.treatment_episode_types.treatment_regimen,
                regimen_or_parent.episode_parent_id
            ),
            else_=regimen_or_parent.episode_id
        ).label('episode_parent_id'),
        Measurement.measurement_concept_id,
        intent_concept.concept_name,
    )
    .join(
        Measurement,
        sa.and_(
            Measurement.measurement_event_id==Episode.episode_id,
            Measurement.person_id == Episode.person_id,
            Measurement.meas_event_field_concept_id==runtime.modifiers.modifier_fields.episode_id
        )
    )
    .join(intent_concept, intent_concept.concept_id==Measurement.measurement_concept_id)
    .join(regimen_or_parent, sa.and_(regimen_or_parent.episode_id == Episode.episode_parent_id,
                                    regimen_or_parent.person_id == Episode.person_id))
    .join(intent_owner, sa.and_(
        intent_owner.episode_id == sa.case(
            (regimen_or_parent.episode_concept_id == runtime.types.treatment_episode_types.treatment_regimen,
             regimen_or_parent.episode_parent_id), else_=regimen_or_parent.episode_id),
        intent_owner.person_id == Episode.person_id,
        intent_owner.episode_concept_id.in_(sorted_ids(runtime.types.disease_episode_types.exact_ids)),
    ))
    .filter(
        Measurement.measurement_concept_id.in_(sorted_ids(runtime.treatment_modifiers.treatment_intent.exact_ids))
    )
    .subquery()
)

episode_join = (
    sa.select(
        sa.func.row_number().over().label("mv_id"),
        episode_intent.c.person_id,
        episode_intent.c.intent_measurement_id,
        episode_intent.c.episode_id.label('treatment_episode_id'),
        episode_intent.c.episode_start_date.label('treatment_episode_start_date'),
        episode_intent.c.episode_end_date.label('treatment_episode_end_date'),
        episode_intent.c.episode_parent_id.label('treatment_episode_parent_id'),
        episode_intent.c.measurement_concept_id.label('treatment_intent_concept_id'),
        episode_intent.c.concept_name.label('treatment_intent_name'),
        modality_rt.c.rt,
        modality_sact.c.sact,
        sa.and_(
            sa.func.coalesce(modality_rt.c.rt, False),
            sa.func.coalesce(modality_sact.c.sact, False)
        ).label("concurrent")
    )
    .join(modality_rt, sa.and_(modality_rt.c.episode_id == episode_intent.c.episode_id, modality_rt.c.person_id == episode_intent.c.person_id), isouter=True)
    .join(modality_sact, sa.and_(modality_sact.c.episode_id == episode_intent.c.episode_id, modality_sact.c.person_id == episode_intent.c.person_id), isouter=True)
)
