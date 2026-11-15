from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

import pytest

from pipeline.ranking.metrics_delivery import compute_delivery_metrics
from pipeline.ranking.read_models import public_metric_evidence
from pipeline.assets.ranking_delivery import _metric_row_is_valid

ET = ZoneInfo("America/New_York")
AS_OF = datetime(2026, 11, 8, 17, tzinfo=ET)


def _calc(role, pk, tasks, statuses, overrides=(), *, as_of=AS_OF, window_end=date(2026, 12, 11), has_sow=True):
    return compute_delivery_metrics(member={"role": role, "authentik_user_pk": pk}, tasks=tasks,
        statuses=statuses, overrides=list(overrides), as_of=as_of, window_end=window_end, has_sow=has_sow)


def _dict(values):
    return {value.metric_key: (value.raw_value, value.missing_reason) for value in values}


def _worked():
    tasks = [
        {"task_id":"1","task_key":"T1","due_date":date(2026,10,1)},
        {"task_id":"2","task_key":"T2","due_date":date(2026,10,15)},
        {"task_id":"3","task_key":"T3","due_date":date(2026,11,1)},
        {"task_id":"4","task_key":"T4","due_date":date(2026,11,5)},
        {"task_id":"5","task_key":"T5","due_date":date(2026,12,1)},
    ]
    statuses = {
        "1":{"completion":"done","completion_value":1,"completed_at":datetime(2026,9,28,tzinfo=ET),"owner_pks":["A"],"pr_numbers":[101]},
        "2":{"completion":"done","completion_value":1,"completed_at":datetime(2026,10,20,tzinfo=ET),"owner_pks":["A","B"]},
        "3":{"completion":"partial","completion_value":.5,"completed_at":None,"owner_pks":["B"]},
        "4":{"completion":"not_done","completion_value":0,"completed_at":None,"owner_pks":[]},
        "5":{"completion":"done","completion_value":1,"completed_at":datetime(2026,11,2,tzinfo=ET),"owner_pks":["A"]},
    }
    return tasks,statuses


def test_exact_worked_example_for_engineers_and_tech_lead():
    tasks,statuses=_worked()
    assert _dict(_calc("engineer","A",tasks,statuses)) == {"verified_completion":(1.0,None),"on_time_rate":(.5,None)}
    assert _dict(_calc("engineer","B",tasks,statuses)) == {"verified_completion":(.75,None),"on_time_rate":(0.0,None)}
    assert _dict(_calc("tech_lead","TL",tasks,statuses)) == {"team_verified_completion":(.625,None),"team_on_time_rate":(.5,None)}


def test_override_as_of_scope_ties_null_inheritance_and_done_fallback():
    tasks,statuses=_worked()
    overrides=[
        {"override_id":"a","task_id":"4","completion":None,"owner_pks":None,"set_at":datetime(2026,11,7,12,tzinfo=ET)},
        {"override_id":"z","task_id":"4","completion":"done","owner_pks":["C"],"set_at":datetime(2026,11,7,12,tzinfo=ET)},
        {"override_id":"zz","task_id":"4","completion":"not_done","owner_pks":[],"set_at":datetime(2026,11,9,tzinfo=ET)},
    ]
    c=_calc("engineer","C",tasks,statuses,overrides)
    assert _dict(c)=={"verified_completion":(1.0,None),"on_time_rate":(0.0,None)}
    assert c[0].evidence["task_keys"]==["T4"]
    assert c[0].evidence["statuses"]==["done"]
    public=public_metric_evidence(c[0].metric_key,c[0].evidence)
    assert public=={"task_keys":["T4"],"task_count":1,"task_status_counts":{"done":1}}


def test_due_date_cutoff_uses_new_york_day_including_dst():
    tasks=[{"task_id":"x","task_key":"X","due_date":date(2026,3,8)},
           {"task_id":"y","task_key":"Y","due_date":date(2026,3,9)}]
    statuses={k:{"completion":"done","completion_value":1,"completed_at":datetime(2026,3,9,3,30,tzinfo=timezone.utc),"owner_pks":["A"]} for k in ("x","y")}
    as_of=datetime(2026,3,9,3,30,tzinfo=timezone.utc) # Mar 8 in New York
    result=_dict(_calc("engineer","A",tasks,statuses,as_of=as_of))
    assert result["verified_completion"]==(1.0,None)
    assert result["on_time_rate"]==(1.0,None) # 23:30 EDT on the due date


def test_override_cutoff_and_latest_order_use_instants_across_fall_back_fold():
    task={"task_id":"x","task_key":"X","due_date":date(2026,11,1)}
    status={"x":{"completion":"not_done","completion_value":0,"completed_at":None,"owner_pks":[]}}
    before_repeat=datetime(2026,11,1,1,30,tzinfo=ET,fold=0) # 05:30 UTC
    after_repeat=datetime(2026,11,1,1,15,tzinfo=ET,fold=1) # 06:15 UTC
    future_override={"override_id":"z","task_id":"x","completion":"done","owner_pks":["A"],"set_at":after_repeat}
    assert _dict(_calc("engineer","A",[task],status,[future_override],as_of=before_repeat))["verified_completion"]==(None,"no_owned_tasks")

    first=datetime(2026,11,1,1,45,tzinfo=ET,fold=0) # 05:45 UTC
    later=datetime(2026,11,1,1,15,tzinfo=ET,fold=1) # 06:15 UTC
    overrides=[
        {"override_id":"z","task_id":"x","completion":"done","owner_pks":["A"],"set_at":first},
        {"override_id":"a","task_id":"x","completion":"partial","owner_pks":["A"],"set_at":later},
    ]
    result=_dict(_calc("engineer","A",[task],status,overrides,as_of=datetime(2026,11,1,2,tzinfo=ET)))
    assert result=={"verified_completion":(.5,None),"on_time_rate":(None,"no_done_tasks")}


def test_undated_only_counts_at_real_semester_end_and_future_due_done_is_excluded():
    tasks=[{"task_id":"u","task_key":"U","due_date":None},
           {"task_id":"f","task_key":"F","due_date":date(2026,12,12)}]
    statuses={k:{"completion":"done","completion_value":1,"completed_at":AS_OF,"owner_pks":["A"]} for k in ("u","f")}
    assert _dict(_calc("engineer","A",tasks,statuses))["verified_completion"]==(None,"no_owned_tasks")
    end=datetime(2026,12,12,0,tzinfo=ET)
    assert _dict(_calc("engineer","A",tasks,statuses,as_of=end,window_end=date(2026,12,11)))["verified_completion"]==(1.0,None)


def test_empty_and_missing_data_reasons():
    assert set(_dict(_calc("engineer","A",[],{})).values())=={(None,"no_owned_tasks")}
    assert _dict(_calc("tech_lead","TL",[],{}))=={"team_verified_completion":(None,"no_due_tasks"),"team_on_time_rate":(None,"no_done_tasks")}
    assert set(_dict(_calc("engineer","A",[],{},has_sow=False)).values())=={(None,"no_sow")}
    assert set(_dict(_calc("tech_lead","TL",[],{},has_sow=False)).values())=={(None,"no_sow")}


def test_missing_status_for_selected_sow_task_fails_closed():
    with pytest.raises(ValueError,match="no status"):
        _calc("engineer","A",[{"task_id":"x","task_key":"X","due_date":date(2026,1,1)}],{})


@pytest.mark.parametrize("role,key,value,reason,valid", [
    ("engineer","verified_completion",0.0,None,True),
    ("engineer","on_time_rate",1.0,None,True),
    ("tech_lead","team_verified_completion",.625,None,True),
    ("engineer","verified_completion",None,"no_sow",True),
    ("engineer","verified_completion",None,"made_up",False),
    ("tech_lead","team_verified_completion",None,"no_owned_tasks",False),
    ("engineer","verified_completion",float("nan"),None,False),
    ("engineer","on_time_rate",float("inf"),None,False),
    ("tech_lead","team_on_time_rate",-0.01,None,False),
    ("tech_lead","team_on_time_rate",1.01,None,False),
    ("engineer","verified_completion",.5,"no_sow",False),
    ("engineer","team_on_time_rate",.5,None,False),
])
def test_integrity_contract_rejects_invalid_numeric_values_and_reasons(role,key,value,reason,valid):
    assert _metric_row_is_valid(role,key,value,reason) is valid
