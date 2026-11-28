"""The five-task worked example shared by the T4.4 delivery and T5.8 progress cards."""

from datetime import date, datetime
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
AS_OF = datetime(2026, 11, 8, 17, tzinfo=ET)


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
