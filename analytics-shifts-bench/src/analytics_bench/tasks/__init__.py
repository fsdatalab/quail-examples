"""Programmatic Shift-1 task specifications, deterministic graders, and runners."""

from .governance import compile_shift1e_governance_tasks
from .shift1 import compile_shift1_tasks
from .shift1c_hard_sql import compile_shift1c_hard_tasks
from .spec import FieldSpec, GradeResult, TaskSpec, grade_answer
from .writes import build_write_oltp_tasks

__all__ = [
    "FieldSpec",
    "GradeResult",
    "TaskSpec",
    "build_write_oltp_tasks",
    "compile_shift1_tasks",
    "compile_shift1c_hard_tasks",
    "compile_shift1e_governance_tasks",
    "grade_answer",
]
