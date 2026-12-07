import json
from pathlib import Path

import pytest
from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from orderflow.workflows import OrderWorkflow

HERE = Path(__file__).parent
HISTORIES = sorted(HERE.glob("histories/*.json"))


@pytest.mark.parametrize("path", HISTORIES, ids=lambda p: p.stem)
async def test_replay_order_history(path):
    data = json.loads(path.read_text())
    history = WorkflowHistory.from_json(path.stem, data)
    await Replayer(workflows=[OrderWorkflow]).replay_workflow(history)
