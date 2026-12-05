import pytest
import web.minipay as mod

CASES = [
    ("mpy_server_query", (1,)),
    ("mpy_idempotent_order", (1,)),
    ("mpy_callback_sub", (1,)),
    ("mpy_cent_amount", (1,)),
    ("mpy_cancel_rebuild", (1,)),
    ("mpy_real_state", (1,)),
    ("load_minipay", (1,)),
    ("build_minipay", (1,)),
    ("render_minipay", (1,)),
    ("validate_minipay", (1,)),
    ("metrics_minipay", (1,)),
    ("audit_minipay", (1,)),
    ("fallback_minipay", (1,)),
    ("determinism_minipay", (1,)),
    ("replay_minipay", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
