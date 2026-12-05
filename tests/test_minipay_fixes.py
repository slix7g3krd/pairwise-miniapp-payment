"""六条支付修复原则的回归测试。

这些用例对应反馈中的六个线上故障场景，直接驱动 ``web.minipay`` 的
运行时与 15 个契约入口，全部使用确定性脚本，不做真实网络/睡眠。
"""

import pytest

import web.minipay as mp


# ---------------------------------------------------------------------------
# 金额：按分单位计算
# ---------------------------------------------------------------------------

def test_money_helpers_exact_integer_fen():
    assert mp.yuan_to_fen("99.00") == 9900
    assert mp.yuan_to_fen("20.01") == 2001
    assert mp.yuan_to_fen("0.29") == 29          # 旧 float 链路 int(0.29*100)=28
    assert mp.fen_to_yuan(7899) == "78.99"
    assert mp.fen_to_yuan(17512) == "175.12"
    assert mp.naive_float_yuan_to_fen(0.29) == 28  # 缺陷对照确实少 1 分


def test_cent_amount_entry_proves_coupon_consistency():
    r = mp.mpy_cent_amount(1)
    assert r["ok"] is True
    # 99.00 元 - 满50减20.01 = 78.99 元 = 7899 分
    assert r["amount_fen"] == 9900
    assert r["coupon_fen"] == 2001
    assert r["payable_fen"] == 7899
    assert r["payable_yuan"] == "78.99"
    # 旧浮点链路会算出 7898 分（少一分），新链路捕获该漂移
    assert r["legacy_float_payable_fen"] == 7898
    assert r["float_drift_fen"] == 1
    assert r["float_drift_reproduced"] is True
    # 订单页 / 支付请求 / 渠道扣款 / 服务端计算四处金额完全一致
    assert r["all_surfaces_consistent"] is True
    assert r["amount_mismatch_fen"] == 0
    assert r["integer_fen_only"] is True
    # 88 折：19900 * (100-12) / 100 = 17512
    pct = r["percent_coupon_demo"]
    assert pct["discount_fen"] == 2388
    assert pct["payable_fen"] == 17512
    assert pct["payable_yuan"] == "175.12"


def test_cent_amount_accepts_dict_input():
    r = mp.mpy_cent_amount({"amount_yuan": "100.00", "coupon_id": "CPN_88"})
    assert r["ok"] is True
    assert r["amount_fen"] == 10000
    assert r["payable_fen"] == 8800
    assert r["payable_yuan"] == "88.00"


# ---------------------------------------------------------------------------
# 下单：按幂等键
# ---------------------------------------------------------------------------

def test_idempotent_order_same_key_creates_one_order():
    r = mp.mpy_idempotent_order(1)
    assert r["ok"] is True
    assert r["same_order"] is True
    assert r["orders_created_for_intent"] == 1
    assert r["created_on_first"] is True
    assert r["second_was_replay"] is True
    assert r["idempotent_hits"] >= 1
    assert r["payment_params_same_order"] is True
    assert r["prepay_reused"] is True
    assert r["gateway_prepay_count_for_intent"] == 1
    assert r["charged_order_count"] == 1
    # 没有幂等键保护时，两次点击就是两笔订单（缺陷对照）
    assert r["naive_two_clicks_orders"] == 2
    assert len(set(r["naive_order_ids"])) == 2
    assert r["idempotency_conflict_rejected"] is True


def test_runtime_idempotency_conflict_on_same_key_different_payload():
    app = mp.MinipayRuntime(seed=7)
    req = {"items": [{"sku": "SKU_BOOK"}],
           "idempotency_key": "K-CONFLICT"}
    app.create_order_detailed(req)
    with pytest.raises(mp.IdempotencyConflict) as ei:
        app.create_order_detailed({**req, "items": [{"sku": "SKU_VIP_MONTH"}]})
    assert ei.value.code == "IDEMPOTENCY_CONFLICT"


def test_distinct_keys_create_distinct_orders():
    app = mp.MinipayRuntime(seed=2)
    base = {"items": [{"sku": "SKU_BOOK"}], "user_id": "u1"}
    a = app.create_order_detailed({**base, "idempotency_key": "K-A"})["order"]
    b = app.create_order_detailed({**base, "idempotency_key": "K-B"})["order"]
    assert a.order_id != b.order_id
    assert len(app.orders) == 2


# ---------------------------------------------------------------------------
# 结果：按服务端查询（超时不等于失败）
# ---------------------------------------------------------------------------

def test_server_query_corrects_client_timeout_false_failure():
    r = mp.mpy_server_query(1)
    assert r["ok"] is True
    assert r["spinner_seconds"] == 10.0
    assert r["client_reported_status"] == "failed"
    assert "失败" in r["client_local_text"]
    # 服务端查询给出真相：已支付、已扣款
    assert r["server_final_status"] == "paid"
    assert r["corrected_false_failure"] is True
    assert r["polls"] == 2
    assert r["poll_history"][-1]["server_status"] == "paid"
    assert r["channel_charged"] is True
    assert r["payable_fen"] == 25901
    assert r["never_trust_client_timeout"] is True


def test_reconcile_keeps_polling_through_transient_errors():
    app = mp.MinipayRuntime(seed=3)
    order = app.create_order_detailed({
        "items": [{"sku": "SKU_BOOK"}], "idempotency_key": "K-Q"})["order"]
    app.request_payment(order.order_id)
    app.gateway.script_query(order.order_id, [
        {"error": "NETWORK_TIMEOUT"}, "SUCCESS"])
    app.gateway.settle(order)
    rec = app.reconcile_after_timeout(order.order_id,
                                      client_reported="failed", max_polls=4)
    assert rec["final_server_status"] == "paid"
    assert rec["corrected_false_failure"] is True
    assert len(rec["query_errors"]) == 1
    assert rec["query_errors"][0]["retryable"] is True


# ---------------------------------------------------------------------------
# 回调：按状态订阅
# ---------------------------------------------------------------------------

def test_callback_subscription_updates_page_live_and_dedupes():
    r = mp.mpy_callback_sub(1)
    assert r["ok"] is True
    assert r["subscribed"] is True
    assert r["callback_deliveries"] == 2
    assert r["first_applied"] is True
    assert r["second_duplicate"] is True
    assert r["duplicates_ignored"] == 1
    assert r["callbacks_applied"] == 1
    assert r["final_server_status"] == "paid"
    assert r["final_page_status"] == "paid"
    assert r["page_status_text"] == "支付成功"
    assert r["page_updated_by_subscription"] is True
    assert r["live_update_without_reentry"] is True
    assert r["reentry_required"] is False
    assert r["amount_verified"] is True
    # 篡改金额的回调被拒绝，订单保持支付中
    assert r["tampered_callback_rejected"] is True
    assert r["tampered_order_still_pending"] is True


def test_page_subscription_re_renders_from_server_state():
    app = mp.MinipayRuntime(seed=4)
    order = app.create_order_detailed({
        "items": [{"sku": "SKU_CLOUD_YEAR"}], "coupon_id": "CPN_3999",
        "idempotency_key": "K-PAGE"})["order"]
    app.request_payment(order.order_id)
    page = mp.PaymentPage(app, order.order_id)
    assert page.status == "paying"
    app.handle_callback(app.gateway.make_callback(order, "CB-1"))
    assert page.status == "paid"
    assert page.view["payable_yuan"] == "259.01"
    assert len(page.update_events) == 1
    assert page.update_events[0]["to"] == "paid"


def test_duplicate_callback_is_idempotent():
    app = mp.MinipayRuntime(seed=5)
    order = app.create_order_detailed({
        "items": [{"sku": "SKU_BOOK"}], "idempotency_key": "K-CB-DUP"})["order"]
    app.request_payment(order.order_id)
    payload = app.gateway.make_callback(order, "CB-DUP-1")
    assert app.handle_callback(payload)["applied"] is True
    again = app.handle_callback(dict(payload))
    assert again["duplicate"] is True
    assert app.duplicate_callbacks == 1
    assert app.get_order(order.order_id).status == "paid"


# ---------------------------------------------------------------------------
# 取消：按订单重建
# ---------------------------------------------------------------------------

def test_cancel_rebuild_creates_new_order_and_new_payment():
    r = mp.mpy_cancel_rebuild(1)
    assert r["ok"] is True
    assert r["order_ids_differ"] is True
    assert r["old_order_id"] != r["new_order_id"]
    assert r["old_status"] == "cancelled"
    assert r["old_cancelled"] is True
    assert r["old_prepay_closed"] is True
    assert r["old_payment_rejected_after_cancel"] is True
    assert r["new_status"] == "paying"
    assert r["prepay_ids_differ"] is True
    assert r["launched_order_id"] == r["new_order_id"]
    assert r["launched_uses_new_order"] is True
    assert r["reused_old_order_number"] is False
    assert r["cancel_then_rebuild_ok"] is True


def test_paying_cancelled_order_is_rejected_at_runtime():
    app = mp.MinipayRuntime(seed=6)
    order = app.create_order_detailed({
        "items": [{"sku": "SKU_VIP_MONTH"}], "idempotency_key": "K-CANCEL"})["order"]
    app.request_payment(order.order_id)
    app.cancel_order(order.order_id)
    with pytest.raises(mp.OrderStateError) as ei:
        app.request_payment(order.order_id)
    assert ei.value.code == "ORDER_CANCELLED"
    rebuilt = app.rebuild_after_cancel(
        {"items": [{"sku": "SKU_VIP_MONTH"}],
         "idempotency_key": "K-CANCEL",
         "_cancelled_order_id": order.order_id})
    assert rebuilt["new_order_id"] != order.order_id
    assert rebuilt["payment"]["order_id"] == rebuilt["new_order_id"]


# ---------------------------------------------------------------------------
# 页面：按真实状态
# ---------------------------------------------------------------------------

def test_real_state_entry_distinguishes_stale_and_live_page():
    r = mp.mpy_real_state(1)
    assert r["ok"] is True
    # 旧页面：回调到了但本地仍显示待支付，只能退出重进
    assert r["legacy_stale_status"] == "pending"
    assert r["legacy_stale_text"] == "待支付"
    assert r["server_status_after_callback"] == "paid"
    assert r["legacy_needed_exit_reentry"] is True
    # 修复后：订阅实时更新 + 进入对账
    assert r["mounted_status"] == "paying"
    assert r["fixed_live_status"] == "paid"
    assert r["fixed_status_text"] == "支付成功"
    assert r["server_status"] == "paid"
    assert r["page_matches_server"] is True
    assert r["fixed_reentry_required"] is False
    assert r["view_source"] == "server"
    assert r["payable_yuan"] == "259.01"


def test_render_entry_returns_server_derived_view():
    r = mp.render_minipay(1)
    assert r["ok"] is True
    assert r["status_consistent"] is True
    assert r["rendered_from_server"] is True
    assert r["view"]["status"] == "paid"
    assert r["view"]["payable_yuan"] == "175.12"


# ---------------------------------------------------------------------------
# 管线入口：校验 / 指标 / 审计 / 降级 / 确定性 / 重放 / 加载 / 构建
# ---------------------------------------------------------------------------

def test_validate_rejects_all_bad_configs():
    r = mp.validate_minipay(1)
    assert r["ok"] is True
    assert r["valid_accepted"] is True
    assert r["valid_payable_fen"] == 17799  # 9900*2 - 2001
    assert r["bad_config_rejected"] is True
    assert r["expected_codes_match"] is True
    assert r["all_errors_structured"] is True
    assert r["rejected_count"] == 9
    assert all(c["rejected"] for c in r["bad_cases"])


def test_fallback_keeps_confirming_when_query_never_recovers():
    r = mp.fallback_minipay(1)
    assert r["ok"] is True
    assert r["transient_recovered"] is True
    assert r["persistent_keeps_confirming"] is True
    assert r["persistent_final_status"] == "confirming"
    assert r["persistent_never_failed"] is True
    assert r["all_safe"] is True
    assert r["all_errors_structured"] is True


def test_determinism_runs_identical():
    r = mp.determinism_minipay(1)
    assert r["deterministic"] is True
    assert r["rerun_identical"] is True
    assert r["fingerprint_run1"] == r["fingerprint_run2"]
    assert all(r["checks"].values())


def test_replay_matches_live_and_skips_duplicates():
    r = mp.replay_minipay(1)
    assert r["ok"] is True
    assert r["matches_live"] is True
    assert r["duplicate_callbacks_skipped"] >= 1
    assert r["replayed_order_count"] >= 10


def test_metrics_and_audit_cover_all_stages():
    m = mp.metrics_minipay(1)
    assert m["ok"] is True
    assert m["all_requirements_met"] is True
    assert all(m["checks"].values())
    assert m["orders_total"] >= 10
    assert m["false_failures_corrected"] >= 2
    assert m["duplicate_callbacks_ignored"] >= 1
    # 篡改/不一致尝试全部被拦截，实际进入账本的金额错账为 0
    assert m["amount_mismatches"] == 0
    assert m["amount_tamper_attempts_blocked"] >= 2

    a = mp.audit_minipay(1)
    assert a["ok"] is True
    assert a["all_stages_ran"] is True
    stages = {e["stage"] for e in a["events"]}
    for required in ("order_created", "coupon_applied", "payment_requested",
                     "client_timeout", "server_query", "callback_received",
                     "callback_applied", "status_subscribed",
                     "order_cancelled", "order_rebuilt", "page_rendered"):
        assert required in stages, required


def test_load_and_build_entries():
    loaded = mp.load_minipay(1)
    assert loaded["ok"] is True
    assert loaded["loaded"] is True
    assert isinstance(loaded["runtime"], mp.MinipayRuntime)
    assert len(loaded["catalog"]) == 3
    assert len(loaded["coupons"]) == 4

    built = mp.build_minipay(1)
    assert built["ok"] is True
    assert built["build_consistent"] is True
    assert built["amounts_all_integer_fen"] is True
    assert built["server_payment_amount_match"] is True
    assert built["payable_fen"] == 25901
    assert built["payment"]["order_id"] == built["order_id"]


# ---------------------------------------------------------------------------
# 端到端：把反馈里的整条事故链在一个运行时里演完
# ---------------------------------------------------------------------------

def test_end_to_end_feedback_story():
    app = mp.MinipayRuntime(seed=20261206)

    # 1) 优惠券订单：金额全程分单位，三处一致
    req = {"user_id": "u1",
           "items": [{"sku": "SKU_BOOK", "qty": 1}],
           "coupon_id": "CPN_DRIFT_2001",
           "idempotency_key": "E2E-KEY-1"}
    order = app.create_order_detailed(req)["order"]
    pay = app.request_payment(order.order_id)
    assert pay["amount_fen"] == 7899 == order.payable_fen

    # 2) 切后台回来重复点击：同键幂等，没有第二笔订单
    again = app.create_order_detailed(dict(req))
    assert again["created"] is False
    assert again["order"].order_id == order.order_id

    # 3) 客户端转圈 10s 超时提示失败，但服务端查询真相是已支付
    app.gateway.script_query(order.order_id, ["SUCCESS"])
    app.simulate_client_timeout(order.order_id, 10.0)
    rec = app.reconcile_after_timeout(order.order_id,
                                      client_reported="failed", max_polls=3)
    assert rec["final_server_status"] == "paid"
    assert rec["corrected_false_failure"] is True

    # 4) 回调订阅页面实时拿到状态（重复回调去重）
    page = mp.PaymentPage(app, order.order_id)
    cb = app.gateway.make_callback(order, "E2E-CB-1")
    app.handle_callback(cb)
    app.handle_callback(dict(cb))
    assert page.status == "paid"
    assert app.duplicate_callbacks == 1

    # 5) 另一笔订单取消后重建：新订单号、新支付参数
    req2 = {"user_id": "u1", "items": [{"sku": "SKU_VIP_MONTH"}],
            "idempotency_key": "E2E-KEY-2"}
    old = app.create_order_detailed(req2)["order"]
    app.request_payment(old.order_id)
    app.cancel_order(old.order_id)
    rebuilt = app.rebuild_after_cancel(
        {**req2, "_cancelled_order_id": old.order_id})
    assert rebuilt["new_order_id"] != old.order_id
    assert rebuilt["payment"]["order_id"] == rebuilt["new_order_id"]
    assert app.get_order(old.order_id).status == "cancelled"
    assert app.get_order(rebuilt["new_order_id"]).status == "paying"

    # 6) 指标与审计反映正确结果，重放终态与在线一致
    metrics = app.metrics()
    assert metrics["amount_mismatches"] == 0
    assert metrics["amount_tamper_attempts_blocked"] == 0
    assert metrics["false_failures_corrected"] >= 1
    replay = mp.replay_events(app.domain_events, seed=app.seed, live_app=app)
    assert replay["matches_live"] is True
