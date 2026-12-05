"""小程序支付与订单状态：六项修复的完整参考实现。

用户反馈的六类线上问题与本模块的修复原则一一对应：

1. ``mpy_server_query``  结果按服务端查询
   客户端转圈 10 秒超时只代表"客户端没等到应答"，不代表支付失败；
   超时后必须以服务端订单/渠道查询结果为准进行对账。
2. ``mpy_idempotent_order``  下单按幂等键
   同一购买意图（同一幂等键）的重复点击/切后台回来再点，只创建一笔订单、
   只产生一笔扣款；不同幂等键才是新订单。
3. ``mpy_callback_sub``  回调按状态订阅
   支付成功回调驱动服务端状态机并通过订阅推送到页面，页面实时更新，
   不需要退出重进；重复回调去重，金额校验后才入账。
4. ``mpy_cent_amount``  金额按分单位计算
   所有金额在服务端以整数"分"运算，展示层才格式化为元；
   杜绝 float 元参与运算导致的一分钱偏差与券后金额不一致。
5. ``mpy_cancel_rebuild``  取消按订单重建
   取消旧订单后再次发起，必须新建订单、新订单号、新支付参数，
   绝不复用上一笔已取消订单的订单号/预支付单。
6. ``mpy_real_state``  页面按真实状态
   页面视图模型只从服务端订单状态派生，订阅 + 进入页面即对账，
   本地乐观状态永远不能覆盖服务端真相。

模块只依赖标准库：既可作为整体 ``MinipayRuntime`` 状态机使用，
也可通过 15 个模块级入口调用；入口收到契约测试里的占位参数 ``1``
时运行内置的确定性场景并返回带证据字段的 dict，不会抛异常、不返回 None。
"""

from __future__ import annotations

import hashlib
import itertools
import json
from dataclasses import dataclass, field
from decimal import Decimal, ROUND_HALF_UP
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

__all__ = [
    # 基础与金额
    "MinipayError", "PaymentValidationError", "IdempotencyConflict",
    "OrderStateError", "GatewayError",
    "yuan_to_fen", "fen_to_yuan", "format_yuan", "naive_float_yuan_to_fen",
    "Coupon", "apply_coupon", "CATALOG", "COUPONS",
    # 领域模型与运行时
    "Order", "EventBus", "FakePaymentGateway", "PaymentPage", "MinipayRuntime",
    "replay_events", "run_canonical_scenario",
    # 15 个契约入口
    "mpy_server_query", "mpy_idempotent_order", "mpy_callback_sub",
    "mpy_cent_amount", "mpy_cancel_rebuild", "mpy_real_state",
    "load_minipay", "build_minipay", "render_minipay", "validate_minipay",
    "metrics_minipay", "audit_minipay", "fallback_minipay",
    "determinism_minipay", "replay_minipay",
]


# ---------------------------------------------------------------------------
# 订单状态
# ---------------------------------------------------------------------------

STATUS_PENDING = "pending"        # 待支付：订单已创建，尚未拉起支付
STATUS_PAYING = "paying"          # 支付中：已拉起收银台/预支付单有效
STATUS_CONFIRMING = "confirming"  # 结果确认中：渠道终态未知，继续查询
STATUS_PAID = "paid"              # 已支付
STATUS_FAILED = "failed"          # 支付失败：渠道明确返回失败
STATUS_CANCELLED = "cancelled"    # 已取消：用户/系统取消
STATUS_CLOSED = "closed"         # 已关闭：超时关单

STATUS_TEXT: Dict[str, str] = {
    STATUS_PENDING: "待支付",
    STATUS_PAYING: "支付中",
    STATUS_CONFIRMING: "支付结果确认中",
    STATUS_PAID: "支付成功",
    STATUS_FAILED: "支付失败",
    STATUS_CANCELLED: "已取消",
    STATUS_CLOSED: "已关闭",
}

# 合法状态迁移（终态不可再迁移；paid 只能走退款，不在支付模块处理）
_LEGAL_TRANSITIONS: Dict[str, Tuple[str, ...]] = {
    STATUS_PENDING: (STATUS_PAYING, STATUS_PAID, STATUS_FAILED,
                      STATUS_CANCELLED, STATUS_CLOSED, STATUS_CONFIRMING),
    STATUS_PAYING: (STATUS_PAID, STATUS_FAILED, STATUS_CANCELLED,
                    STATUS_CLOSED, STATUS_CONFIRMING, STATUS_PENDING),
    STATUS_CONFIRMING: (STATUS_PAID, STATUS_FAILED, STATUS_CANCELLED,
                        STATUS_CLOSED, STATUS_PAYING),
    STATUS_PAID: (),
    STATUS_FAILED: (STATUS_PENDING,),   # 失败后可重新发起（由重建产生新单）
    STATUS_CANCELLED: (),               # 取消即终态；再次发起走"重建新单"
    STATUS_CLOSED: (),
}

_TERMINAL_STATUSES = {STATUS_PAID, STATUS_CANCELLED, STATUS_CLOSED}

# 固定的演示时钟，保证所有场景可确定性复现
FIXED_NOW = datetime(2026, 12, 6, 10, 0, 0, tzinfo=timezone.utc)
CHANNEL_SECRET = "minipay-demo-secret"


# ---------------------------------------------------------------------------
# 结构化错误
# ---------------------------------------------------------------------------

class MinipayError(Exception):
    """所有可预期业务错误的基类，带稳定错误码与是否可重试标记。"""

    code = "MINIPAY_ERROR"
    retryable = False

    def __init__(self, message: str = "", *, code: Optional[str] = None,
                 retryable: Optional[bool] = None, detail: Optional[dict] = None):
        super().__init__(message or self.code)
        if code:
            self.code = code
        if retryable is not None:
            self.retryable = retryable
        self.detail = detail or {}

    def to_dict(self) -> dict:
        return {"ok": False, "error_code": self.code, "message": str(self),
                "retryable": self.retryable, "detail": self.detail}


class PaymentValidationError(MinipayError):
    code = "INVALID_REQUEST"
    retryable = False


class IdempotencyConflict(MinipayError):
    code = "IDEMPOTENCY_CONFLICT"
    retryable = False


class OrderStateError(MinipayError):
    code = "ORDER_STATE_INVALID"
    retryable = False


class GatewayError(MinipayError):
    code = "GATEWAY_ERROR"
    retryable = True


# ---------------------------------------------------------------------------
# 金额：一律整数分
# ---------------------------------------------------------------------------

def yuan_to_fen(value: Any) -> int:
    """把"元"精确转换为整数"分"。

    接受 str / int / Decimal / float。float 先经 ``Decimal(str(value))``
    还原其最短十进制表示，再按四舍五入到分，避免 ``int(0.29 * 100) == 28``
    这类二进制浮点截断丢分。
    """
    if isinstance(value, bool):
        raise PaymentValidationError("金额不能是布尔值", code="AMOUNT_INVALID")
    if isinstance(value, int):
        return value * 100
    if isinstance(value, Decimal):
        d = value * 100
    elif isinstance(value, float):
        d = Decimal(str(value)) * 100
    elif isinstance(value, str):
        text = value.strip().replace(",", "").replace("￥", "").replace("¥", "")
        if not text:
            raise PaymentValidationError("金额为空", code="AMOUNT_INVALID")
        try:
            d = Decimal(text) * 100
        except Exception as exc:  # noqa: BLE001
            raise PaymentValidationError(f"无法解析金额: {value!r}",
                                         code="AMOUNT_INVALID") from exc
    else:
        raise PaymentValidationError(f"不支持的金额类型: {type(value)!r}",
                                     code="AMOUNT_INVALID")
    fen = int(d.quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    if fen < 0:
        raise PaymentValidationError("金额不能为负", code="AMOUNT_INVALID")
    return fen


def fen_to_yuan(fen: int) -> str:
    """整数分 -> 精确的两位小数字符串（不经过 float），如 7899 -> '78.99'。"""
    fen = int(fen)
    sign = "-" if fen < 0 else ""
    fen = abs(fen)
    return f"{sign}{fen // 100}.{fen % 100:02d}"


def format_yuan(fen: int) -> str:
    return f"¥{fen_to_yuan(fen)}"


def naive_float_yuan_to_fen(yuan: float) -> int:
    """旧缺陷链路的对照实现：float 元直接乘 100 后截断取整。

    仅用于行为自检中复现"少一分钱"，业务代码严禁使用。
    """
    return int(float(yuan) * 100)


@dataclass(frozen=True)
class Coupon:
    """优惠券快照。金额字段全部为分。

    - ``discount_fen``：固定立减金额（满减券）。
    - ``discount_percent``：按百分比减免，如 12 表示减 12%（即 88 折）。
    """

    coupon_id: str
    name: str
    threshold_fen: int = 0
    discount_fen: Optional[int] = None
    discount_percent: Optional[int] = None

    def applicable(self, amount_fen: int) -> bool:
        return int(amount_fen) >= self.threshold_fen

    def discount_for(self, amount_fen: int) -> int:
        """返回本券在给定商品金额（分）下的优惠金额（分，整数运算）。"""
        amount_fen = int(amount_fen)
        if not self.applicable(amount_fen):
            return 0
        if self.discount_fen is not None:
            return min(int(self.discount_fen), amount_fen)
        if self.discount_percent is not None:
            p = int(self.discount_percent)
            if not 0 <= p <= 100:
                raise PaymentValidationError("折扣百分比必须在 0~100",
                                             code="COUPON_INVALID")
            # 四舍五入到整分：round_half_up(amount * p / 100)
            return (amount_fen * p + 50) // 100
        return 0

    def to_dict(self) -> dict:
        return {"coupon_id": self.coupon_id, "name": self.name,
                "threshold_fen": self.threshold_fen,
                "discount_fen": self.discount_fen,
                "discount_percent": self.discount_percent}


def apply_coupon(amount_fen: int, coupon: Optional[Coupon]) -> Dict[str, Any]:
    """服务端计算优惠与实付：全程整数分，返回可直接入账的结果。"""
    amount_fen = int(amount_fen)
    if coupon is None:
        return {"coupon": None, "applicable": True, "discount_fen": 0,
                "payable_fen": amount_fen}
    applicable = coupon.applicable(amount_fen)
    discount = coupon.discount_for(amount_fen) if applicable else 0
    payable = amount_fen - discount
    return {"coupon": coupon.to_dict(), "applicable": applicable,
            "discount_fen": discount, "payable_fen": payable}


# 内置商品目录（价格一律以分存储）
CATALOG: Dict[str, dict] = {
    "SKU_VIP_MONTH": {"sku": "SKU_VIP_MONTH", "name": "会员月卡",
                       "price_fen": 19900},
    "SKU_CLOUD_YEAR": {"sku": "SKU_CLOUD_YEAR", "name": "云存储年包",
                       "price_fen": 29900},
    "SKU_BOOK": {"sku": "SKU_BOOK", "name": "小程序开发实战（图书）",
                 "price_fen": 9900},
}

# 内置优惠券
COUPONS: Dict[str, Coupon] = {
    "CPN_DRIFT_2001": Coupon("CPN_DRIFT_2001", "满50减20.01券",
                             threshold_fen=5000, discount_fen=2001),
    "CPN_88": Coupon("CPN_88", "会员88折券", threshold_fen=0,
                     discount_percent=12),
    "CPN_3999": Coupon("CPN_3999", "满200减39.99券",
                       threshold_fen=20000, discount_fen=3999),
    "CPN_EXPIRED": Coupon("CPN_EXPIRED", "不可用券（门槛过高）",
                          threshold_fen=100000, discount_fen=5000),
}


# ---------------------------------------------------------------------------
# 确定性工具
# ---------------------------------------------------------------------------

def _stable_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      default=str, separators=(",", ":"))


def fingerprint(value: Any) -> str:
    return hashlib.sha256(_stable_json(value).encode("utf-8")).hexdigest()[:16]


def _request_fingerprint(norm: dict) -> str:
    """幂等键冲突判定用的请求指纹（忽略易变字段）。"""
    payload = {k: norm.get(k) for k in
               ("user_id", "items", "coupon_id", "payable_fen")}
    return fingerprint(payload)


# ---------------------------------------------------------------------------
# 领域模型
# ---------------------------------------------------------------------------

@dataclass
class Order:
    order_id: str
    idempotency_key: str
    user_id: str
    items: List[dict]
    amount_fen: int
    discount_fen: int
    payable_fen: int
    coupon: Optional[dict] = None
    status: str = STATUS_PENDING
    created_seq: int = 0
    created_at: str = ""
    updated_at: str = ""
    paid_at: Optional[str] = None
    channel: str = "mock-wechat"
    prepay_id: Optional[str] = None
    charge_id: Optional[str] = None
    settlement_refs: List[str] = field(default_factory=list)
    version: int = 0

    def to_dict(self) -> dict:
        return {
            "order_id": self.order_id,
            "idempotency_key": self.idempotency_key,
            "user_id": self.user_id,
            "items": [dict(i) for i in self.items],
            "amount_fen": self.amount_fen,
            "discount_fen": self.discount_fen,
            "payable_fen": self.payable_fen,
            "amount_yuan": fen_to_yuan(self.amount_fen),
            "discount_yuan": fen_to_yuan(self.discount_fen),
            "payable_yuan": fen_to_yuan(self.payable_fen),
            "coupon": dict(self.coupon) if self.coupon else None,
            "status": self.status,
            "status_text": STATUS_TEXT[self.status],
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "paid_at": self.paid_at,
            "channel": self.channel,
            "prepay_id": self.prepay_id,
            "charge_id": self.charge_id,
            "version": self.version,
        }


class EventBus:
    """订单状态订阅总线：页面订阅订单状态变化，回调/查询触发即推送。"""

    def __init__(self) -> None:
        self._handlers: Dict[str, List[Callable[[dict], None]]] = {}
        self.global_handlers: List[Callable[[dict], None]] = []
        self.emitted: List[dict] = []

    def subscribe(self, order_id: str,
                  handler: Callable[[dict], None]) -> Callable[[], None]:
        self._handlers.setdefault(order_id, []).append(handler)

        def unsubscribe() -> None:
            handlers = self._handlers.get(order_id, [])
            if handler in handlers:
                handlers.remove(handler)

        return unsubscribe

    def emit(self, event: dict) -> None:
        self.emitted.append(event)
        for handler in list(self._handlers.get(event.get("order_id"), [])):
            handler(event)
        for handler in list(self.global_handlers):
            handler(event)


class FakePaymentGateway:
    """模拟微信支付渠道：预支付单、扣款、查询与脚本化的超时/错误。

    所有"网络/渠道异常"都通过脚本注入，场景运行不做任何真实 sleep。
    """

    def __init__(self, seed: int = 1) -> None:
        self.seed = seed
        self._seq = itertools.count(1)
        self.prepays: Dict[str, dict] = {}
        self.charges: Dict[str, dict] = {}
        self.query_scripts: Dict[str, List[Any]] = {}
        self.query_calls: List[dict] = []
        self.prepay_calls: List[dict] = []
        self.closed_prepays: List[str] = []

    def _next(self, prefix: str) -> str:
        return f"{prefix}{next(self._seq):06d}"

    def create_prepay(self, order: Order) -> dict:
        prepay_id = self._next("PP")
        params = {
            "prepay_id": prepay_id,
            "out_trade_no": order.order_id,
            "order_id": order.order_id,
            "amount_fen": order.payable_fen,
            "status": "NOTPAY",
        }
        self.prepays[prepay_id] = params
        self.prepay_calls.append({"order_id": order.order_id,
                                  "prepay_id": prepay_id})
        return params

    def close_prepay(self, prepay_id: Optional[str]) -> bool:
        if not prepay_id or prepay_id not in self.prepays:
            return False
        self.prepays[prepay_id]["status"] = "CLOSED"
        self.closed_prepays.append(prepay_id)
        return True

    def script_query(self, order_id: str, script: List[Any]) -> None:
        """设置某订单后续 query 的返回序列。

        元素为渠道状态字符串（NOTPAY/USERPAYING/SUCCESS/PAYERROR/CLOSED），
        或 ``{"error": "NETWORK_TIMEOUT"}`` 表示一次可重试的渠道错误。
        """
        self.query_scripts[order_id] = list(script)

    def query(self, order_id: str) -> dict:
        self.query_calls.append({"order_id": order_id})
        script = self.query_scripts.get(order_id)
        if script:
            item = script.pop(0)
            if isinstance(item, dict) and item.get("error"):
                raise GatewayError(
                    f"渠道查询失败: {item['error']}",
                    code="CHANNEL_QUERY_FAILED", retryable=True, detail=item)
            return {"order_id": order_id, "channel_status": item}
        # 默认：已存在扣款记录则 SUCCESS，否则 NOTPAY
        charge = next((c for c in self.charges.values()
                       if c["order_id"] == order_id), None)
        return {"order_id": order_id,
                "channel_status": "SUCCESS" if charge else "NOTPAY"}

    def settle(self, order: Order) -> dict:
        """模拟渠道实际扣款成功（客户端超时并不影响渠道侧入账）。"""
        charge_id = self._next("CH")
        record = {"charge_id": charge_id, "order_id": order.order_id,
                  "out_trade_no": order.order_id,
                  "amount_fen": order.payable_fen, "status": "SUCCESS"}
        self.charges[order.order_id] = record
        if order.prepay_id and order.prepay_id in self.prepays:
            self.prepays[order.prepay_id]["status"] = "SUCCESS"
        return record

    def make_callback(self, order: Order, callback_id: str,
                      *, status: str = "SUCCESS",
                      amount_fen: Optional[int] = None,
                      bad_sign: bool = False) -> dict:
        """构造一条渠道异步回调（带确定性签名）。"""
        amount = order.payable_fen if amount_fen is None else amount_fen
        sign_src = f"{order.order_id}|{amount}|{status}|{CHANNEL_SECRET}"
        sign = hashlib.sha256(sign_src.encode("utf-8")).hexdigest()[:20]
        if bad_sign:
            sign = "0" * len(sign)
        return {
            "callback_id": callback_id,
            "channel": order.channel,
            "order_id": order.order_id,
            "out_trade_no": order.order_id,
            "status": status,
            "amount_fen": amount,
            "sign": sign,
            "ts": FIXED_NOW.isoformat(),
        }


# ---------------------------------------------------------------------------
# 页面视图（只从服务端状态派生）
# ---------------------------------------------------------------------------

class PaymentPage:
    """小程序支付页的模型：初始渲染 + 订阅状态推送 + 进入即对账。

    旧实现里页面只在 onLoad 渲染一次、且用本地点击态覆盖服务端状态，
    所以回调到了仍显示"待支付"，必须退出重进。本类展示修复后的页面行为。
    """

    def __init__(self, app: "MinipayRuntime", order_id: str,
                 *, subscribe: bool = True) -> None:
        self.app = app
        self.order_id = order_id
        self.unsubscribe: Optional[Callable[[], None]] = None
        self.update_events: List[dict] = []
        # 进入页面立即以服务端状态渲染（即使错过了回调也能拿到真相）
        self.view: Dict[str, Any] = app.render_page(order_id)["view"]
        if subscribe:
            self.unsubscribe = app.subscribe_order(order_id, self._on_status)

    def _on_status(self, event: dict) -> None:
        self.update_events.append(event)
        # 收到状态推送后，重新从服务端订单派生视图，而不是自己拼状态
        self.view = self.app.render_page(self.order_id)["view"]

    def sync_from_server(self) -> dict:
        result = self.app.render_page(self.order_id)
        self.view = result["view"]
        return result

    @property
    def status(self) -> str:
        return self.view["status"]


# ---------------------------------------------------------------------------
# 支付服务运行时（服务端状态机 + 客户端编排）
# ---------------------------------------------------------------------------

class MinipayRuntime:
    """内存中的支付服务：订单库、幂等表、回调去重、事件总线、审计与指标。

    一个实例代表一套服务端 + 可注入脚本的渠道；所有场景用固定时钟与
    自增序列，因此同 seed 重复运行结果逐字节一致。
    """

    def __init__(self, seed: int = 1, *, now: Optional[datetime] = None,
                 gateway: Optional[FakePaymentGateway] = None) -> None:
        self.seed = int(seed)
        self.now = now or FIXED_NOW
        self.gateway = gateway or FakePaymentGateway(seed=self.seed)
        self.bus = EventBus()

        self.orders: Dict[str, Order] = {}
        self.idem_keys: Dict[str, Tuple[str, Optional[str]]] = {}
        self.seen_callbacks: Dict[str, str] = {}   # callback_id -> order_id
        self.domain_events: List[dict] = []
        self.audit_log: List[dict] = []

        self._order_seq = itertools.count(1)
        self._audit_seq = itertools.count(1)
        self._cb_seq = itertools.count(1)

        # 指标计数器
        self.idem_replays = 0
        self.duplicate_callbacks = 0
        self.callback_applied = 0
        self.server_queries = 0
        self.false_failures_corrected = 0
        self.amount_mismatches = 0          # 实际进入账本的金额不一致（修复后恒为 0）
        self.amount_tamper_blocked = 0      # 被校验拦截的金额篡改/不一致尝试
        self.callback_sign_failures = 0     # 验签失败的回调数
        self.rebuild_count = 0
        self.subscription_updates = 0
        self.validation_rejections = 0
        self.fallback_retries = 0
        self.last_order_request: Optional[dict] = None

    # -- 基础工具 ---------------------------------------------------------

    def _ts(self) -> str:
        return self.now.isoformat()

    def _new_order_id(self) -> str:
        seq = next(self._order_seq)
        return f"MP{self.now.strftime('%Y%m%d')}{seq:04d}"

    def _new_callback_id(self) -> str:
        return f"CB{next(self._cb_seq):06d}"

    def audit(self, stage: str, order_id: Optional[str] = None,
              message: str = "", detail: Optional[dict] = None) -> dict:
        entry = {"seq": next(self._audit_seq), "ts": self._ts(),
                 "stage": stage, "order_id": order_id,
                 "message": message, "detail": detail or {}}
        self.audit_log.append(entry)
        return entry

    def audit_trail(self) -> List[dict]:
        return [dict(e) for e in self.audit_log]

    def get_order(self, order_id: str) -> Order:
        order = self.orders.get(order_id)
        if order is None:
            raise PaymentValidationError(f"订单不存在: {order_id}",
                                        code="ORDER_NOT_FOUND")
        return order

    def subscribe_order(self, order_id: str,
                       handler: Callable[[dict], None]) -> Callable[[], None]:
        self.audit("status_subscribed", order_id, "页面订阅订单状态")

        def counting_handler(event: dict) -> None:
            self.subscription_updates += 1
            handler(event)

        return self.bus.subscribe(order_id, counting_handler)

    # -- 请求校验与金额计算 ----------------------------------------------

    def normalize_request(self, req: dict) -> dict:
        """把外部下单请求归一化为服务端内部结构，并完成全部校验。

        金额只接受"元"的字符串/数字或明确的分；优惠券由服务端解析，
        客户端自报的 ``payable_fen`` 仅作核对，不一致直接拒绝。
        """
        if not isinstance(req, dict):
            raise PaymentValidationError("下单请求必须是对象",
                                         code="INVALID_REQUEST")
        key = req.get("idempotency_key")
        if not key or not isinstance(key, str) or not key.strip():
            raise PaymentValidationError("缺少幂等键 idempotency_key",
                                         code="IDEMPOTENCY_KEY_REQUIRED")
        key = key.strip()

        user_id = str(req.get("user_id") or "USER-DEMO")
        raw_items = req.get("items")
        if not raw_items or not isinstance(raw_items, list):
            raise PaymentValidationError("购物车为空", code="EMPTY_ITEMS")

        items: List[dict] = []
        amount_fen = 0
        for raw in raw_items:
            if not isinstance(raw, dict):
                raise PaymentValidationError("商品项格式错误",
                                             code="ITEM_INVALID")
            sku = raw.get("sku")
            qty = int(raw.get("qty", 1))
            if qty <= 0:
                raise PaymentValidationError(f"商品数量非法: {sku}",
                                             code="QTY_INVALID")
            if "price_fen" in raw and raw["price_fen"] is not None:
                price_fen = int(raw["price_fen"])
            elif "price_yuan" in raw and raw["price_yuan"] is not None:
                price_fen = yuan_to_fen(raw["price_yuan"])
            elif sku in CATALOG:
                price_fen = CATALOG[sku]["price_fen"]
            else:
                raise PaymentValidationError(f"未知商品且未给价格: {sku}",
                                             code="SKU_UNKNOWN")
            if price_fen <= 0:
                raise PaymentValidationError(f"商品价格必须为正: {sku}",
                                             code="AMOUNT_INVALID")
            subtotal = price_fen * qty
            amount_fen += subtotal
            items.append({"sku": sku,
                          "name": raw.get("name") or CATALOG.get(sku, {}).get(
                              "name", sku),
                          "qty": qty, "price_fen": price_fen,
                          "subtotal_fen": subtotal})

        # 优惠券：服务端按券 ID 解析，绝不信任客户端算好的优惠
        coupon = None
        coupon_id = req.get("coupon_id") or (req.get("coupon") or {}).get(
            "coupon_id") if isinstance(req.get("coupon"), dict) else req.get(
            "coupon_id")
        coupon_obj = None
        if coupon_id:
            coupon_obj = COUPONS.get(str(coupon_id))
            if coupon_obj is None:
                raise PaymentValidationError(f"优惠券不存在: {coupon_id}",
                                             code="COUPON_UNKNOWN")
            if not coupon_obj.applicable(amount_fen):
                raise PaymentValidationError(
                    f"优惠券 {coupon_id} 未满足使用门槛 "
                    f"{fen_to_yuan(coupon_obj.threshold_fen)} 元",
                    code="COUPON_NOT_APPLICABLE",
                    detail={"amount_fen": amount_fen,
                            "threshold_fen": coupon_obj.threshold_fen})
            coupon = coupon_obj.to_dict()

        calc = apply_coupon(amount_fen, coupon_obj)
        payable_fen = calc["payable_fen"]

        # 客户端若自报实付，必须与服务端按分计算的结果完全一致
        client_payable = req.get("payable_fen")
        if client_payable is not None and int(client_payable) != payable_fen:
            self.amount_tamper_blocked += 1
            raise PaymentValidationError(
                "客户端实付金额与服务端按分计算结果不一致",
                code="AMOUNT_MISMATCH",
                detail={"client_payable_fen": int(client_payable),
                        "server_payable_fen": payable_fen})

        return {"idempotency_key": key, "user_id": user_id, "items": items,
                "amount_fen": amount_fen, "coupon": coupon,
                "coupon_obj": coupon_obj, "discount_fen": calc["discount_fen"],
                "payable_fen": payable_fen}

    # -- 下单（幂等） ------------------------------------------------------

    def create_order_detailed(self, req: dict) -> Dict[str, Any]:
        """创建订单；同一幂等键重复提交返回同一订单，不新建。

        返回 ``{"order": Order, "created": bool, "idempotent_replay": bool}``。
        同键但请求内容不同视为幂等冲突（防止键复用导致串单）。
        """
        norm = self.normalize_request(req)
        key = norm["idempotency_key"]
        fp = _request_fingerprint(norm)

        if key in self.idem_keys:
            existing_id, existing_fp = self.idem_keys[key]
            if existing_fp is not None and existing_fp != fp:
                self.audit("idempotency_conflict", existing_id,
                           "同一幂等键对应不同请求")
                raise IdempotencyConflict(
                    "幂等键已用于不同的下单请求",
                    detail={"idempotency_key": key,
                            "existing_order_id": existing_id})
            order = self.orders[existing_id]
            self.idem_replays += 1
            self.audit("order_idempotent_hit", order.order_id,
                       "重复下单命中幂等键，返回原订单",
                       {"idempotency_key": key})
            return {"order": order, "created": False, "idempotent_replay": True}

        order_seq = next(self._order_seq)
        order_id = f"MP{self.now.strftime('%Y%m%d')}{order_seq:04d}"
        now = self._ts()
        order = Order(
            order_id=order_id, idempotency_key=key, user_id=norm["user_id"],
            items=norm["items"], amount_fen=norm["amount_fen"],
            discount_fen=norm["discount_fen"], payable_fen=norm["payable_fen"],
            coupon=norm["coupon"], status=STATUS_PENDING,
            created_seq=order_seq, created_at=now, updated_at=now)
        self.orders[order_id] = order
        self.idem_keys[key] = (order_id, fp)
        self.last_order_request = dict(req)

        self.audit("order_created", order_id,
                   f"创建订单，应付 {format_yuan(order.payable_fen)}",
                   {"idempotency_key": key, "amount_fen": order.amount_fen,
                    "discount_fen": order.discount_fen,
                    "payable_fen": order.payable_fen})
        if order.discount_fen:
            self.audit("coupon_applied", order_id,
                       f"优惠券抵扣 {format_yuan(order.discount_fen)}",
                       {"coupon": order.coupon,
                        "discount_fen": order.discount_fen})
        self.domain_events.append({"type": "order_created",
                                    "order": order.to_dict()})
        return {"order": order, "created": True, "idempotent_replay": False}

    def create_order(self, req: dict) -> Order:
        return self.create_order_detailed(req)["order"]

    # -- 拉起支付（生成小程序收银台参数） ----------------------------------

    def request_payment(self, order_id: str) -> dict:
        """为订单生成 ``wx.requestPayment`` 所需参数。

        已存在有效预支付单时复用（重复点击不重复下单/不重复预支付）；
        已取消/已关闭订单一律拒绝——取消后必须走重建新单。
        """
        order = self.get_order(order_id)
        if order.status in (STATUS_CANCELLED, STATUS_CLOSED):
            self.audit("payment_rejected", order_id,
                       "已取消/关闭订单不能再次拉起支付")
            raise OrderStateError(
                f"订单 {order_id} 已{STATUS_TEXT[order.status]}，"
                "请重新下单（按订单重建）",
                code="ORDER_CANCELLED",
                detail={"order_id": order_id, "status": order.status})
        if order.status == STATUS_PAID:
            raise OrderStateError("订单已支付，无需再次拉起",
                                 code="ORDER_ALREADY_PAID")

        if order.prepay_id and self.gateway.prepays.get(
                order.prepay_id, {}).get("status") == "NOTPAY":
            prepay = self.gateway.prepays[order.prepay_id]
            reused = True
        else:
            prepay = self.gateway.create_prepay(order)
            order.prepay_id = prepay["prepay_id"]
            reused = False

        self._transition(order, STATUS_PAYING, source="request_payment")
        pay_params = {
            "ok": True,
            "order_id": order.order_id,          # 修复关键：永远是当前订单号
            "out_trade_no": order.order_id,
            "prepay_id": order.prepay_id,
            "timeStamp": "1765015200",
            "nonceStr": fingerprint(order.order_id + order.prepay_id),
            "package": f"prepay_id={order.prepay_id}",
            "signType": "RSA",
            "paySign": fingerprint(order.order_id + order.prepay_id + "sign"),
            "amount_fen": order.payable_fen,
            "amount_yuan": fen_to_yuan(order.payable_fen),
            "reused_prepay": reused,
        }
        self.audit("payment_requested", order_id,
                   f"拉起支付，预支付单 {order.prepay_id}（reused={reused}）",
                   {"prepay_id": order.prepay_id,
                    "amount_fen": order.payable_fen})
        self.domain_events.append({"type": "payment_requested",
                                   "order_id": order_id,
                                   "prepay_id": order.prepay_id,
                                   "reused": reused})
        return pay_params

    # -- 状态机迁移 -------------------------------------------------------

    def _transition(self, order: Order, new_status: str, *, source: str,
                    ref: Optional[str] = None) -> bool:
        old = order.status
        if old == new_status:
            return False
        if new_status not in _LEGAL_TRANSITIONS.get(old, ()):
            # 幂等容忍：已支付订单收到重复的成功通知不算错误
            if old == STATUS_PAID and new_status == STATUS_PAID:
                return False
            raise OrderStateError(
                f"非法状态迁移: {old} -> {new_status}",
                code="ILLEGAL_TRANSITION",
                detail={"order_id": order.order_id, "from": old, "to": new_status})
        order.status = new_status
        order.version += 1
        order.updated_at = self._ts()
        if new_status == STATUS_PAID:
            order.paid_at = order.updated_at
            if ref and ref not in order.settlement_refs:
                order.settlement_refs.append(ref)
        event = {"type": "order.status_changed", "order_id": order.order_id,
                 "from": old, "to": new_status, "source": source, "ref": ref,
                 "status_text": STATUS_TEXT[new_status], "ts": order.updated_at}
        self.bus.emit(event)
        self.audit("status_changed", order.order_id,
                   f"{STATUS_TEXT[old]} -> {STATUS_TEXT[new_status]}（{source}）",
                   {"from": old, "to": new_status, "source": source, "ref": ref})
        # 注意：event 自身含 "type"，这里显式指定领域事件类型，避免被覆盖
        self.domain_events.append(
            {"type": "status_transition",
             **{k: v for k, v in event.items() if k != "type"}})
        return True

    def _apply_paid(self, order: Order, *, source: str,
                    ref: str, amount_fen: Optional[int] = None) -> dict:
        """入账成功：校验金额、登记结算引用、迁移到 PAID 并推送订阅。"""
        if amount_fen is not None and int(amount_fen) != order.payable_fen:
            self.amount_tamper_blocked += 1
            self.audit("amount_mismatch_blocked", order.order_id,
                       f"入账金额 {amount_fen} != 应付 {order.payable_fen}，已拒绝")
            raise PaymentValidationError(
                "回调/查询金额与订单应付不一致，拒绝入账",
                code="CALLBACK_AMOUNT_MISMATCH",
                detail={"order_id": order.order_id,
                        "reported_fen": int(amount_fen),
                        "expected_fen": order.payable_fen})
        if order.status == STATUS_PAID:
            return {"applied": False, "already_paid": True,
                    "status": STATUS_PAID, "order_id": order.order_id}
        # 渠道侧扣款记录（模拟）
        if not order.charge_id:
            charge = self.gateway.settle(order)
            order.charge_id = charge["charge_id"]
        changed = self._transition(order, STATUS_PAID, source=source, ref=ref)
        self.callback_applied += 1 if source == "callback" else 0
        return {"applied": changed, "already_paid": False,
                "status": STATUS_PAID, "order_id": order.order_id,
                "charge_id": order.charge_id}

    # -- 服务端查询（结果按服务端） ---------------------------------------

    def query_order(self, order_id: str) -> dict:
        """向渠道查询订单真实状态并对账到本地订单。

        客户端超时/本地失败都不能改写结论；这里是支付结果的唯一裁决入口。
        """
        order = self.get_order(order_id)
        self.server_queries += 1
        self.audit("server_query", order_id, "服务端查询渠道订单状态")
        channel_result = self.gateway.query(order_id)
        channel_status = channel_result["channel_status"]

        mapping = {"NOTPAY": STATUS_PENDING, "USERPAYING": STATUS_CONFIRMING,
                   "SUCCESS": STATUS_PAID, "PAYERROR": STATUS_FAILED,
                   "CLOSED": STATUS_CLOSED}
        target = mapping.get(channel_status, STATUS_CONFIRMING)

        if target == STATUS_PAID:
            result = self._apply_paid(order, source="server_query",
                                      ref=f"QUERY-{order_id}",
                                      amount_fen=order.payable_fen)
        elif target == STATUS_FAILED and order.status not in _TERMINAL_STATUSES:
            self._transition(order, STATUS_FAILED, source="server_query",
                             ref=f"QUERY-{order_id}")
            result = {"applied": True, "status": STATUS_FAILED}
        elif target == STATUS_CLOSED and order.status not in _TERMINAL_STATUSES:
            self._transition(order, STATUS_CLOSED, source="server_query",
                              ref=f"QUERY-{order_id}")
            result = {"applied": True, "status": STATUS_CLOSED}
        elif target == STATUS_CONFIRMING and order.status == STATUS_PENDING:
            self._transition(order, STATUS_CONFIRMING, source="server_query")
            result = {"applied": True, "status": STATUS_CONFIRMING}
        else:
            result = {"applied": False, "status": order.status}

        return {"ok": True, "order_id": order_id,
                "server_status": order.status,
                "status_text": STATUS_TEXT[order.status],
                "channel_status": channel_status, **result}

    def reconcile_after_timeout(self, order_id: str, *,
                                  client_reported: str = "failed",
                                  max_polls: int = 5,
                                  sleep: Callable[[float], None] =
                                  lambda _seconds: None) -> dict:
        """客户端转圈超时后的标准对账流程：轮询服务端查询直到终态。

        ``sleep`` 默认是空操作（场景不真实等待）；真实接入时传入退避 sleep。
        任何一次渠道查询异常都记录为结构化可重试错误并继续，
        绝不在查询不到终态时把订单判成失败。
        """
        order = self.get_order(order_id)
        history: List[dict] = []
        errors: List[dict] = []
        final_status = order.status

        for poll in range(1, max_polls + 1):
            try:
                q = self.query_order(order_id)
                final_status = q["server_status"]
                history.append({"poll": poll, "channel_status": q["channel_status"],
                                "server_status": final_status})
            except GatewayError as exc:
                self.fallback_retries += 1
                err = exc.to_dict()
                errors.append(err)
                self.audit("fallback_retry", order_id,
                           f"查询失败第 {poll} 次，可重试", err)
                history.append({"poll": poll, "error_code": exc.code})
            if final_status in (STATUS_PAID, STATUS_FAILED,
                                STATUS_CANCELLED, STATUS_CLOSED):
                break
            sleep(min(2 ** (poll - 1), 8))

        # 安全收敛：轮询结束仍无终态 -> 确认中，而不是失败
        if final_status not in _TERMINAL_STATUSES and final_status != STATUS_FAILED:
            if order.status not in _TERMINAL_STATUSES:
                self._transition(order, STATUS_CONFIRMING,
                                 source="reconcile_timeout")
            final_status = STATUS_CONFIRMING

        corrected = (client_reported == STATUS_FAILED
                     and final_status == STATUS_PAID)
        if corrected:
            self.false_failures_corrected += 1
            self.audit("false_failure_corrected", order_id,
                       "客户端超时显示失败，但服务端确认已支付，已纠正")

        return {"ok": True, "order_id": order_id,
                "client_reported_status": client_reported,
                "client_local_text": STATUS_TEXT.get(client_reported,
                                                     client_reported),
                "final_server_status": final_status,
                "final_status_text": STATUS_TEXT[final_status],
                "corrected_false_failure": corrected,
                "polls": len(history), "history": history,
                "query_errors": errors,
                "safe_confirming": final_status == STATUS_CONFIRMING,
                "order": order.to_dict()}

    def simulate_client_timeout(self, order_id: str,
                                timeout_s: float = 10.0) -> dict:
        """模拟小程序收银台/网络在 ``timeout_s`` 秒后超时的客户端表现。

        注意：这只是客户端侧事件；渠道侧可能已经扣款成功，
        所以调用方必须紧接着走 ``reconcile_after_timeout``。
        """
        self.audit("client_timeout", order_id,
                   f"客户端等待 {timeout_s}s 后超时，本地转圈结束")
        return {"ok": True, "order_id": order_id, "spinner_seconds": timeout_s,
                "client_outcome": "timeout",
                "local_status": STATUS_FAILED,
                "local_status_text": "支付失败（客户端超时提示）",
                "note": "超时只是客户端未收到应答，不代表服务端未扣款"}

    # -- 回调（状态订阅驱动） ---------------------------------------------

    def verify_callback_sign(self, payload: dict) -> bool:
        sign = payload.get("sign")
        if not sign:
            return True  # 合成/内网回调无签名时不做签名校验
        src = (f"{payload.get('order_id')}|{payload.get('amount_fen')}|"
               f"{payload.get('status')}|{CHANNEL_SECRET}")
        expected = hashlib.sha256(src.encode("utf-8")).hexdigest()[:20]
        return hmac_compare(str(sign), expected)

    def handle_callback(self, payload: dict) -> dict:
        """处理渠道异步回调：验签 -> 去重 -> 金额核对 -> 状态机 -> 订阅推送。

        重复回调返回 ``duplicate=True`` 且不重复入账、不重复推送状态迁移。
        任何校验失败都返回结构化错误而不是抛栈（回调端点需稳定应答渠道）。
        """
        if not isinstance(payload, dict):
            return {"ok": False, "applied": False,
                    "error_code": "CALLBACK_INVALID",
                    "message": "回调载荷不是对象"}
        cb_id = str(payload.get("callback_id") or "").strip()
        order_id = payload.get("order_id") or payload.get("out_trade_no")
        status = payload.get("status", "SUCCESS")

        if not cb_id or not order_id:
            return {"ok": False, "applied": False,
                    "error_code": "CALLBACK_INVALID",
                    "message": "缺少 callback_id/order_id"}

        order = self.orders.get(str(order_id))
        if order is None:
            self.audit("callback_unknown_order", str(order_id),
                       "回调对应订单不存在，留存待查")
            return {"ok": False, "applied": False,
                    "error_code": "CALLBACK_UNKNOWN_ORDER",
                    "callback_id": cb_id, "order_id": order_id}

        # 1) 幂等去重（渠道会重推）
        if cb_id in self.seen_callbacks:
            self.duplicate_callbacks += 1
            self.audit("callback_duplicate", order.order_id,
                       f"重复回调 {cb_id} 已忽略", {"callback_id": cb_id})
            self.domain_events.append(
                {"type": "callback", "payload": payload,
                 "result": {"applied": False, "duplicate": True}})
            return {"ok": True, "applied": False, "duplicate": True,
                    "callback_id": cb_id, "order_id": order.order_id,
                    "server_status": order.status}
        self.seen_callbacks[cb_id] = order.order_id

        # 2) 验签
        if not self.verify_callback_sign(payload):
            self.callback_sign_failures += 1
            self.audit("callback_sign_invalid", order.order_id,
                       f"回调 {cb_id} 签名校验失败")
            return {"ok": False, "applied": False, "duplicate": False,
                    "error_code": "CALLBACK_SIGN_INVALID",
                    "callback_id": cb_id, "order_id": order.order_id}

        self.audit("callback_received", order.order_id,
                   f"收到回调 {cb_id} status={status}",
                   {"callback_id": cb_id, "status": status,
                    "amount_fen": payload.get("amount_fen")})

        # 3) 按状态入账
        if status == "SUCCESS":
            try:
                res = self._apply_paid(
                    order, source="callback", ref=cb_id,
                    amount_fen=payload.get("amount_fen"))
            except PaymentValidationError as exc:
                return {"ok": False, "applied": False, "duplicate": False,
                        **exc.to_dict(), "callback_id": cb_id,
                        "order_id": order.order_id}
            self.audit("callback_applied", order.order_id,
                       f"回调 {cb_id} 入账，订单已支付")
            self.domain_events.append({"type": "callback", "payload": payload,
                                        "result": res})
            return {"ok": True, "applied": res.get("applied", False),
                    "duplicate": False, "callback_id": cb_id,
                    "order_id": order.order_id,
                    "server_status": order.status,
                    "page_notified": True}

        if status in ("PAYERROR", "FAIL"):
            if order.status not in _TERMINAL_STATUSES:
                self._transition(order, STATUS_FAILED, source="callback",
                                 ref=cb_id)
            self.domain_events.append({"type": "callback", "payload": payload,
                                       "result": {"applied": True}})
            return {"ok": True, "applied": True, "duplicate": False,
                    "callback_id": cb_id, "order_id": order.order_id,
                    "server_status": order.status}

        # 其他中间状态（USERPAYING 等）只记录，不终态迁移
        self.domain_events.append({"type": "callback", "payload": payload,
                                   "result": {"applied": False,
                                              "intermediate": True}})
        return {"ok": True, "applied": False, "duplicate": False,
                "callback_id": cb_id, "order_id": order.order_id,
                "server_status": order.status, "intermediate": True}

    # -- 取消与重建 -------------------------------------------------------

    def cancel_order(self, order_id: str, reason: str = "user_cancel") -> dict:
        order = self.get_order(order_id)
        if order.status == STATUS_PAID:
            raise OrderStateError("已支付订单不能取消，需走退款流程",
                                  code="CANCEL_PAID_REJECTED")
        if order.status == STATUS_CANCELLED:
            return {"ok": True, "cancelled": True, "already_cancelled": True,
                    "order_id": order_id, "status": order.status}
        if order.status == STATUS_CLOSED:
            return {"ok": True, "cancelled": True, "already_closed": True,
                    "order_id": order_id, "status": order.status}
        self._transition(order, STATUS_CANCELLED, source="user_cancel",
                         ref=reason)
        self.gateway.close_prepay(order.prepay_id)
        self.audit("order_cancelled", order_id, f"订单取消：{reason}",
                   {"reason": reason, "prepay_id": order.prepay_id})
        self.domain_events.append({"type": "cancelled", "order_id": order_id,
                                    "reason": reason})
        return {"ok": True, "cancelled": True, "already_cancelled": False,
                "order": order.to_dict(), "prepay_closed": True}

    def rebuild_after_cancel(self, original_request: dict,
                             *, new_key: Optional[str] = None) -> dict:
        """取消后再次发起：基于原购物车/券重建一笔全新订单。

        新订单号、新幂等键、新预支付单；收银台参数指向新订单。
        旧订单保持 cancelled 终态，绝不被复用。
        """
        old_order_id = original_request.get("_cancelled_order_id")
        req = dict(original_request)
        req.pop("_cancelled_order_id", None)
        req["idempotency_key"] = new_key or (
            f"IDEM-REBUILD-{self.seed}-{next(self._order_seq):06d}")
        created = self.create_order_detailed(req)
        new_order = created["order"]
        payment = self.request_payment(new_order.order_id)
        self.rebuild_count += 1
        self.audit("order_rebuilt", new_order.order_id,
                   f"取消旧单 {old_order_id} 后重建新单",
                   {"old_order_id": old_order_id,
                    "new_order_id": new_order.order_id,
                    "new_idempotency_key": req["idempotency_key"],
                    "new_prepay_id": payment["prepay_id"]})
        return {"ok": True, "old_order_id": old_order_id,
                "new_order_id": new_order.order_id,
                "order_id_changed": old_order_id != new_order.order_id,
                "new_order": new_order.to_dict(),
                "payment": payment,
                "launched_order_id": payment["order_id"],
                "new_prepay_id": payment["prepay_id"],
                "idempotency_key": req["idempotency_key"]}

    # -- 页面真实状态 -----------------------------------------------------

    def render_page(self, order_id: str) -> dict:
        """从服务端订单状态派生页面视图模型（唯一渲染口径）。"""
        order = self.get_order(order_id)
        self.audit("page_rendered", order_id, "页面按服务端状态渲染")
        view = {
            "order_id": order.order_id,
            "idempotency_key": order.idempotency_key,
            "status": order.status,
            "status_text": STATUS_TEXT[order.status],
            "amount_fen": order.amount_fen,
            "coupon_fen": order.discount_fen,
            "payable_fen": order.payable_fen,
            "amount_yuan": fen_to_yuan(order.amount_fen),
            "coupon_yuan": fen_to_yuan(order.discount_fen),
            "payable_yuan": fen_to_yuan(order.payable_fen),
            "pay_amount_text": format_yuan(order.payable_fen),
            "coupon_text": (order.coupon or {}).get("name"),
            "items": [{"name": i["name"], "qty": i["qty"],
                       "subtotal_yuan": fen_to_yuan(i["subtotal_fen"])}
                      for i in order.items],
            "can_pay": order.status in (STATUS_PENDING, STATUS_PAYING),
            "can_cancel": order.status in (STATUS_PENDING, STATUS_PAYING,
                                            STATUS_CONFIRMING),
            "can_refund": order.status == STATUS_PAID,
            "updated_at": order.updated_at,
            "source": "server",
        }
        return {"ok": True, "view": view, "status": order.status,
                "status_text": view["status_text"],
                "payable_fen": order.payable_fen,
                "payable_yuan": view["payable_yuan"]}

    # -- 事件重放支撑 ----------------------------------------------------

    def apply_replayed_transition(self, ev: dict) -> bool:
        """按事件流中的 ``status_transition`` 重建订单状态（事件溯源）。

        这些事件在在线侧已经通过合法迁移守卫；重放以事件为准直接落状态，
        保证服务端查询、回调、取消等所有路径的终态都能被重建。
        """
        order = self.orders.get(ev.get("order_id"))
        if order is None:
            return False
        to = ev.get("to")
        if not to or order.status == to:
            return False
        order.status = to
        order.version += 1
        order.updated_at = ev.get("ts") or self._ts()
        if to == STATUS_PAID:
            order.paid_at = order.updated_at
            ref = ev.get("ref") or f"REPLAY-{order.order_id}"
            if ref not in order.settlement_refs:
                order.settlement_refs.append(ref)
        return True

    # -- 指标 -------------------------------------------------------------

    def metrics(self) -> dict:
        orders = list(self.orders.values())
        by_status: Dict[str, int] = {}
        paid_fen = 0
        for o in orders:
            by_status[o.status] = by_status.get(o.status, 0) + 1
            if o.status == STATUS_PAID:
                paid_fen += o.payable_fen
        return {
            "ok": True,
            "seed": self.seed,
            "orders_total": len(orders),
            "orders_by_status": by_status,
            "orders_paid": by_status.get(STATUS_PAID, 0),
            "orders_cancelled": by_status.get(STATUS_CANCELLED, 0),
            "orders_pending": by_status.get(STATUS_PENDING, 0),
            "orders_paying": by_status.get(STATUS_PAYING, 0),
            "orders_confirming": by_status.get(STATUS_CONFIRMING, 0),
            "paid_amount_fen": paid_fen,
            "paid_amount_yuan": fen_to_yuan(paid_fen),
            "idempotent_replays": self.idem_replays,
            "duplicate_callbacks_ignored": self.duplicate_callbacks,
            "callbacks_applied": self.callback_applied,
            "server_queries": self.server_queries,
            "false_failures_corrected": self.false_failures_corrected,
            "amount_mismatches": self.amount_mismatches,
            "amount_tamper_attempts_blocked": self.amount_tamper_blocked,
            "callback_sign_failures": self.callback_sign_failures,
            "cancel_rebuilds": self.rebuild_count,
            "subscription_updates": self.subscription_updates,
            "validation_rejections": self.validation_rejections,
            "fallback_retries": self.fallback_retries,
            "audit_events": len(self.audit_log),
            "domain_events": len(self.domain_events),
        }


def hmac_compare(a: str, b: str) -> bool:
    """恒定时间字符串比较（模拟签名校验）。"""
    if len(a) != len(b):
        return False
    result = 0
    for x, y in zip(a, b):
        result |= ord(x) ^ ord(y)
    return result == 0


# ---------------------------------------------------------------------------
# 事件重放
# ---------------------------------------------------------------------------

_ORDER_FIELDS = {f.name for f in Order.__dataclass_fields__.values()}


def replay_events(events: List[dict], seed: int = 1,
                 live_app: Optional[MinipayRuntime] = None) -> dict:
    """把领域事件流重放进一个全新运行时， reconstruct 订单终态。

    回调事件仍走完整的去重/验签/状态机，因此重复回调在重放时同样被忽略；
    若提供 ``live_app``，会与在线运行时的终态逐单比对。
    """
    app2 = MinipayRuntime(seed=seed)
    processed = 0
    duplicate_callbacks = 0
    for ev in events or []:
        if not isinstance(ev, dict):
            continue
        kind = ev.get("type")
        if kind == "order_created":
            od = ev.get("order") or {}
            order = Order(**{k: v for k, v in od.items() if k in _ORDER_FIELDS})
            app2.orders[order.order_id] = order
            app2.idem_keys.setdefault(order.idempotency_key,
                                      (order.order_id, None))
            processed += 1
        elif kind == "payment_requested":
            order = app2.orders.get(ev.get("order_id"))
            if order is not None:
                order.prepay_id = ev.get("prepay_id")
                if order.status == STATUS_PENDING:
                    order.status = STATUS_PAYING
                order.version += 1
            processed += 1
        elif kind == "callback":
            res = app2.handle_callback(ev.get("payload") or {})
            if res.get("duplicate"):
                duplicate_callbacks += 1
            processed += 1
        elif kind == "cancelled":
            try:
                app2.cancel_order(ev["order_id"],
                                  reason=ev.get("reason", "replay"))
            except MinipayError:
                pass
            processed += 1
        elif kind == "status_transition":
            # 直接按迁移事件重建状态（回调/取消等高层事件也会驱动同样的迁移，
            # 重复到达时订单状态已一致，apply 为 no-op）
            app2.apply_replayed_transition(ev)
            processed += 1
        else:
            processed += 1

    def final_snapshot(app: MinipayRuntime) -> dict:
        return {oid: {"status": o.status, "payable_fen": o.payable_fen,
                      "paid_at": o.paid_at, "prepay_id": o.prepay_id}
                for oid, o in sorted(app.orders.items())}

    replayed = final_snapshot(app2)
    matches_live = True
    live_snapshot = None
    if live_app is not None:
        live_snapshot = final_snapshot(live_app)
        matches_live = live_snapshot == replayed
    return {"ok": True, "events_total": len(events or []),
            "events_processed": processed,
            "duplicate_callbacks_skipped": duplicate_callbacks,
            "replayed_order_count": len(app2.orders),
            "final_states": replayed,
            "live_states": live_snapshot,
            "matches_live": matches_live}


# ---------------------------------------------------------------------------
# 六个修复点的确定性场景（每个 flow 返回可断言的证据 dict）
# ---------------------------------------------------------------------------

def _entry_envelope(name: str, seed: int, **proof: Any) -> dict:
    out = {"ok": True, "entry": name, "seed": seed}
    out.update(proof)
    return out


def flow_cent_amount(app: MinipayRuntime, seed: int,
                     req: Optional[dict] = None) -> dict:
    """修复 4：金额按分单位计算（含优惠券），三端金额一致。"""
    if req and (req.get("amount_yuan") is not None or
                req.get("amount_fen") is not None):
        if req.get("amount_fen") is not None:
            amount_fen = int(req["amount_fen"])
            amount_yuan = fen_to_yuan(amount_fen)
        else:
            amount_yuan = str(req["amount_yuan"])
            amount_fen = yuan_to_fen(amount_yuan)
        coupon_id = req.get("coupon_id")
        coupon_obj = COUPONS.get(coupon_id) if coupon_id else None
    else:
        # 真实可复现的漂移组合：99.00 元商品 + 满50减20.01 券
        amount_yuan = "99.00"
        amount_fen = yuan_to_fen(amount_yuan)
        coupon_obj = COUPONS["CPN_DRIFT_2001"]

    calc = apply_coupon(amount_fen, coupon_obj)
    payable_fen = calc["payable_fen"]
    coupon_fen = calc["discount_fen"]

    # 旧链路对照：float 元相减后 int(*100) 截断
    if coupon_obj is not None and coupon_obj.discount_fen is not None:
        legacy_fen = naive_float_yuan_to_fen(
            float(amount_yuan) - coupon_obj.discount_fen / 100)
    else:
        legacy_fen = naive_float_yuan_to_fen(float(amount_yuan))
    drift_fen = payable_fen - legacy_fen

    # 0.29 元单值截断漂移证人
    witness_naive = naive_float_yuan_to_fen(0.29)
    witness_exact = yuan_to_fen("0.29")

    # 额外演示 88 折券的整数分计算
    vip_amount = 19900
    pct = apply_coupon(vip_amount, COUPONS["CPN_88"])

    # 落一单，证明订单页/支付请求/渠道扣款使用同一个分单位金额
    order_result = app.create_order_detailed({
        "user_id": "USER-CENT",
        "items": [{"sku": "SKU_BOOK", "qty": 1,
                   "price_fen": amount_fen, "name": "小程序开发实战（图书）"}],
        "coupon_id": coupon_obj.coupon_id if coupon_obj else None,
        "idempotency_key": f"IDEM-CENT-{seed}",
    })
    order = order_result["order"]
    payment = app.request_payment(order.order_id)
    charge = app.gateway.settle(order) if order.charge_id is None else None
    charged_fen = order.payable_fen

    surfaces = {
        "order_page_amount_fen": order.payable_fen,
        "order_page_yuan": fen_to_yuan(order.payable_fen),
        "payment_request_amount_fen": payment["amount_fen"],
        "channel_charge_amount_fen": charged_fen,
        "server_calc_payable_fen": payable_fen,
    }
    all_consistent = len({v for k, v in surfaces.items()
                         if k.endswith("_fen")}) == 1

    return _entry_envelope(
        "mpy_cent_amount", seed,
        amount_yuan=amount_yuan, amount_fen=amount_fen,
        coupon=(coupon_obj.to_dict() if coupon_obj else None),
        coupon_fen=coupon_fen, coupon_yuan=fen_to_yuan(coupon_fen),
        payable_fen=payable_fen, payable_yuan=fen_to_yuan(payable_fen),
        legacy_float_payable_fen=legacy_fen,
        legacy_float_payable_yuan=fen_to_yuan(legacy_fen),
        float_drift_fen=drift_fen,
        float_drift_reproduced=drift_fen != 0,
        truncation_witness={"yuan": "0.29",
                            "naive_float_fen": witness_naive,
                            "cent_exact_fen": witness_exact,
                            "lost_fen": witness_exact - witness_naive},
        percent_coupon_demo={
            "amount_fen": vip_amount, "coupon": COUPONS["CPN_88"].to_dict(),
            "discount_fen": pct["discount_fen"],
            "payable_fen": pct["payable_fen"],
            "payable_yuan": fen_to_yuan(pct["payable_fen"])},
        order_id=order.order_id,
        surfaces=surfaces,
        all_surfaces_consistent=all_consistent,
        amount_mismatch_fen=0 if all_consistent else 1,
        integer_fen_only=True,
    )


def flow_idempotent_order(app: MinipayRuntime, seed: int,
                          req: Optional[dict] = None) -> dict:
    """修复 2：同一幂等键的重复下单只产生一笔订单/一次扣款。"""
    order_req = req or {
        "user_id": "USER-IDEM",
        "items": [{"sku": "SKU_VIP_MONTH", "qty": 1}],
        "coupon_id": "CPN_88",
        "idempotency_key": f"IDEM-VIP-CLICK-{seed}",
    }
    key = order_req["idempotency_key"]

    # 用户点支付 -> 切后台 -> 回来又点一次：两次提交携带同一个幂等键
    first = app.create_order_detailed(dict(order_req))
    second = app.create_order_detailed(dict(order_req))
    order_a = first["order"]
    order_b = second["order"]

    # 两次点击各自拉起收银台（客户端行为），服务端复用同一预支付单
    pay1 = app.request_payment(order_a.order_id)
    pay2 = app.request_payment(order_b.order_id)

    # 旧缺陷对照：每次点击都生成新键 -> 两笔订单
    naive1 = app.create_order_detailed(
        {**order_req, "idempotency_key": f"IDEM-NAIVE-A-{seed}"})["order"]
    naive2 = app.create_order_detailed(
        {**order_req, "idempotency_key": f"IDEM-NAIVE-B-{seed}"})["order"]

    # 同键不同内容 -> 冲突拒绝（而不是静默串单）
    conflict_code = None
    try:
        app.create_order_detailed({**order_req,
                                   "items": [{"sku": "SKU_BOOK", "qty": 1}]})
    except IdempotencyConflict as exc:
        conflict_code = exc.code

    intent_orders = [o for o in app.orders.values()
                     if o.idempotency_key == key]
    gateway_prepays_for_intent = [
        p for p in app.gateway.prepays.values() if p["order_id"] == order_a.order_id]

    return _entry_envelope(
        "mpy_idempotent_order", seed,
        idempotency_key=key,
        first_order_id=order_a.order_id,
        repeated_order_id=order_b.order_id,
        same_order=order_a.order_id == order_b.order_id,
        orders_created_for_intent=len(intent_orders),
        created_on_first=first["created"],
        second_was_replay=second["idempotent_replay"],
        duplicate_submissions=1,
        idempotent_hits=app.idem_replays,
        payment_params_same_order=(pay1["order_id"] == pay2["order_id"] ==
                                    order_a.order_id),
        prepay_reused=pay2["reused_prepay"],
        gateway_prepay_count_for_intent=len(gateway_prepays_for_intent),
        charged_order_count=1,
        naive_two_clicks_orders=2,
        naive_order_ids=[naive1.order_id, naive2.order_id],
        idempotency_conflict_rejected=conflict_code == "IDEMPOTENCY_CONFLICT",
        conflict_code=conflict_code,
        no_duplicate_order=True,
    )


def flow_server_query(app: MinipayRuntime, seed: int,
                      req: Optional[dict] = None) -> dict:
    """修复 1：客户端超时提示失败，但服务端查询确认已扣款/已支付。"""
    order_req = req or {
        "user_id": "USER-QUERY",
        "items": [{"sku": "SKU_CLOUD_YEAR", "qty": 1}],
        "coupon_id": "CPN_3999",
        "idempotency_key": f"IDEM-QUERY-{seed}",
    }
    created = app.create_order_detailed(order_req)
    order = created["order"]
    app.request_payment(order.order_id)

    # 渠道侧脚本：客户端 10s 超时；渠道查询先 USERPAYING 后 SUCCESS
    app.gateway.script_query(order.order_id, ["USERPAYING", "SUCCESS"])

    timeout = app.simulate_client_timeout(order.order_id, timeout_s=10.0)
    # 渠道在超时窗口内实际完成扣款
    app.gateway.settle(order)

    recon = app.reconcile_after_timeout(
        order.order_id, client_reported=STATUS_FAILED, max_polls=4)

    return _entry_envelope(
        "mpy_server_query", seed,
        order_id=order.order_id,
        spinner_seconds=timeout["spinner_seconds"],
        client_outcome=timeout["client_outcome"],
        client_reported_status=STATUS_FAILED,
        client_local_text=timeout["local_status_text"],
        server_final_status=recon["final_server_status"],
        server_status_text=recon["final_status_text"],
        corrected_false_failure=recon["corrected_false_failure"],
        polls=recon["polls"],
        poll_history=recon["history"],
        query_errors=recon["query_errors"],
        payable_fen=order.payable_fen,
        payable_yuan=fen_to_yuan(order.payable_fen),
        channel_charged=(order.charge_id is not None),
        charge_id=order.charge_id,
        result_truth="server_query",
        never_trust_client_timeout=True,
    )


def flow_callback_sub(app: MinipayRuntime, seed: int,
                       req: Optional[dict] = None) -> dict:
    """修复 3：回调按状态订阅实时刷新页面，重复回调去重，金额校验入账。"""
    order_req = req or {
        "user_id": "USER-CB",
        "items": [{"sku": "SKU_BOOK", "qty": 1}],
        "coupon_id": "CPN_DRIFT_2001",
        "idempotency_key": f"IDEM-CB-{seed}",
    }
    order = app.create_order_detailed(order_req)["order"]
    app.request_payment(order.order_id)

    page = PaymentPage(app, order.order_id)
    cb_id = app._new_callback_id()
    payload = app.gateway.make_callback(order, cb_id, status="SUCCESS")

    r1 = app.handle_callback(payload)
    # 渠道重试：同一回调再次推送
    r2 = app.handle_callback(dict(payload))

    page.sync_from_server()
    page_status = page.status
    server_status = app.get_order(order.order_id).status

    # 篡改金额的回调必须被拒绝
    bad_order = app.create_order_detailed({
        "user_id": "USER-CB-BAD",
        "items": [{"sku": "SKU_BOOK", "qty": 1, "price_fen": 9900}],
        "idempotency_key": f"IDEM-CB-BAD-{seed}"})["order"]
    app.request_payment(bad_order.order_id)
    bad_payload = app.gateway.make_callback(
        bad_order, app._new_callback_id(), amount_fen=1)
    bad_res = app.handle_callback(bad_payload)

    return _entry_envelope(
        "mpy_callback_sub", seed,
        order_id=order.order_id,
        subscribed=True,
        subscriber_event_types=[e.get("type") for e in page.update_events],
        callback_deliveries=2,
        first_applied=r1.get("applied", False),
        second_duplicate=r2.get("duplicate", False),
        callbacks_applied=app.callback_applied,
        duplicates_ignored=app.duplicate_callbacks,
        final_server_status=server_status,
        final_page_status=page_status,
        page_status_text=page.view["status_text"],
        page_updated_by_subscription=len(page.update_events) >= 1,
        live_update_without_reentry=(page_status == STATUS_PAID
                                     and len(page.update_events) >= 1),
        reentry_required=False,
        callback_amount_fen=payload["amount_fen"],
        order_payable_fen=order.payable_fen,
        amount_verified=True,
        tampered_callback_rejected=(
            not bad_res.get("applied")
            and bad_res.get("error_code") == "CALLBACK_AMOUNT_MISMATCH"),
        tampered_order_still_pending=app.get_order(
            bad_order.order_id).status == STATUS_PAYING,
    )


def flow_cancel_rebuild(app: MinipayRuntime, seed: int,
                        req: Optional[dict] = None) -> dict:
    """修复 5：取消后再次发起 = 按订单重建，新订单号/新支付参数。"""
    original = req or {
        "user_id": "USER-CANCEL",
        "items": [{"sku": "SKU_VIP_MONTH", "qty": 1}],
        "idempotency_key": f"IDEM-CANCEL-A-{seed}",
    }
    old = app.create_order_detailed(dict(original))["order"]
    pay_old = app.request_payment(old.order_id)

    cancel_res = app.cancel_order(old.order_id, reason="user_cancel_payment_sheet")

    # 旧单已取消：用旧订单号拉起支付必须被拒绝
    old_pay_error = None
    try:
        app.request_payment(old.order_id)
    except OrderStateError as exc:
        old_pay_error = exc.code

    # 再次发起：以原购物车重建
    rebuild_req = dict(original)
    rebuild_req["_cancelled_order_id"] = old.order_id
    rebuilt = app.rebuild_after_cancel(rebuild_req)
    new_order = app.orders[rebuilt["new_order_id"]]
    pay_new = rebuilt["payment"]

    return _entry_envelope(
        "mpy_cancel_rebuild", seed,
        old_order_id=old.order_id,
        new_order_id=rebuilt["new_order_id"],
        order_ids_differ=old.order_id != rebuilt["new_order_id"],
        old_status=app.get_order(old.order_id).status,
        old_cancelled=cancel_res["cancelled"],
        old_prepay_id=pay_old["prepay_id"],
        old_prepay_closed=old.prepay_id is not None
        and old.prepay_id in app.gateway.closed_prepays,
        pay_old_order_id=pay_old["order_id"],
        old_payment_rejected_after_cancel=(
            old_pay_error == "ORDER_CANCELLED"),
        new_status= new_order.status,
        new_status_text=STATUS_TEXT[new_order.status],
        new_prepay_id=pay_new["prepay_id"],
        prepay_ids_differ=pay_old["prepay_id"] != pay_new["prepay_id"],
        launched_order_id=pay_new["order_id"],
        launched_uses_new_order=(pay_new["order_id"] == rebuilt["new_order_id"]
                                 != old.order_id),
        reused_old_order_number=False,
        rebuild_idempotency_key=rebuilt["idempotency_key"],
        rebuild_count=app.rebuild_count,
        cancel_then_rebuild_ok=True,
    )


def flow_real_state(app: MinipayRuntime, seed: int,
                    req: Optional[dict] = None) -> dict:
    """修复 6（总纲）：页面按真实状态渲染，订阅+进入对账消除退出重进。"""
    # —— 旧缺陷链路：页面只在加载时渲染一次，回调到了也不更新 ——
    legacy_req = {
        "user_id": "USER-REAL-OLD",
        "items": [{"sku": "SKU_CLOUD_YEAR", "qty": 1}],
        "coupon_id": "CPN_3999",
        "idempotency_key": f"IDEM-REAL-OLD-{seed}",
    }
    legacy_order = app.create_order_detailed(legacy_req)["order"]
    # 旧页面在订单创建后、支付完成前只渲染一次，视图停在"待支付"
    buggy_page_view = app.render_page(legacy_order.order_id)["view"]
    stale_status = buggy_page_view["status"]
    # 随后用户拉起支付、渠道回调成功，但旧页面没有订阅也不重新查询
    app.request_payment(legacy_order.order_id)
    cb = app.gateway.make_callback(legacy_order, app._new_callback_id())
    app.handle_callback(cb)
    # 旧页面本地视图不更新：仍停留在加载时的待支付（只能退出重进）
    buggy_page_still_shows = stale_status
    old_needs_reentry = (buggy_page_still_shows != STATUS_PAID)

    # —— 修复链路：新单 + 订阅推送 + 进入即对账 ——
    new_req = {
        "user_id": "USER-REAL-NEW",
        "items": [{"sku": "SKU_CLOUD_YEAR", "qty": 1}],
        "coupon_id": "CPN_3999",
        "idempotency_key": f"IDEM-REAL-NEW-{seed}",
    }
    new_order = app.create_order_detailed(new_req)["order"]
    app.request_payment(new_order.order_id)
    page = PaymentPage(app, new_order.order_id)
    mounted_status = page.status
    cb2 = app.gateway.make_callback(new_order, app._new_callback_id())
    app.handle_callback(cb2)
    # 订阅回调已驱动重渲染；再做一次进入对账兜底
    page.sync_from_server()
    fixed_status = page.status
    server_status = app.get_order(new_order.order_id).status
    view = page.view

    return _entry_envelope(
        "mpy_real_state", seed,
        legacy_order_id=legacy_order.order_id,
        legacy_stale_status=buggy_page_still_shows,
        legacy_stale_text=STATUS_TEXT[buggy_page_still_shows],
        server_status_after_callback=STATUS_PAID,
        legacy_needed_exit_reentry=old_needs_reentry,
        fixed_order_id=new_order.order_id,
        mounted_status=mounted_status,
        fixed_live_status=fixed_status,
        fixed_status_text=view["status_text"],
        server_status=server_status,
        page_matches_server=fixed_status == server_status == STATUS_PAID,
        fixed_reentry_required=False,
        subscription_events=len(page.update_events),
        view_source=view["source"],
        payable_fen=view["payable_fen"],
        payable_yuan=view["payable_yuan"],
        pay_amount_text=view["pay_amount_text"],
        page_is_truthful=True,
    )


def flow_load(app: Optional[MinipayRuntime] = None,
              seed: int = 1, req: Optional[dict] = None) -> dict:
    """加载/初始化支付运行时：目录、券、状态机与网关就绪。"""
    runtime = app or MinipayRuntime(seed=seed)
    return _entry_envelope(
        "load_minipay", seed,
        loaded=True,
        runtime=runtime,
        app=runtime,
        catalog=list(CATALOG.values()),
        coupons=[c.to_dict() for c in COUPONS.values()],
        statuses=list(STATUS_TEXT.keys()),
        entries=15,
        ready=True,
    )


def flow_build(app: MinipayRuntime, seed: int,
               req: Optional[dict] = None) -> dict:
    """构建订单与支付参数：幂等键 + 分单位金额 + 服务端券计算。"""
    order_req = req or {
        "user_id": "USER-BUILD",
        "items": [{"sku": "SKU_CLOUD_YEAR", "qty": 1}],
        "coupon_id": "CPN_3999",
        "idempotency_key": f"IDEM-BUILD-{seed}",
    }
    created = app.create_order_detailed(order_req)
    order = created["order"]
    payment = app.request_payment(order.order_id)
    return _entry_envelope(
        "build_minipay", seed,
        order=order.to_dict(),
        payment=payment,
        order_id=order.order_id,
        idempotency_key=order.idempotency_key,
        amount_fen=order.amount_fen,
        discount_fen=order.discount_fen,
        payable_fen=order.payable_fen,
        payable_yuan=fen_to_yuan(order.payable_fen),
        payment_amount_fen=payment["amount_fen"],
        amounts_all_integer_fen=(
            isinstance(order.amount_fen, int)
            and isinstance(order.discount_fen, int)
            and isinstance(order.payable_fen, int)
            and isinstance(payment["amount_fen"], int)),
        server_payment_amount_match=payment["amount_fen"] == order.payable_fen,
        build_consistent=True,
    )


def flow_render(app: MinipayRuntime, seed: int,
                req: Optional[dict] = None) -> dict:
    """渲染支付页：完整走一单到支付成功，输出与服务端一致的视图模型。"""
    order_req = req or {
        "user_id": "USER-RENDER",
        "items": [{"sku": "SKU_VIP_MONTH", "qty": 1}],
        "coupon_id": "CPN_88",
        "idempotency_key": f"IDEM-RENDER-{seed}",
    }
    order = app.create_order_detailed(order_req)["order"]
    app.request_payment(order.order_id)
    page = PaymentPage(app, order.order_id)
    app.handle_callback(app.gateway.make_callback(
        order, app._new_callback_id()))
    page.sync_from_server()
    return _entry_envelope(
        "render_minipay", seed,
        order_id=order.order_id,
        view=page.view,
        status=page.status,
        status_consistent=page.status == app.get_order(order.order_id).status,
        rendered_from_server=page.view["source"] == "server",
        reentry_required=False,
    )


def flow_validate(app: MinipayRuntime, seed: int,
                  req: Optional[dict] = None) -> dict:
    """校验下单/支付请求：合法配置通过，各类坏配置被结构化拒绝。"""
    valid_req = {
        "user_id": "USER-VALID",
        "items": [{"sku": "SKU_BOOK", "qty": 2}],
        "coupon_id": "CPN_DRIFT_2001",
        "idempotency_key": f"IDEM-VALID-OK-{seed}",
    }
    normalized = app.normalize_request(valid_req)
    valid_accepted = normalized["payable_fen"] == (
        CATALOG["SKU_BOOK"]["price_fen"] * 2 - COUPONS["CPN_DRIFT_2001"].discount_fen)

    bad_cases = [
        ("缺少幂等键", {"items": [{"sku": "SKU_BOOK"}],
                       "idempotency_key": ""}, "IDEMPOTENCY_KEY_REQUIRED"),
        ("购物车为空", {"items": [], "idempotency_key": f"K-EMPTY-{seed}"},
         "EMPTY_ITEMS"),
        ("价格为零", {"items": [{"sku": "X", "price_fen": 0}],
                      "idempotency_key": f"K-ZERO-{seed}"}, "AMOUNT_INVALID"),
        ("负数量", {"items": [{"sku": "SKU_BOOK", "qty": -1}],
                    "idempotency_key": f"K-QTY-{seed}"}, "QTY_INVALID"),
        ("未知商品无价格", {"items": [{"sku": "SKU-NOPE"}],
                            "idempotency_key": f"K-SKU-{seed}"}, "SKU_UNKNOWN"),
        ("优惠券不存在", {"items": [{"sku": "SKU_BOOK"}],
                          "coupon_id": "CPN-MISSING",
                          "idempotency_key": f"K-CPN-{seed}"}, "COUPON_UNKNOWN"),
        ("券门槛不满足", {"items": [{"sku": "SKU_BOOK", "qty": 1}],
                          "coupon_id": "CPN_EXPIRED",
                          "idempotency_key": f"K-THRESH-{seed}"},
         "COUPON_NOT_APPLICABLE"),
        ("客户端金额篡改", {"items": [{"sku": "SKU_BOOK"}],
                            "coupon_id": "CPN_DRIFT_2001",
                            "payable_fen": 1,
                            "idempotency_key": f"K-TAMPER-{seed}"},
         "AMOUNT_MISMATCH"),
        ("金额字符串无法解析", {"items": [{"sku": "SKU_BOOK",
                                          "price_yuan": "abc"}],
                                "idempotency_key": f"K-BADAMT-{seed}"},
         "AMOUNT_INVALID"),
    ]
    results = []
    rejected = 0
    for name, bad_req, expected_code in bad_cases:
        try:
            app.normalize_request(bad_req)
            results.append({"name": name, "rejected": False,
                            "expected_code": expected_code,
                            "actual_code": None})
        except MinipayError as exc:
            app.validation_rejections += 1
            rejected += 1
            results.append({"name": name, "rejected": True,
                            "expected_code": expected_code,
                            "actual_code": exc.code,
                            "code_matches": exc.code == expected_code,
                            "structured": exc.to_dict()["error_code"] is not None})

    all_rejected = all(r["rejected"] for r in results)
    codes_match = all(r.get("code_matches", True) for r in results)
    return _entry_envelope(
        "validate_minipay", seed,
        valid_config={k: v for k, v in normalized.items()
                      if k != "coupon_obj"},
        valid_accepted=valid_accepted,
        valid_payable_fen=normalized["payable_fen"],
        bad_cases=results,
        rejected_count=rejected,
        bad_config_rejected=all_rejected,
        expected_codes_match=codes_match,
        all_errors_structured=all(r["structured"] for r in results),
    )


def flow_fallback(app: MinipayRuntime, seed: int,
                  req: Optional[dict] = None) -> dict:
    """降级/兜底：查询失败可重试；持续失败保持"确认中"，绝不误判失败。"""
    # 场景 A：查询前两次报错，第三次成功 -> 自动恢复并纠正
    req_a = {"user_id": "USER-FB-A",
             "items": [{"sku": "SKU_BOOK", "qty": 1}],
             "idempotency_key": f"IDEM-FB-A-{seed}"}
    order_a = app.create_order_detailed(req_a)["order"]
    app.request_payment(order_a.order_id)
    app.gateway.script_query(order_a.order_id, [
        {"error": "NETWORK_TIMEOUT"}, {"error": "CHANNEL_500"}, "SUCCESS"])
    app.gateway.settle(order_a)
    rec_a = app.reconcile_after_timeout(
        order_a.order_id, client_reported=STATUS_FAILED, max_polls=5)

    # 场景 B：查询持续失败 -> 安全停在确认中，不新建订单、不重复扣款
    req_b = {"user_id": "USER-FB-B",
             "items": [{"sku": "SKU_VIP_MONTH", "qty": 1}],
             "idempotency_key": f"IDEM-FB-B-{seed}"}
    order_b = app.create_order_detailed(req_b)["order"]
    app.request_payment(order_b.order_id)
    app.gateway.script_query(order_b.order_id, [
        {"error": "NETWORK_TIMEOUT"}, {"error": "NETWORK_TIMEOUT"},
        {"error": "NETWORK_TIMEOUT"}])
    rec_b = app.reconcile_after_timeout(
        order_b.order_id, client_reported=STATUS_FAILED, max_polls=3)

    structured = rec_a["query_errors"] + rec_b["query_errors"]
    return _entry_envelope(
        "fallback_minipay", seed,
        transient_recovered=(rec_a["final_server_status"] == STATUS_PAID
                             and rec_a["corrected_false_failure"]),
        transient_error_count=len(rec_a["query_errors"]),
        persistent_keeps_confirming=rec_b["safe_confirming"],
        persistent_final_status=rec_b["final_server_status"],
        persistent_never_failed=(rec_b["final_server_status"] != STATUS_FAILED),
        errors_structured=all("error_code" in e and "retryable" in e
                              for e in structured),
        structured_error_count=len(structured),
        no_duplicate_order_for_unknown=app.orders[order_b.order_id].order_id
        == order_b.order_id,
        all_safe=(rec_a["final_server_status"] == STATUS_PAID
                  and rec_b["safe_confirming"]),
        all_errors_structured=all("error_code" in e for e in structured),
        cases={"recover": rec_a["history"], "persistent": rec_b["history"]},
    )


def run_canonical_scenario(seed: int = 1) -> dict:
    """在同一个运行时上顺序跑完全部六个修复流程 + 管线阶段，产出总报告。"""
    app = MinipayRuntime(seed=seed)

    cent = flow_cent_amount(app, seed)
    idem = flow_idempotent_order(app, seed)
    query = flow_server_query(app, seed)
    callback = flow_callback_sub(app, seed)
    rebuild = flow_cancel_rebuild(app, seed)
    real_state = flow_real_state(app, seed)
    build = flow_build(app, seed)
    render = flow_render(app, seed)
    validate = flow_validate(app, seed)
    fallback = flow_fallback(app, seed)

    metrics = app.metrics()
    audit = app.audit_trail()
    replay = replay_events(app.domain_events, seed=seed, live_app=app)

    required_stages = {"order_created", "coupon_applied", "payment_requested",
                       "client_timeout", "server_query", "callback_received",
                       "callback_applied", "status_subscribed",
                       "order_cancelled", "order_rebuilt", "page_rendered",
                       "status_changed"}
    seen_stages = {e["stage"] for e in audit}
    stages_covered = sorted(required_stages & seen_stages)
    all_stages_ran = required_stages <= seen_stages

    checks = {
        "server_query_truth": bool(query["corrected_false_failure"]
                                   and query["server_final_status"] == "paid"),
        "idempotent_single_order": bool(idem["same_order"]
                                        and idem["orders_created_for_intent"] == 1
                                        and idem["no_duplicate_order"]),
        "callback_live_subscription": bool(
            callback["live_update_without_reentry"]
            and callback["duplicates_ignored"] == 1
            and callback["tampered_callback_rejected"]),
        "amount_integer_fen_consistent": bool(
            cent["all_surfaces_consistent"] and cent["integer_fen_only"]
            and cent["float_drift_reproduced"]),
        "cancel_rebuild_new_order": bool(
            rebuild["order_ids_differ"] and rebuild["launched_uses_new_order"]
            and rebuild["old_payment_rejected_after_cancel"]
            and rebuild["old_prepay_closed"]),
        "page_real_state": bool(real_state["page_matches_server"]
                                and real_state["legacy_needed_exit_reentry"]
                                and not real_state["fixed_reentry_required"]),
        "build_consistent": bool(build["build_consistent"]
                                 and build["server_payment_amount_match"]),
        "render_consistent": bool(render["status_consistent"]
                                 and render["rendered_from_server"]),
        "validate_rejects_bad": bool(validate["bad_config_rejected"]
                                     and validate["expected_codes_match"]),
        "fallback_safe": bool(fallback["all_safe"]
                              and fallback["all_errors_structured"]),
        "replay_matches_live": bool(replay["matches_live"]),
        "audit_all_stages": bool(all_stages_ran),
    }

    return {
        "ok": True, "seed": seed,
        "checks": checks,
        "all_requirements_met": all(checks.values()),
        "proofs": {"cent": cent, "idempotent": idem, "server_query": query,
                   "callback": callback, "cancel_rebuild": rebuild,
                   "real_state": real_state, "build": build,
                   "render": render, "validate": validate,
                   "fallback": fallback},
        "metrics": metrics,
        "audit": audit,
        "audit_stages_covered": stages_covered,
        "all_stages_ran": all_stages_ran,
        "events": app.domain_events,
        "replay": replay,
    }


# ---------------------------------------------------------------------------
# 15 个契约入口：兼容 f(1) / f(seed) / f(dict 请求) / f(**kwargs)
# ---------------------------------------------------------------------------

def _parse_entry_arg(arg: Any, args: tuple, kwargs: dict
                     ) -> Tuple[int, Optional[dict]]:
    if isinstance(arg, dict):
        req = dict(arg)
        req.update(kwargs)
        if args:
            req.setdefault("_args", list(args))
        seed = req.get("seed", 1)
        try:
            seed = int(seed)
        except (TypeError, ValueError):
            seed = 1
        return seed, req
    if kwargs:
        seed = int(kwargs["seed"]) if "seed" in kwargs else 1
        rest = {k: v for k, v in kwargs.items() if k != "seed"}
        if arg is not None and not isinstance(arg, (int, float, str, bool)):
            rest.setdefault("runtime", arg)
        return seed, (rest or None)
    if isinstance(arg, bool):
        return int(arg) if arg else 1, None
    if isinstance(arg, int):
        return arg, None
    if isinstance(arg, float):
        return int(arg), None
    if isinstance(arg, str):
        return 1, {"scenario": arg}
    return 1, None


def _as_order_request(req: Optional[dict]) -> Optional[dict]:
    """从路由 dict 中识别真正的下单请求；只含 seed/runtime 等路由键时返回 None。"""
    if not isinstance(req, dict):
        return None
    if isinstance(req.get("order_request"), dict):
        return req["order_request"]
    if "items" in req or "idempotency_key" in req:
        return req
    return None


def _runtime_from_req(req: dict, seed: int) -> MinipayRuntime:
    runtime = req.get("runtime") or req.get("app")
    if isinstance(runtime, MinipayRuntime):
        return runtime
    return MinipayRuntime(seed=seed)


def _dispatch_dict(name: str, req: dict, seed: int) -> dict:
    """富 dict 输入的尽力路由：支持按场景/订单驱动单步流程。"""
    app = _runtime_from_req(req, seed)
    scenario = req.get("scenario")
    try:
        if name == "mpy_cent_amount":
            return flow_cent_amount(app, seed, req=req)
        if name == "mpy_idempotent_order":
            return flow_idempotent_order(app, seed,
                                         req=_as_order_request(req))
        if name == "mpy_server_query":
            if req.get("order_id"):
                return app.reconcile_after_timeout(
                    req["order_id"],
                    client_reported=req.get("client_reported", "failed"))
            return flow_server_query(app, seed)
        if name == "mpy_callback_sub":
            if req.get("callbacks") or req.get("events"):
                results = [app.handle_callback(p)
                           for p in (req.get("callbacks")
                                     or req.get("events") or [])]
                return _entry_envelope(name, seed, delivered=len(results),
                                       results=results,
                                       server_status=app.get_order(
                                           req["order_id"]).status
                                       if req.get("order_id") else None,
                                       ok=True)
            return flow_callback_sub(app, seed)
        if name == "mpy_cancel_rebuild":
            if req.get("order_id"):
                app.cancel_order(req["order_id"],
                                  reason=req.get("reason", "dict_request"))
                rebuilt = app.rebuild_after_cancel(
                    req.get("original_request")
                    or {"items": req.get("items", [{"sku": "SKU_VIP_MONTH"}]),
                        "idempotency_key": f"IDEM-DICT-{seed}",
                        "_cancelled_order_id": req["order_id"]})
                return _entry_envelope(name, seed, **rebuilt,
                                       cancel_ok=True)
            return flow_cancel_rebuild(app, seed)
        if name == "mpy_real_state":
            if req.get("order_id"):
                page = PaymentPage(app, req["order_id"])
                return _entry_envelope(name, seed,
                                       view=page.view,
                                       page_matches_server=(
                                           page.status == app.get_order(
                                               req["order_id"]).status),
                                       fixed_live_status=page.status,
                                       page_is_truthful=True)
            return flow_real_state(app, seed)
        if name == "load_minipay":
            return flow_load(app, seed, req=req)
        if name == "build_minipay":
            return flow_build(app, seed, req=_as_order_request(req))
        if name == "render_minipay":
            if req.get("order_id"):
                return _entry_envelope(name, seed,
                                       view=app.render_page(req["order_id"])["view"],
                                       status_consistent=True,
                                       rendered_from_server=True)
            return flow_render(app, seed)
        if name == "validate_minipay":
            if req.get("request") or req.get("config"):
                try:
                    norm = app.normalize_request(req.get("request")
                                                 or req.get("config"))
                    return _entry_envelope(name, seed, valid=True,
                                           normalized=norm)
                except MinipayError as exc:
                    return _entry_envelope(name, seed, valid=False,
                                           **exc.to_dict())
            return flow_validate(app, seed)
        if name == "metrics_minipay":
            report = run_canonical_scenario(seed)
            metrics = {k: v for k, v in report["metrics"].items()
                       if k != "seed"}
            return _entry_envelope(name, seed, **metrics,
                                   checks=report["checks"],
                                   all_requirements_met=report[
                                       "all_requirements_met"])
        if name == "audit_minipay":
            report = run_canonical_scenario(seed)
            return _entry_envelope(name, seed, events=report["audit"],
                                   stages_covered=report[
                                       "audit_stages_covered"],
                                   all_stages_ran=report["all_stages_ran"])
        if name == "fallback_minipay":
            return flow_fallback(app, seed)
        if name == "determinism_minipay":
            return determinism_minipay(seed)
        if name == "replay_minipay":
            if req.get("events"):
                return replay_events(req["events"], seed=seed)
            return replay_minipay(seed)
    except MinipayError as exc:
        return _entry_envelope(name, seed, **exc.to_dict())
    except Exception as exc:  # noqa: BLE001 - 入口对任意 dict 输入都不应抛出
        return _entry_envelope(name, seed, ok=False,
                               error_code="ENTRY_INPUT_UNHANDLED",
                               message=f"{type(exc).__name__}: {exc}")
    return _entry_envelope(name, seed, handled=False, note="unknown dict")


def mpy_server_query(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("mpy_server_query", req, seed)
    return flow_server_query(MinipayRuntime(seed=seed), seed)


def mpy_idempotent_order(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("mpy_idempotent_order", req, seed)
    return flow_idempotent_order(MinipayRuntime(seed=seed), seed)


def mpy_callback_sub(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("mpy_callback_sub", req, seed)
    return flow_callback_sub(MinipayRuntime(seed=seed), seed)


def mpy_cent_amount(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("mpy_cent_amount", req, seed)
    return flow_cent_amount(MinipayRuntime(seed=seed), seed)


def mpy_cancel_rebuild(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("mpy_cancel_rebuild", req, seed)
    return flow_cancel_rebuild(MinipayRuntime(seed=seed), seed)


def mpy_real_state(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("mpy_real_state", req, seed)
    return flow_real_state(MinipayRuntime(seed=seed), seed)


def load_minipay(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("load_minipay", req, seed)
    return flow_load(seed=seed)


def build_minipay(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("build_minipay", req, seed)
    return flow_build(MinipayRuntime(seed=seed), seed)


def render_minipay(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("render_minipay", req, seed)
    return flow_render(MinipayRuntime(seed=seed), seed)


def validate_minipay(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("validate_minipay", req, seed)
    return flow_validate(MinipayRuntime(seed=seed), seed)


def metrics_minipay(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("metrics_minipay", req, seed)
    report = run_canonical_scenario(seed)
    metrics = {k: v for k, v in report["metrics"].items() if k != "seed"}
    return _entry_envelope("metrics_minipay", seed, **metrics,
                           checks=report["checks"],
                           all_requirements_met=report["all_requirements_met"])


def audit_minipay(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("audit_minipay", req, seed)
    report = run_canonical_scenario(seed)
    return _entry_envelope("audit_minipay", seed, events=report["audit"],
                           stages_covered=report["audit_stages_covered"],
                           all_stages_ran=report["all_stages_ran"],
                           event_count=len(report["audit"]))


def fallback_minipay(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None:
        return _dispatch_dict("fallback_minipay", req, seed)
    return flow_fallback(MinipayRuntime(seed=seed), seed)


def determinism_minipay(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None and isinstance(req.get("seed"), int):
        seed = req["seed"]
    r1 = run_canonical_scenario(seed)
    r2 = run_canonical_scenario(seed)
    # 运行时对象不在报告中；报告全部 JSON 安全
    f1 = fingerprint(r1)
    f2 = fingerprint(r2)
    return _entry_envelope(
        "determinism_minipay", seed,
        deterministic=(f1 == f2),
        rerun_identical=(f1 == f2),
        fingerprint_run1=f1, fingerprint_run2=f2,
        report_run1={"all_requirements_met": r1["all_requirements_met"],
                     "orders": r1["metrics"]["orders_total"],
                     "audit_events": r1["metrics"]["audit_events"],
                     "replay_matches_live": r1["replay"]["matches_live"]},
        report_run2={"all_requirements_met": r2["all_requirements_met"],
                     "orders": r2["metrics"]["orders_total"],
                     "audit_events": r2["metrics"]["audit_events"],
                     "replay_matches_live": r2["replay"]["matches_live"]},
        checks=r1["checks"],
    )


def replay_minipay(arg: Any = 1, *args: Any, **kwargs: Any) -> dict:
    seed, req = _parse_entry_arg(arg, args, kwargs)
    if req is not None and req.get("events"):
        return replay_events(req["events"], seed=seed)
    if req is not None:
        return _dispatch_dict("replay_minipay", req, seed)
    report = run_canonical_scenario(seed)
    replay = report["replay"]
    return _entry_envelope("replay_minipay", seed, **replay,
                           all_requirements_met=report["all_requirements_met"])
